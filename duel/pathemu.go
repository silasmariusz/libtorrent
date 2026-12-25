package main

// duel pathemu: a long, slow or lossy path between two network namespaces of one machine.
//
//	duel pathemu -a tbS -b tbL -rate 100 [-rate-back 20] -delay 40ms -loss 0.01 -queue 500 [-queue-back 1000]
//	             [-jitter 3ms] [-mtu 1420] [-late 0.01] [-nas 198.19.0.2] -stats FILE
//
// It needs no netem in the kernel: two TUN devices (moved by the rig into the seeder's and the leechers'
// namespaces), every packet read from one written to the other after:
//   - a bottleneck of -rate Mbit/s with a tail-drop queue of -queue packets (a home router's uplink and its buffer),
//   - a fixed one-way -delay,
//   - with -jitter, an extra delay on top that changes every 20 ms (exponential, -jitter is its mean), as on a mobile
//     link; packets keep their order, so a lower delay takes effect once the packets ahead are out,
//   - a random loss of -loss (0..1) of the packets from a to b only, before the queue (the data's direction),
//   - with -mtu, a hop that drops larger packets and tells nobody, as behind a router that filters ICMP,
//   - with -late, that share (0..1) of the packets from a to b held 2 ms longer than the rest, so that later ones pass
//     them, as on a line with several links in parallel.
// b to a gets the same delay and jitter (drawn on its own) and no random loss (the leechers' ACKs), and the same rate and queue unless -rate-back and
// -queue-back say otherwise, as on a home line whose uplink is the slow part. Both devices take packets whose checksum
// is still open, as a network card does: without that the kernel refuses UDP segmentation (EIO) and copies every TCP
// packet, and the CPU figures would be those of the test line. -stats gets one JSON line a second:
// packets and bytes passed, dropped at random, dropped by a full queue and dropped for their size, and the time packets
// waited in the queue (the sum in microseconds: over the packets it is what other traffic on the line waits), per direction.
// With -nas the lines tell the NAS's own traffic from that of the other devices behind the same router: packets, bytes,
// drops, packets by size, and the number of different connections, each of which takes a row in the router's NAT table.
import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"math/rand"
	"net"
	"os"
	"sync/atomic"
	"syscall"
	"time"
	"unsafe"
)

type pkt struct {
	b   []byte
	due time.Time
}

// vnetHeader is the size of struct virtio_net_hdr, which goes in front of each packet read or written: it says where the
// open checksum belongs, and the other side gets it unchanged.
const vnetHeader = 10

type dirStats struct {
	Pkts, Bytes, Lost, Full, TooBig, Queued, WaitedUs atomic.Int64
	Nas, Others                                       ownerStats
}

// ownerStats is what one owner, the NAS or the other devices together, sends or receives in one direction.
type ownerStats struct {
	Pkts, Bytes, Full, Connections atomic.Int64
	Sizes                          [len(sizeLimits) + 1]atomic.Int64
	seen                           map[string]struct{} // the reader's own: protocol, addresses and ports
}

// sizeLimits are the upper ends of the packet sizes counted, IP header included; the last class is for larger ones.
var sizeLimits = [...]int{100, 200, 600, 1200}

func (o *ownerStats) count(ip []byte) {
	o.Pkts.Add(1)
	o.Bytes.Add(int64(len(ip)))
	class := 0
	for class < len(sizeLimits) && len(ip) > sizeLimits[class] {
		class++
	}
	o.Sizes[class].Add(1)
	header := int(ip[0]&15) * 4
	if len(ip) < header+4 {
		return
	}
	connection := string(ip[9:10]) + string(ip[12:20]) + string(ip[header:header+4])
	if _, known := o.seen[connection]; !known {
		if o.seen == nil {
			o.seen = map[string]struct{}{}
		}
		o.seen[connection] = struct{}{}
		o.Connections.Add(1)
	}
}

func (o *ownerStats) line() map[string]any {
	sizes := make([]int64, len(o.Sizes))
	for class := range o.Sizes {
		sizes[class] = o.Sizes[class].Load()
	}
	return map[string]any{"pkts": o.Pkts.Load(), "bytes": o.Bytes.Load(), "full": o.Full.Load(), "connections": o.Connections.Load(), "sizes": sizes}
}

func (st *dirStats) line(withOwners bool) map[string]any {
	line := map[string]any{"pkts": st.Pkts.Load(), "bytes": st.Bytes.Load(), "lost": st.Lost.Load(), "full": st.Full.Load(),
		"too_big": st.TooBig.Load(), "queued": st.Queued.Load(), "waited_us": st.WaitedUs.Load()}
	if withOwners {
		line["nas"], line["others"] = st.Nas.line(), st.Others.line()
	}
	return line
}

// owner says whose packet it is by the address of the NAS at offset (12: source, 16: destination of the IPv4 header).
func (st *dirStats) owner(ip []byte, nas net.IP, offset int) *ownerStats {
	if len(ip) < 20 || ip[0]>>4 != 4 {
		return nil
	}
	if nas.Equal(ip[offset : offset+4]) {
		return &st.Nas
	}
	return &st.Others
}

// jitterSlot is how long one draw of the extra delay holds. Drawn anew for every packet it would vanish: in a stream of
// packets that keep their order each one waits for the slowest ahead of it, and the delay would only look longer.
const jitterSlot = 20 * time.Millisecond

func tunOpen(name string) (*os.File, error) {
	// not os.OpenFile: Go would watch the descriptor before it belongs to an interface, and may then refuse to read it
	fd, err := syscall.Open("/dev/net/tun", syscall.O_RDWR|syscall.O_CLOEXEC, 0)
	if err != nil {
		return nil, err
	}
	var req [40]byte // struct ifreq: name[16], flags short
	copy(req[:15], name)
	*(*uint16)(unsafe.Pointer(&req[16])) = 0x0001 | 0x1000 | 0x4000 // IFF_TUN | IFF_NO_PI | IFF_VNET_HDR
	if _, _, e := syscall.Syscall(syscall.SYS_IOCTL, uintptr(fd), 0x400454ca /* TUNSETIFF */, uintptr(unsafe.Pointer(&req[0]))); e != 0 {
		syscall.Close(fd)
		return nil, fmt.Errorf("TUNSETIFF %s: %v", name, e)
	}
	if _, _, e := syscall.Syscall(syscall.SYS_IOCTL, uintptr(fd), 0x400454d0 /* TUNSETOFFLOAD */, 1 /* TUN_F_CSUM */); e != 0 {
		syscall.Close(fd)
		return nil, fmt.Errorf("TUNSETOFFLOAD %s: %v", name, e)
	}
	return os.NewFile(uintptr(fd), name), nil
}

// lateWriter delivers a share of the packets lateBy after their turn, behind packets that were sent after them.
type lateWriter struct {
	out   io.Writer
	share float64
}

const lateBy = 2 * time.Millisecond

func (w lateWriter) Write(b []byte) (int, error) {
	if rand.Float64() >= w.share {
		return w.out.Write(b)
	}
	time.AfterFunc(lateBy, func() { w.out.Write(b) })
	return len(b), nil
}

// one direction: a reader that drops at random and queues behind the bottleneck, a writer that delivers on time
func pipe(in *os.File, out io.Writer, rateBps float64, delay, jitter time.Duration, loss float64, qmax, mtu int, nas net.IP, nasOffset int, st *dirStats) {
	q := make(chan pkt, 1<<16) // the queue's limit is the backlog test below; this only has to hold it and the delay line
	var busyUntil time.Time    // when the bottleneck has sent everything queued so far
	var slotEnd, lastDue time.Time
	var extra time.Duration // the jitter of this slot
	go func() {
		rng := rand.New(rand.NewSource(time.Now().UnixNano()))
		for {
			buf := make([]byte, 65536)
			got, err := in.Read(buf)
			if err != nil {
				fmt.Fprintln(os.Stderr, "read:", err)
				os.Exit(1)
			}
			n := got - vnetHeader
			if loss > 0 && rng.Float64() < loss {
				st.Lost.Add(1)
				continue
			}
			if mtu > 0 && n > mtu {
				st.TooBig.Add(1)
				continue
			}
			var owner *ownerStats
			if nas != nil {
				owner = st.owner(buf[vnetHeader:got], nas, nasOffset)
			}
			now := time.Now()
			if busyUntil.Before(now) {
				busyUntil = now
			}
			// the bottleneck's backlog in bytes: more than -queue full-size packets waiting, and this one is dropped
			if float64(busyUntil.Sub(now))/float64(time.Second)*rateBps/8 > float64(qmax*1500) {
				st.Full.Add(1)
				if owner != nil {
					owner.Full.Add(1)
				}
				continue
			}
			if owner != nil {
				owner.count(buf[vnetHeader:got])
			}
			st.Queued.Add(1)
			st.WaitedUs.Add(busyUntil.Sub(now).Microseconds())
			busyUntil = busyUntil.Add(time.Duration(float64(n*8) / rateBps * float64(time.Second)))
			if jitter > 0 && !now.Before(slotEnd) {
				extra, slotEnd = time.Duration(rng.ExpFloat64()*float64(jitter)), now.Add(jitterSlot)
			}
			due := busyUntil.Add(delay + extra)
			if due.Before(lastDue) {
				due = lastDue
			}
			lastDue = due
			q <- pkt{buf[:got], due}
		}
	}()
	go func() {
		for p := range q {
			if d := time.Until(p.due); d > 0 {
				time.Sleep(d)
			}
			if _, err := out.Write(p.b); err == nil {
				st.Pkts.Add(1)
				st.Bytes.Add(int64(len(p.b) - vnetHeader))
			}
		}
	}()
}

// monotonicSeconds is the clock Python's time.monotonic() reads, so that the bench can put its own moments beside these.
func monotonicSeconds() float64 {
	var now syscall.Timespec
	syscall.Syscall(syscall.SYS_CLOCK_GETTIME, 1 /* CLOCK_MONOTONIC */, uintptr(unsafe.Pointer(&now)), 0)
	return float64(now.Sec) + float64(now.Nsec)/1e9
}

func pathEmu(args []string) {
	fs := flag.NewFlagSet("pathemu", flag.ExitOnError)
	a := fs.String("a", "tbS", "the seeder's side")
	b := fs.String("b", "tbL", "the leechers' side")
	rate := fs.Float64("rate", 100, "bottleneck, Mbit/s, each direction")
	rateBack := fs.Float64("rate-back", 0, "bottleneck from b to a, Mbit/s; 0: as -rate")
	delay := fs.Duration("delay", time.Millisecond, "one-way delay, each direction")
	jitter := fs.Duration("jitter", 0, "mean of the extra one-way delay that changes every 20 ms, each direction")
	loss := fs.Float64("loss", 0, "random loss of a->b packets, 0..1")
	queue := fs.Int("queue", 500, "packets the bottleneck holds before it drops")
	queueBack := fs.Int("queue-back", 0, "the same from b to a; 0: as -queue")
	mtu := fs.Int("mtu", 0, "larger packets are dropped without a word; 0: none are")
	late := fs.Float64("late", 0, "share of a->b packets that arrive 2 ms late, behind later ones, 0..1")
	nas := fs.String("nas", "", "address of the NAS on b's side: its traffic is counted apart from that of the other devices")
	stats := fs.String("stats", "", "one JSON line a second")
	fs.Parse(args)
	if *rateBack == 0 {
		*rateBack = *rate
	}
	if *queueBack == 0 {
		*queueBack = *queue
	}
	nasAddress := net.ParseIP(*nas)
	if *nas != "" && nasAddress == nil {
		fmt.Fprintln(os.Stderr, "-nas:", *nas, "is not an address")
		os.Exit(2)
	}
	fa, err := tunOpen(*a)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	fb, err := tunOpen(*b)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
	var ab, ba dirStats
	pipe(fa, lateWriter{fb, *late}, *rate*1e6, *delay, *jitter, *loss, *queue, *mtu, nasAddress, 16, &ab)
	pipe(fb, fa, *rateBack*1e6, *delay, *jitter, 0, *queueBack, *mtu, nasAddress, 12, &ba)
	fmt.Println("ready")
	var w *os.File
	if *stats != "" {
		w, _ = os.OpenFile(*stats, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
	}
	for range time.Tick(time.Second) {
		if w == nil {
			continue
		}
		line, _ := json.Marshal(map[string]any{"t": time.Now().Unix(), "at": monotonicSeconds(),
			"ab": ab.line(nasAddress != nil), "ba": ba.line(nasAddress != nil)})
		w.Write(append(line, '\n'))
	}
}
