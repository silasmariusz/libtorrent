// duel: the tracker and the emulated line of the uTP bench.
// Copyright (c) Silas, Mariusz Grzybacz
package main

import (
	"bytes"
	"encoding/binary"
	"flag"
	"fmt"
	"io"
	"math/rand"
	"net"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
)

func main() {
	if len(os.Args) > 1 {
		switch os.Args[1] {
		case "tracker":
			tracker(os.Args[2:])
			return
		case "pathemu":
			pathEmu(os.Args[2:])
			return
		}
	}
	fmt.Fprintln(os.Stderr, "duel tracker|pathemu ...")
	os.Exit(2)
}

type peer struct {
	ip   net.IP
	port int
	seed bool
	seen time.Time
}

type swarm map[string]*peer // key: ip:port

func tracker(args []string) {
	fs := flag.NewFlagSet("tracker", flag.ExitOnError)
	addr := fs.String("addr", ":6970", "listen address")
	interval := fs.Int("interval", 30, "announce interval (s)")
	logf := fs.String("log", "", "announce log (one line per announce)")
	swarmOn := fs.Bool("swarm", false, "a leecher also gets the other leechers: each takes a big piece's blocks from several peers, so the seeder is asked for parts of pieces, as in a real swarm")
	everybody := fs.Bool("everybody", false, "every peer gets all the others, a seeder too, as from a public tracker")
	portip := fs.String("portip", "", "port=ip,...: a peer announcing this port is listed at this address (a seeder bound to an address of its own announces from the unit's main one)")
	fs.Parse(args)
	byPort := map[int]net.IP{}
	for _, kv := range strings.Split(*portip, ",") {
		if p, ip, ok := strings.Cut(kv, "="); ok {
			n, _ := strconv.Atoi(p)
			byPort[n] = net.ParseIP(ip)
		}
	}
	var mu sync.Mutex
	swarms := map[string]swarm{}
	var lw io.Writer = io.Discard
	if *logf != "" {
		f, err := os.OpenFile(*logf, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0o644)
		if err == nil {
			lw = f
		}
	}
	http.HandleFunc("/announce", func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		ih := q.Get("info_hash")
		port, _ := strconv.Atoi(q.Get("port"))
		left, _ := strconv.ParseInt(q.Get("left"), 10, 64)
		host, _, _ := net.SplitHostPort(r.RemoteAddr)
		ip := net.ParseIP(host)
		if v := net.ParseIP(q.Get("ip")); v != nil && v.To4() != nil {
			ip = v
		}
		if v, ok := byPort[port]; ok && v != nil {
			ip = v
		}
		key := fmt.Sprintf("%s:%d", ip, port)
		mu.Lock()
		s := swarms[ih]
		if s == nil {
			s = swarm{}
			swarms[ih] = s
		}
		if q.Get("event") == "stopped" {
			delete(s, key)
		} else {
			s[key] = &peer{ip: ip.To4(), port: port, seed: left == 0, seen: time.Now()}
		}
		var out []*peer
		complete, incomplete := 0, 0
		for k, p := range s {
			if time.Since(p.seen) > time.Hour { // a peer leaves on "stopped"; an hour covers a seeder still checking 200 torrents
				delete(s, k)
				continue
			}
			if p.seed {
				complete++
			} else {
				incomplete++
			}
			// a leecher gets the seeders (with -swarm the other leechers too); a seeder gets nobody, except with -everybody
			if (*everybody || left > 0 && (p.seed || *swarmOn)) && k != key && p.ip != nil {
				out = append(out, p)
			}
		}
		mu.Unlock()
		rand.Shuffle(len(out), func(i, j int) { out[i], out[j] = out[j], out[i] })
		fmt.Fprintf(lw, "%s %x %s left=%d event=%s ua=%q peers=%d\n", time.Now().UTC().Format("15:04:05"), ih, key, left, q.Get("event"), r.UserAgent(), len(out))
		var b bytes.Buffer
		fmt.Fprintf(&b, "d8:completei%de10:incompletei%de8:intervali%de12:min intervali%de5:peers", complete, incomplete, *interval, *interval/2)
		var cp bytes.Buffer
		for _, p := range out {
			cp.Write(p.ip)
			binary.Write(&cp, binary.BigEndian, uint16(p.port))
		}
		fmt.Fprintf(&b, "%d:", cp.Len())
		b.Write(cp.Bytes())
		b.WriteString("e")
		w.Header().Set("Content-Type", "text/plain")
		w.Write(b.Bytes())
	})
	http.HandleFunc("/scrape", func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("d5:filesdee"))
	})
	fmt.Fprintln(os.Stderr, http.ListenAndServe(*addr, nil))
}
