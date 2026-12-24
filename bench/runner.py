#!/usr/bin/env python3
"""The part of bench that runs inside the rig container on the machine (rig.sh starts it there).

  runner.py path --seed CLIENT[:TRANSPORT[:BINARY]] --leech CLIENT[:TRANSPORT[:BINARY]]
            [--mib 512] [--torrents 1] [--rate MBIT --rtt MS [--jitter MS] [--loss PERCENT] [--queue MS] [--mtu BYTES] [--late PERCENT] [--tcp-control cubic|bbr]] [--limit SECONDS] [--equal]
            [--no-tcp]
  runner.py swarm --mode seed|leech --client CLIENT[:TRANSPORT[:BINARY]] --peers N --torrents N --per-torrent N
            [--total-mib 3000] [--seconds 40] [--peer-rate MIB] [--tcp-only SHARE] [--utp-only SHARE]
            [--rate MBIT --rtt MS [--rate-back MBIT] [--jitter MS] [--loss PERCENT] [--queue MS] [--mtu BYTES] [--late PERCENT] [--tcp-control cubic|bbr]]
            [--limit SECONDS] [--equal] [--lan]

path: one seeder and one downloader in network namespaces of their own, a tracker on the seeder's side that gives the
downloader the seeder's address, and between them either a plain veth pair (no --rate) or a path with a rate, a round
trip, random loss and a queue (duel pathemu: these kernels have no netem). Prints one JSON line per run: time, MiB/s,
CPU seconds per GiB of both sides, peak memory, and the datagrams and TCP segments the downloader's namespace received,
which prove the transport. With --no-tcp neither client can open a TCP connection to the other one, as between two
peers behind routers that let only UDP through.

swarm: one client among generated peers (swarm/swarm.cc), each with an address of its own. --mode seed: the peers have
everything, the client downloads all torrents at once until it has them (--limit at most). --mode leech: the client has
everything and serves the peers until they have everything (--seconds at most).
"""
import argparse
import hashlib
import json
import os
import shutil
import socket
import struct
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from clients import CLIENTS  # noqa: E402

BIN = "/b/bin"
WORK = "/work"
SEED, LEECH = "seed", "leech"
# 198.18.0.0/15 is the benchmark range: a client takes its addresses for ones on the internet. use_lan() changes them.
SEED_ADDRESS, LEECH_ADDRESS, PEERS_NETWORK = "198.19.0.1", "198.19.0.2", "198.18"
TRACKER_PORT = 6970
SEED_PORT, LEECH_PORT = 21000, 22000
OTHER_PORT = 23000


def use_lan():
    """private addresses for both sides and all peers, as in one home"""
    global SEED_ADDRESS, LEECH_ADDRESS, PEERS_NETWORK
    SEED_ADDRESS, LEECH_ADDRESS, PEERS_NETWORK = "10.90.0.1", "10.90.0.2", "10.91"


def run(command, check=True):
    result = subprocess.run(command, shell=True, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
    if check and result.returncode:
        raise SystemExit("%s\n%s" % (command, result.stdout))
    return result.stdout


def bencode(value):
    if isinstance(value, int):
        return b"i%de" % value
    if isinstance(value, str):
        value = value.encode()
    if isinstance(value, bytes):
        return b"%d:%s" % (len(value), value)
    if isinstance(value, list):
        return b"l" + b"".join(map(bencode, value)) + b"e"
    return b"d" + b"".join(bencode(key) + bencode(value[key]) for key in sorted(value)) + b"e"


def make_payload(folder, torrents, mib, piece=1 << 20):
    """random files, and a torrent for each; kept for the next run of the same size, since they fill the memory disk"""
    names = []
    os.makedirs(folder, exist_ok=True)
    for name in os.listdir(folder):
        if not name.startswith("payload-%s-%d-" % (SEED_ADDRESS, mib)):
            os.unlink("%s/%s" % (folder, name))
    free = os.statvfs(folder)
    if free.f_blocks * free.f_frsize < 2 * torrents * (mib << 20):
        raise SystemExit("%s is too small for two copies of %d MiB" % (folder, torrents * mib))
    for index in range(torrents):
        name = "payload-%s-%d-%d" % (SEED_ADDRESS, mib, index)
        path, torrent = "%s/%s" % (folder, name), "%s/%s.torrent" % (folder, name)
        if not os.path.exists(torrent):
            hashes = b""
            with open(path, "wb") as out:
                left = mib << 20
                while left:
                    block = os.urandom(min(piece, left))
                    out.write(block)
                    hashes += hashlib.sha1(block).digest()
                    left -= len(block)
            info = {"name": name, "length": mib << 20, "piece length": piece, "pieces": hashes}
            open(torrent, "wb").write(bencode({"announce": "http://%s:%d/announce" % (SEED_ADDRESS, TRACKER_PORT), "info": info}))
        names.append(torrent)
    return names


class Path:
    """the two namespaces and what joins them"""

    def __init__(self, rate=None, rtt=0.0, loss=0.0, queue=100.0, tcp_control=None, mtu=0, late=0.0, rate_back=None, packets=None, jitter=0.0):
        """rate and queue (ms at that rate, or packets) hold for both directions; rate_back is another rate from LEECH to SEED"""
        self.process = None
        self.stats = WORK + "/path.jsonl"
        for name in (SEED, LEECH):
            run("ip netns del %s" % name, check=False)
            run("ip netns add %s && ip -n %s link set lo up" % (name, name))
            if tcp_control:
                run("ip netns exec %s sysctl -w net.ipv4.tcp_congestion_control=%s" % (name, tcp_control))
        if rate:
            # Two exponential delays, one each way, of mean m: neighbouring round trips differ by 1.5 m on average.
            one_way_jitter = jitter / 1.5
            packets = packets or max(20, int(rate * 1e6 / 8 * queue / 1000 / 1500))
            if os.path.exists(self.stats):
                os.unlink(self.stats)
            self.process = subprocess.Popen(
                [BIN + "/duel", "pathemu", "-a", "tunS", "-b", "tunL", "-rate", str(rate), "-rate-back", str(rate_back or rate),
                 "-delay", "%.3fms" % (rtt / 2), "-jitter", "%.3fms" % one_way_jitter, "-loss", str(loss / 100), "-queue", str(packets), "-mtu", str(mtu),
                 "-late", str(late / 100), "-nas", LEECH_ADDRESS, "-stats", self.stats], stdout=subprocess.PIPE, text=True)
            if "ready" not in self.process.stdout.readline():
                raise SystemExit("pathemu did not start")
        else:
            run("ip link add tunS type veth peer name tunL")
        for name, device, address in ((SEED, "tunS", SEED_ADDRESS), (LEECH, "tunL", LEECH_ADDRESS)):
            run("ip link set %s netns %s" % (device, name))
            run("ip -n %s addr add %s/24 dev %s" % (name, address, device))
            run("ip -n %s link set %s txqueuelen 10000 up" % (name, device))
            run("ip -n %s route add default dev %s" % (name, device))

    def close_tcp(self):
        """a connection attempt over TCP fails at once; the tracker stays within reach"""
        for name, address, port in ((SEED, LEECH_ADDRESS, LEECH_PORT), (LEECH, SEED_ADDRESS, SEED_PORT)):
            run("ip -n %s rule add ipproto tcp to %s dport %d prohibit" % (name, address, port))

    def counters(self, name):
        """datagrams and TCP segments a namespace has received, and TCP segments and UDP drops"""
        lines = run("ip netns exec %s cat /proc/net/snmp" % name).splitlines()
        table = {}
        for head, values in zip(lines[::2], lines[1::2]):
            kind = head.split(":")[0]
            table.update({kind + key: int(value) for key, value in zip(head.split()[1:], values.split()[1:])})
        return {"udp": table["UdpInDatagrams"], "udp_drops": table["UdpRcvbufErrors"], "tcp": table["TcpInSegs"],
                "tcp_resent": table["TcpRetransSegs"]}

    def last_stats(self):
        try:
            return json.loads(open(self.stats).read().splitlines()[-1])
        except (OSError, IndexError):
            return {}

    def close(self):
        if self.process:
            self.process.terminate()
            self.process.wait()
        for name in (SEED, LEECH):
            run("ip netns del %s" % name, check=False)


def common_piece(length):
    """the bytes every piece of a generated torrent has, the same sequence as in swarm.cc (32-bit xorshift)"""
    state, words = 2463534242, bytearray()
    for _ in range(length // 4):
        state ^= (state << 13) & 0xffffffff
        state ^= state >> 17
        state ^= (state << 5) & 0xffffffff
        words += state.to_bytes(4, "little")
    return bytes(words)


def make_swarm_torrents(folder, count, mib, with_data):
    """count torrents of mib MiB each and swarm's list of them; their data is one file with count names"""
    shutil.rmtree(folder, ignore_errors=True)
    os.makedirs(folder)
    piece_length = 1 << 20 if mib >= 100 else 1 << 18
    piece = common_piece(piece_length)
    pieces = (mib << 20) // piece_length
    hashes = hashlib.sha1(piece).digest() * pieces
    torrents, lines, first = [], [], None
    for index in range(count):
        name = "swarm-%d-%d" % (count, index)
        info = {"name": name, "length": mib << 20, "piece length": piece_length, "pieces": hashes}
        torrent = "%s/%s.torrent" % (folder, name)
        open(torrent, "wb").write(bencode({"announce": "http://%s:%d/announce" % (SEED_ADDRESS, TRACKER_PORT), "info": info}))
        lines.append("%s %d %d" % (hashlib.sha1(bencode(info)).hexdigest(), piece_length, mib << 20))
        torrents.append(torrent)
        if with_data and first is None:
            first = "%s/%s" % (folder, name)
            with open(first, "wb") as out:
                for _ in range(pieces):
                    out.write(piece)
        elif with_data:
            os.link(first, "%s/%s" % (folder, name))
    open(folder + "/list", "w").write("\n".join(lines) + "\n")
    return torrents


def parse_client(text, namespace, folder, port, options):
    parts = text.split(":")
    name, transport, binary = parts[0], (parts[1] if len(parts) > 1 else "both"), (parts[2] if len(parts) > 2 else "rtorrent")
    return CLIENTS[name](namespace, folder, port, transport, BIN + "/" + binary, equal=options.equal,
                         extra=(options.seed_extra if namespace == SEED else options.leech_extra) or "")


def wait_for(condition, seconds, step=0.05):
    deadline = time.time() + seconds
    while time.time() < deadline:
        if condition():
            return True
        time.sleep(step)
    return False


def steady_speed(samples, had):
    """MiB/s between the first and the last tenth of the bytes: without the start of the client and its first announce"""
    begin = next((sample for sample in samples if sample[1] >= had * 0.1), None)
    end = next((sample for sample in samples if sample[1] >= had * 0.9), None)
    if not had or end[0] <= begin[0]:
        return None
    return round((end[1] - begin[1]) / (end[0] - begin[0]) / (1 << 20), 1)


def one_per_second(samples):
    """MiB had at every whole second"""
    curve = []
    for at, had in samples:
        if at >= len(curve) + 1:
            curve.append(had >> 20)
    return curve


def other_program_receives():
    """the far end of OtherProgram: counts what arrives and prints it"""
    server = socket.create_server((LEECH_ADDRESS, OTHER_PORT))
    print("ready", flush=True)
    connection, received = server.accept()[0], 0
    try:
        while data := connection.recv(1 << 20):
            received += len(data)
    except ConnectionResetError:
        pass
    print(received, flush=True)


def other_program_sends(begin, seconds):
    """the near end of OtherProgram; at the end it drops what it has not sent"""
    time.sleep(begin)
    upload = socket.socket()
    upload.setsockopt(socket.IPPROTO_TCP, socket.TCP_CONGESTION, b"cubic")
    upload.connect((LEECH_ADDRESS, OTHER_PORT))
    upload.settimeout(0.5)
    end, data = time.time() + seconds, bytes(1 << 16)
    while time.time() < end:
        try:
            upload.send(data)
        except socket.timeout:
            pass
    upload.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
    upload.close()


class OtherProgram:
    """a plain TCP upload (cubic) of another program over the same line, from second `begin` for `seconds`"""

    def __init__(self, begin, seconds):
        self.begin, self.seconds = begin, seconds
        this = [sys.executable, os.path.abspath(__file__)]
        self.receiver = subprocess.Popen(["ip", "netns", "exec", LEECH, *this, "other-program-receives"], stdout=subprocess.PIPE, text=True)
        self.receiver.stdout.readline()
        self.sender = subprocess.Popen(["ip", "netns", "exec", SEED, *this, "other-program-sends", str(begin), str(seconds)])

    def result(self, samples):
        """MiB/s of the other program, and ours before it and while it runs"""
        self.sender.wait()
        other = int(self.receiver.communicate(timeout=30)[0])

        def ours(begin, end):
            inside = [sample for sample in samples if begin <= sample[0] <= end]
            return round((inside[-1][1] - inside[0][1]) / (inside[-1][0] - inside[0][0]) / (1 << 20), 2) if len(inside) > 1 else None

        return {"other_mib_s": round(other / self.seconds / (1 << 20), 2), "alone_mib_s": ours(self.begin / 2, self.begin),
                "together_mib_s": ours(self.begin + 5, self.begin + self.seconds)}


def path_run(options):
    os.makedirs(WORK, exist_ok=True)
    payload = WORK + "/payload"
    torrents = make_payload(payload, options.torrents, options.mib)
    path = Path(options.rate, options.rtt, options.loss, options.queue, options.tcp_control, options.mtu, options.late, jitter=options.jitter)
    if options.no_tcp:
        path.close_tcp()
    tracker = subprocess.Popen(["ip", "netns", "exec", SEED, BIN + "/duel", "tracker", "-addr", ":%d" % TRACKER_PORT,
                                "-interval", "5"], stderr=subprocess.DEVNULL)
    seeder = parse_client(options.seed, SEED, WORK + "/seed", SEED_PORT, options)
    leecher = parse_client(options.leech, LEECH, WORK + "/leech", LEECH_PORT, options)
    try:
        seeder.start()
        for torrent in torrents:
            seeder.add(torrent, payload)
        if not wait_for(lambda: seeder.progress()[1] == len(torrents), 300):
            raise SystemExit("the seeder has %s" % (seeder.progress(),))
        time.sleep(2)
        leecher.start()
        cpu_seed, cpu_leech, before = seeder.usage(), leecher.usage(), path.counters(LEECH)
        other = OtherProgram(*options.other_program) if options.other_program else None
        started = time.time()
        for torrent in torrents:
            leecher.add(torrent)
        samples = []
        while True:
            now = time.time()
            count, complete, had = leecher.progress()
            samples.append((now - started, had))
            if complete == len(torrents) or now - started > options.limit:
                break
            time.sleep(0.05)
        seconds = now - started
        details = {"seed": seeder.details(), "leech": leecher.details()}
        versions = {"seed": seeder.version(), "leech": leecher.version()}
        path_now = path.last_stats().get("ab") or {}
        cpu_seed_end, cpu_leech_end, after = seeder.usage(), leecher.usage(), path.counters(LEECH)
        beside = other.result(samples) if other else None
    finally:
        leecher.stop()
        seeder.stop()
        tracker.kill()
        tracker.wait()
        path_stats = path.last_stats()
        path.close()
    gib = max(had, 1) / (1 << 30)
    result = {
        "seed": options.seed, "leech": options.leech, "versions": versions, "equal": options.equal, "torrents": len(torrents), "mib": options.mib,
        "no_tcp": options.no_tcp, "rate": options.rate, "rtt": options.rtt, "jitter": options.jitter, "loss": options.loss, "queue": options.queue, "mtu": options.mtu, "late": options.late, "tcp_control": options.tcp_control, "complete": complete, "seconds": round(seconds, 2),
        "first_byte": round(next((at for at, bytes_had in samples if bytes_had), 0), 2), "had_mib": had >> 20,
        "mib_s": round((had >> 20) / seconds, 1), "steady_mib_s": steady_speed(samples, had),
        "cpu_seed": round((cpu_seed_end[0] + cpu_seed_end[1] - cpu_seed[0] - cpu_seed[1]) / gib, 2),
        "cpu_leech": round((cpu_leech_end[0] + cpu_leech_end[1] - cpu_leech[0] - cpu_leech[1]) / gib, 2),
        "rss_seed": round(cpu_seed_end[2]), "rss_leech": round(cpu_leech_end[2]),
        "received": {key: after[key] - before[key] for key in after}, "path": path_stats.get("ab"),
        "queue_wait_ms": round(path_now["waited_us"] / path_now["queued"] / 1000, 1) if path_now.get("queued") else None, "beside": beside,
        "curve": one_per_second(samples)[:60], "details": details}
    if hasattr(leecher, "call"):
        details["leech"] += [line.split("stream ended : ", 1)[1].strip() for line in open(leecher.folder + "/log", errors="replace") if "stream ended" in line][:4]
    if hasattr(seeder, "call"):
        details["seed"] += [line.split("stream ended : ", 1)[1].strip() for line in open(seeder.folder + "/log", errors="replace") if "stream ended" in line][:4]
    print(json.dumps(result), flush=True)
    if not options.keep:
        shutil.rmtree(WORK + "/leech", ignore_errors=True)
        shutil.rmtree(WORK + "/seed", ignore_errors=True)
    return 0 if complete == len(torrents) else 1


def between(lines, begin, end, *keys):
    """what the generator's counters gained between two moments, a second"""
    first = next((line for line in lines if line["at"] >= begin), lines[-1])
    last = next((line for line in reversed(lines) if line["at"] <= end), lines[-1])
    span = max(last["at"] - first["at"], 0.001)
    return sum(last[key] - first[key] for key in keys) / span


def open_peers_network():
    """every generated peer has an address of its own on SEED's side"""
    run("ip -n %s route add local %s.0.0/16 dev lo" % (SEED, PEERS_NETWORK))
    run("ip -n %s route add %s.0.0/16 via %s" % (LEECH, PEERS_NETWORK, SEED_ADDRESS))
    # A connection attempt over TCP to a peer that only uTP reaches is lost, as at a router that forwards no port.
    run("ip -n %s rule add iif tunS ipproto tcp to %s.128.0/17 blackhole" % (SEED, PEERS_NETWORK))


def start_generator(options, folder, stats, ramp=0.0):
    process = subprocess.Popen([
        "ip", "netns", "exec", SEED, BIN + "/swarm", "--mode", options.mode, "--torrents", folder + "/list", "--stats", stats,
        "--peers", str(options.peers), "--per-torrent", str(options.per_torrent), "--target", "%s:%d" % (LEECH_ADDRESS, LEECH_PORT),
        "--network", PEERS_NETWORK + ".0.0", "--tracker", "%s:%d" % (SEED_ADDRESS, TRACKER_PORT), "--ramp", str(ramp),
        "--peer-rate", str(options.peer_rate * (1 << 20)), "--tcp-only", str(options.tcp_only), "--utp-only", str(options.utp_only),
        "--threads", str(options.threads)], stdout=subprocess.PIPE, text=True)
    if "ready" not in process.stdout.readline():
        raise SystemExit("the generator did not start")
    return process


def swarm_run(options):
    os.makedirs(WORK, exist_ok=True)
    shutil.rmtree(WORK + "/payload", ignore_errors=True)
    folder, stats = WORK + "/swarm", WORK + "/swarm.jsonl"
    mib = options.total_mib // options.torrents
    torrents = make_swarm_torrents(folder, options.torrents, mib, options.mode == "leech")
    if os.path.exists(stats):
        os.unlink(stats)
    path = Path(options.rate, options.rtt, options.loss, options.queue, options.tcp_control, options.mtu, options.late, options.rate_back, jitter=options.jitter)
    open_peers_network()
    options.seed_extra = options.leech_extra = options.extra
    client = parse_client(options.client, LEECH, WORK + "/leech", LEECH_PORT, options)
    generator = None

    def read_stats():
        return [json.loads(line) for line in open(stats) if line.endswith("\n")]

    samples, complete, memory = [], 0, 0
    wanted, copies = options.torrents * (mib << 20), options.torrents * options.per_torrent
    try:
        client.start()
        if options.mode == "leech":
            for torrent in torrents:
                client.add(torrent, folder)
            if not wait_for(lambda: client.progress()[1] == len(torrents), 600, 1):
                raise SystemExit("the client has %s" % (client.progress(),))
            time.sleep(2)
        generator = start_generator(options, folder, stats)
        usage_begin, before, started = client.usage(), path.counters(LEECH), time.time()
        if options.mode == "seed":
            for torrent in torrents:
                client.add(torrent)
        while True:
            time.sleep(0.5)
            now = time.time() - started
            if generator.poll() is not None:
                raise SystemExit(f"the peer generator ended with code {generator.returncode} after {now:.1f} s")
            usage = client.usage()
            memory = max(memory, client.private_memory())
            samples.append((now, usage[0] + usage[1]))
            if options.mode == "leech" and (now >= options.seconds or (read_stats() or [{"complete": 0}])[-1]["complete"] == copies):
                break
            if options.mode == "seed":
                lines = read_stats()
                if lines and lines[-1]["sent_tcp"] + lines[-1]["sent_utp"] >= wanted:
                    complete = client.progress()[1]
                if complete == len(torrents) or now > options.limit:
                    break
        usage_end, after, seconds, lines = client.usage(), path.counters(LEECH), time.time() - started, read_stats()
        if options.mode == "seed":
            complete = client.progress()[1]
        details, version = client.details(), client.version()
    finally:
        if generator:
            generator.terminate()
            generator.wait()
        client.stop()
        path_stats = path.last_stats()
        path.close()

    # A busy client can take minutes to answer the questions after the run, and the peers go on receiving meanwhile: for the
    # serving client the bytes and the time come from the last line written before those questions.
    if options.mode == "seed":
        lines = read_stats()
    last = lines[-1]
    keys = ("sent_tcp", "sent_utp") if options.mode == "seed" else ("received_tcp", "received_utp")
    moved = last[keys[0]] + last[keys[1]]
    cpu = usage_end[0] + usage_end[1] - usage_begin[0] - usage_begin[1]
    had = min(moved, wanted) if options.mode == "seed" else moved
    is_finished = complete == options.torrents if options.mode == "seed" else last["complete"] == copies
    if options.mode == "leech":
        seconds = next(line["at"] for line in lines if line["complete"] == copies) if is_finished else last["at"]
    result = {
        "mode": options.mode, "client": options.client, "version": version, "equal": options.equal, "peers": options.peers, "torrents": options.torrents,
        "per_torrent": options.per_torrent, "torrent_mib": mib, "peer_rate": options.peer_rate, "tcp_only": options.tcp_only,
        "utp_only": options.utp_only, "rate": options.rate, "rate_back": options.rate_back, "rtt": options.rtt, "jitter": options.jitter, "loss": options.loss, "queue": options.queue, "mtu": options.mtu, "late": options.late, "tcp_control": options.tcp_control,
        "complete": complete if options.mode == "seed" else last["complete"], "finished": is_finished, "seconds": round(seconds, 1),
        "mib_s": round(had / seconds / (1 << 20), 1),
        "over_utp": round(last[keys[1]] / max(moved, 1), 3), "moved_mib": moved >> 20,
        "cpu": round(cpu / max(had / (1 << 30), 0.001), 2),
        "cores": round(cpu / seconds, 2), "rss": round(usage_end[2]), "private": round(memory),
        "peers_served": last["peers_served"], "utp_only_peers": last["utp_only"], "utp_only_served": last["utp_only_served"],
        "most_open": max(line["open_tcp"] + line["open_utp"] for line in lines), "generator_cores": round(last["cpu"] / last["at"], 2),
        "received": {key: after[key] - before[key] for key in after}, "generator": last,
        "path": path_stats, "details": details,
        "curve": [round(between(lines, at, at + 1, *keys) / (1 << 20)) for at in range(int(min(seconds, 120)))]}
    print(json.dumps(result), flush=True)
    if not options.keep:
        for name in ("leech", "swarm"):
            shutil.rmtree(WORK + "/" + name, ignore_errors=True)
    return 0


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("other-program-receives")
    sends = commands.add_parser("other-program-sends")
    sends.add_argument("begin", type=float)
    sends.add_argument("seconds", type=float)
    one = commands.add_parser("path")
    one.add_argument("--seed", required=True)
    one.add_argument("--leech", required=True)
    one.add_argument("--seed-extra", default="")
    one.add_argument("--leech-extra", default="")
    one.add_argument("--mib", type=int, default=512)
    one.add_argument("--torrents", type=int, default=1)
    one.add_argument("--rate", type=float)
    one.add_argument("--rtt", type=float, default=0)
    one.add_argument("--loss", type=float, default=0)
    one.add_argument("--queue", type=float, default=100)
    one.add_argument("--mtu", type=int, default=0, help="the path drops larger packets and tells nobody")
    one.add_argument("--jitter", type=float, default=0, help="mean difference between neighbouring round trips, ms")
    one.add_argument("--late", type=float, default=0, help="percent of the data packets that arrive 2 ms late, behind later ones")
    one.add_argument("--other-program", type=float, nargs=2, metavar=("BEGIN", "SECONDS"), help="another program uploads over the same line then")
    one.add_argument("--tcp-control")
    one.add_argument("--limit", type=float, default=60)
    one.add_argument("--equal", action="store_true")
    one.add_argument("--no-tcp", action="store_true")
    one.add_argument("--keep", action="store_true")
    many = commands.add_parser("swarm")
    many.add_argument("--mode", choices=("seed", "leech"), required=True)
    many.add_argument("--client", required=True)
    many.add_argument("--extra", default="")
    many.add_argument("--peers", type=int, default=100)
    many.add_argument("--torrents", type=int, default=10)
    many.add_argument("--per-torrent", type=int, default=50)
    many.add_argument("--total-mib", type=int, default=3000)
    many.add_argument("--seconds", type=float, default=40)
    many.add_argument("--limit", type=float, default=180)
    many.add_argument("--peer-rate", type=float, default=0, help="MiB/s each peer sends or takes at most")
    many.add_argument("--tcp-only", type=float, default=0)
    many.add_argument("--utp-only", type=float, default=0)
    many.add_argument("--threads", type=int, default=4)
    many.add_argument("--rate", type=float)
    many.add_argument("--rate-back", type=float, help="Mbit/s from the client to the peers, where a home line has less")
    many.add_argument("--rtt", type=float, default=0)
    many.add_argument("--loss", type=float, default=0)
    many.add_argument("--queue", type=float, default=100)
    many.add_argument("--mtu", type=int, default=0, help="the path drops larger packets and tells nobody")
    many.add_argument("--jitter", type=float, default=0, help="mean difference between neighbouring round trips, ms")
    many.add_argument("--late", type=float, default=0, help="percent of the data packets that arrive 2 ms late, behind later ones")
    many.add_argument("--tcp-control")
    many.add_argument("--equal", action="store_true")
    many.add_argument("--keep", action="store_true")
    for command in (one, many):
        command.add_argument("--lan", action="store_true", help="both sides and all peers have private addresses")
    options = parser.parse_args()
    if getattr(options, "lan", False):
        use_lan()
    sys.exit({"path": path_run, "swarm": swarm_run, "other-program-receives": lambda _: other_program_receives(),
              "other-program-sends": lambda given: other_program_sends(given.begin, given.seconds)}[options.command](options))


if __name__ == "__main__":
    main()
