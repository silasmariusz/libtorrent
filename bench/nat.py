#!/usr/bin/env python3
"""Peers behind routers: who gets a connection to whom, and what everybody receives (rig.sh 11 run nat ...).

  nat.py run --public CLIENT[:TRANSPORT[:BINARY]] ... --home NAT=CLIENT[:TRANSPORT[:BINARY]] ...
             [--seconds 420] [--spread 60] [--delay 5-60] [--up KIB] [--mib 1024] [--until-pair] [--random N] [--name TEXT]
  nat.py matrix CELLS RESULTS [--rounds N] [--side-by-side N] [--only TEXT]
  nat.py table RESULTS

run: an internet of its own (one switch, 198.51.100.0/24, addresses that are nobody's), a tracker, the public peers, and
each home peer in a network of its own (192.168.1.2) behind a router of its own, over a line of 100 Mbit/s with a delay
of its own (--delay: from and to, ms, one way; duel pathemu). The first home peer has the data, or the first public one
with --public-seed; everybody else downloads. The public peers are there first, the home peers come at random moments of
the next --spread seconds, and the tracker names each peer all that came before it. Prints one JSON line: for each pair
of home peers the second at which a connection between them was seen, what each peer received, and the clients' own
counters.

NAT is what the router does with packets from outside that nobody inside has asked for, and with the ports it uses:
  restricted  drops them; uses the port of the peer (Linux MASQUERADE, most home routers)
  reject      the same, and answers that the port is closed (OpenWrt's default)
  symmetric   drops them; uses a new random port for every address it sends to
TCP connections from outside get the same treatment. No router forwards a port.
"""
import argparse
import concurrent.futures
import itertools
import json
import os
import random
import shlex
import shutil
import statistics
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from clients import CLIENTS, HERTZ  # noqa: E402,F401
from runner import bencode, run  # noqa: E402

BIN = "/b/bin"
WORK = "/work"
TRACKER = "198.51.100.1"
TRACKER_PORT = 6970
FIRST_PORT = 21000
HEAD_START = 5  # seconds the public peers have before the first home peer


# ---- the network ----

def add_namespace(name):
    run("ip netns del %s" % name, check=False)
    run("ip netns add %s && ip -n %s link set lo up" % (name, name))


def join(namespace, device, address, switch, port):
    """a cable between a namespace and the switch"""
    run("ip link add %s netns %s type veth peer name %s netns %s" % (device, namespace, port, switch))
    run("ip -n %s link set %s master wan up" % (switch, port))
    run("ip -n %s addr add %s dev %s && ip -n %s link set %s up" % (namespace, address, device, namespace, device))


def close_router(router, nat):
    """the rules of a home router"""
    rules = ["-t nat -A POSTROUTING -o wan0 -j MASQUERADE" + (" --random-fully" if nat == "symmetric" else ""),
             "-A FORWARD -i wan0 -m conntrack --ctstate ESTABLISHED,RELATED -j ACCEPT",
             "-A INPUT -i wan0 -m conntrack --ctstate ESTABLISHED,RELATED -j ACCEPT"]
    if nat == "reject":
        rules += ["-A %s -i wan0 -p tcp -j REJECT --reject-with tcp-reset" % chain for chain in ("FORWARD", "INPUT")]
        rules += ["-A %s -i wan0 -j REJECT" % chain for chain in ("FORWARD", "INPUT")]
    else:
        rules += ["-A %s -i wan0 -j DROP" % chain for chain in ("FORWARD", "INPUT")]
    for rule in rules:
        run("ip netns exec %s iptables-legacy %s" % (router, rule))
    run("ip netns exec %s sh -c 'echo 1 > /proc/sys/net/ipv4/ip_forward'" % router)


class Internet:
    def __init__(self, tag):
        self.tag, self.namespaces, self.lines, self.count = tag, [], [], 0
        self.switch = self.namespace("net")
        run("ip -n %s link add wan type bridge && ip -n %s link set wan up" % (self.switch, self.switch))
        self.tracker = self.namespace("tracker")
        join(self.tracker, "eth0", TRACKER + "/24", self.switch, "tracker")

    def namespace(self, name):
        name = "%s-%s" % (self.tag, name)
        add_namespace(name)
        self.namespaces.append(name)
        return name

    def public(self):
        """a namespace with an address of its own"""
        self.count += 1
        name, address = self.namespace("p%d" % self.count), "198.51.100.%d" % (10 + self.count)
        join(name, "eth0", address + "/24", self.switch, "p%d" % self.count)
        return name, address

    def home(self, nat, delay):
        """a namespace behind a router, with a line of that delay (ms) between the two, and the router's address"""
        self.count += 1
        router, name = self.namespace("r%d" % self.count), self.namespace("h%d" % self.count)
        address = "198.51.100.%d" % (10 + self.count)
        join(router, "wan0", address + "/24", self.switch, "r%d" % self.count)
        ends = [(self.tag + side + str(self.count), namespace, device, own) for side, namespace, device, own in (
            ("a", name, "eth0", "192.168.1.2"), ("b", router, "lan0", "192.168.1.1"))]
        line = subprocess.Popen([BIN + "/duel", "pathemu", "-a", ends[0][0], "-b", ends[1][0], "-rate", "100", "-delay",
                                 "%.1fms" % delay], stdout=subprocess.PIPE, text=True)
        self.lines.append(line)
        if "ready" not in line.stdout.readline():
            raise SystemExit("pathemu did not start")
        for made, namespace, device, own in ends:
            run("ip link set %s netns %s name %s" % (made, namespace, device))
            run("ip -n %s addr add %s/24 dev %s && ip -n %s link set %s up" % (namespace, own, device, namespace, device))
        run("ip -n %s route add default via 192.168.1.1" % name)
        close_router(router, nat)
        return name, address

    def close(self):
        for line in self.lines:
            line.terminate()
            line.wait()
        for name in self.namespaces:
            run("ip netns del %s" % name, check=False)


# ---- the peers ----

def make_payload(folder, mib, piece=1 << 20):
    """one file of random data and its torrent, for all runs of this size"""
    import fcntl
    import hashlib
    name = "nat-%d" % mib
    path, torrent = "%s/%s" % (folder, name), "%s/%s.torrent" % (folder, name)
    os.makedirs(folder, exist_ok=True)
    with open(folder + "/lock", "w") as lock:
        fcntl.flock(lock, fcntl.LOCK_EX)
        if not os.path.exists(torrent):
            hashes = b""
            with open(path, "wb") as out:
                for _ in range(mib):
                    block = os.urandom(piece)
                    out.write(block)
                    hashes += hashlib.sha1(block).digest()
            info = {"name": name, "length": mib << 20, "piece length": piece, "pieces": hashes}
            with open(torrent, "wb") as out:
                out.write(bencode({"announce": "http://%s:%d/announce" % (TRACKER, TRACKER_PORT), "info": info}))
    return torrent


def upload_limit(client, kib):
    """the line of the client's settings that limits its upload; the clients count in KiB/s"""
    return {"rtorrent": "throttle.global_up.max_rate.set_kb = %d" % kib,
            "qbittorrent": "Session\\GlobalUPSpeedLimit=%d" % kib,
            "transmission": json.dumps({"speed-limit-up": kib, "speed-limit-up-enabled": True})}[client] if kib else ""


class Peer:
    def __init__(self, name, spec, nat, namespace, address, port, folder, kib):
        parts = spec.split(":")
        self.name, self.spec, self.nat, self.address = name, spec, nat, address
        self.client = CLIENTS[parts[0]](
            namespace, folder, port, parts[1] if len(parts) > 1 else "both",
            BIN + "/" + (parts[2] if len(parts) > 2 else "rtorrent"), extra=upload_limit(parts[0], kib))
        self.received = self.finished = 0
        self.most_connections = {}

    def connections(self):
        """the addresses of the peers it has a connection to, one for each connection"""
        client = self.client
        if client.name == "rtorrent":
            hashes = client.call("download_list", "")
            return [row[0] for item in hashes for row in client.call("p.multicall", item, "", "p.address=")]
        if client.name == "qbittorrent":
            rows = json.loads(client.http("GET", "/api/v2/torrents/info")[1])
            return [peer["ip"] for row in rows for peer in json.loads(
                client.http("GET", "/api/v2/sync/torrentPeers?hash=" + row["hash"])[1]).get("peers", {}).values()
                if peer.get("client")]  # it lists peers it is still dialling too, and has no name for those
        return [peer["address"] for row in client.rpc("torrent-get", fields=["peers"])["torrents"] for peer in row["peers"]]

    def counters(self):
        if self.client.name != "rtorrent":
            return {}
        return {key: value for key, value in self.client.call("protocol.utp.statistics").items() if key.startswith("hole_punch")}

    def punch_log(self):
        """what the engine wrote about hole punching"""
        try:
            lines = open(self.client.folder + "/log", errors="replace").read().splitlines()
        except OSError:
            return []
        return [line for line in lines if "hole_punch->" in line]


def nat_run(options):
    tag = "n%d" % os.getpid()
    chance = random.Random(options.random)
    folder = "%s/%s" % (WORK, tag)
    torrent = make_payload(WORK + "/nat-payload", options.mib)
    internet = Internet(tag)
    peers, delays, tracker = [], [], None
    try:
        for spec in options.public:
            namespace, address = internet.public()
            name = "public%d" % (len(peers) + 1)
            peers.append(Peer(name, spec, None, namespace, address, FIRST_PORT + len(peers), "%s/%s" % (folder, name), options.up))
        for given in options.home:
            nat, spec = given.split("=", 1)
            delays.append(round(chance.uniform(*map(float, options.delay.split("-"))), 1))
            namespace, address = internet.home(nat, delays[-1])
            name = "home%d" % (len(peers) + 1 - len(options.public))
            peers.append(Peer(name, spec, nat, namespace, address, FIRST_PORT + len(peers), "%s/%s" % (folder, name), options.up))
        homes = [peer for peer in peers if peer.nat]
        seed = peers[0] if options.public_seed else homes[0]
        tracker = subprocess.Popen(["ip", "netns", "exec", internet.tracker, BIN + "/duel", "tracker", "-everybody", "-addr",
                                    ":%d" % TRACKER_PORT, "-interval", "1800"], stderr=subprocess.DEVNULL)
        starts = {peer.name: round(HEAD_START + chance.uniform(0, options.spread), 1) if peer.nat else 0.0 for peer in peers}
        # The clients take a moment to start, so they start before the clock does and get the torrent at their time.
        for peer in peers:
            peer.client.start()
        waiting = sorted(peers, key=lambda peer: starts[peer.name])
        by_address = {peer.address: peer for peer in peers}
        pairs = {tuple(sorted((a.name, b.name))): None for a, b in itertools.combinations(homes, 2)}
        lost, samples = {}, []
        began = time.time()
        together = None
        while True:
            now = time.time() - began
            while waiting and starts[waiting[0].name] <= now:
                peer = waiting.pop(0)
                peer.client.add(torrent, os.path.dirname(torrent) if peer is seed else None)
            for peer in peers:
                if peer in waiting:
                    continue
                connected = peer.connections()
                for address in set(connected):
                    other = by_address.get(address)
                    if not other or not other.nat or not peer.nat:
                        continue
                    key = tuple(sorted((peer.name, other.name)))
                    if pairs[key] is None:
                        pairs[key] = round(now, 1)
                    count = connected.count(address)
                    if count > 1:
                        first, _, most = lost.get(key, (round(now, 1), 0, 0))
                        lost[key] = (first, round(now, 1), max(most, count))
                complete, had = peer.client.progress()[1:]
                peer.received = had
                if complete and peer is not seed and not peer.finished:
                    peer.finished = round(now, 1)
            samples.append([round(now), sum(peer.received for peer in homes if peer is not seed) >> 20])
            if options.until_pair and together is None and all(pairs.values()):
                together = now
            if now > options.seconds or (together is not None and now > together + 45):
                break
            if options.until_done and not waiting and all(peer.finished for peer in peers if peer is not seed):
                break
            time.sleep(1)
        seconds = time.time() - began
        result = {
            "name": options.name, "random": options.random, "public": options.public, "home": options.home,
            "public_seed": options.public_seed, "up": options.up, "spread": options.spread, "seconds": round(seconds), "delays": delays,
            "pairs": {" ".join(key): at for key, at in pairs.items()},
            "connected_pairs": sum(at is not None for at in pairs.values()), "all_pairs": len(pairs),
            "double": {" ".join(key): value for key, value in lost.items()}, "starts": starts, "seed": seed.name,
            "received_mib": {peer.name: peer.received >> 20 for peer in peers if peer is not seed},
            "finished": {peer.name: peer.finished for peer in peers if peer.finished},
            "counters": {peer.name: peer.counters() for peer in peers if peer.client.name == "rtorrent"},
            "curve": samples[::max(1, len(samples) // 60)]}
    finally:
        for peer in peers:
            peer.client.stop()
        if tracker:
            tracker.kill()
            tracker.wait()
        internet.close()
    # rtorrent writes the last of its log when it ends
    result["log"] = {peer.name: peer.punch_log()[:options.log_lines] for peer in peers if peer.punch_log()}
    print(json.dumps(result), flush=True)
    if not options.keep:
        shutil.rmtree(folder, ignore_errors=True)
    return 0


# ---- many runs ----

def matrix(options):
    """every cell in rounds, several runs side by side; goes on after a stop. A line of CELLS is NAME: OPTIONS OF run"""
    cells = [line.split(":", 1) for line in open(options.cells).read().splitlines() if line.strip() and not line.startswith("#")]
    done = set()
    if os.path.exists(options.results):
        done = {(row["name"], row["random"]) for row in map(json.loads, open(options.results))}
    jobs = [(name.strip(), arguments, number) for number in range(1, options.rounds + 1) for name, arguments in cells
            if (name.strip(), number) not in done and options.only in name]

    def one(job):
        name, arguments, number = job
        command = [sys.executable, "-I", os.path.abspath(__file__), "run", "--name", name, "--random", str(number), *shlex.split(arguments)]
        process = subprocess.run(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        lines = [line for line in process.stdout.splitlines() if line.startswith("{")]
        if not lines:
            print("%s, round %d: %s" % (name, number, process.stdout[-600:]), flush=True)
            return
        with open(options.results, "a") as out:
            out.write(lines[-1] + "\n")
        row = json.loads(lines[-1])
        print("%s, round %d: %d of %d pairs, %s" % (name, number, row["connected_pairs"], row["all_pairs"], row["received_mib"]), flush=True)

    with concurrent.futures.ThreadPoolExecutor(options.side_by_side) as pool:
        list(pool.map(one, jobs))
    return 0


def table(options):
    """what each cell came to, as Markdown"""
    cells = {}
    for row in map(json.loads, open(options.results)):
        cells.setdefault(row["name"], []).append(row)
    print("| Cell | Runs | Pairs of home peers connected | Seconds from both present to connected, median (range) | MiB a downloading home peer got, median run | Asked / dialled / connected |")
    print("|---|---|---|---|---|---|")
    for name, rows in cells.items():
        connected, total = sum(row["connected_pairs"] for row in rows), sum(row["all_pairs"] for row in rows)
        waits = [at - max(row["starts"][peer] for peer in key.split()) for row in rows for key, at in row["pairs"].items() if at is not None]
        received = [statistics.mean(mib for peer, mib in row["received_mib"].items() if peer.startswith("home")) for row in rows
                    if any(peer.startswith("home") for peer in row["received_mib"])]
        counters = [sum(peer.get("hole_punch_" + key, 0) for row in rows for peer in row["counters"].values())
                    for key in ("asked", "dialled", "connected")]
        print("| %s | %d | %d of %d (%d %%) | %s | %s | %s |" % (
            name, len(rows), connected, total, round(100 * connected / max(total, 1)),
            "%.0f (%.0f to %.0f)" % (statistics.median(waits), min(waits), max(waits)) if waits else "",
            "%.0f" % statistics.median(received) if received else "", " / ".join(map(str, counters))))
    return 0


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    one = commands.add_parser("run")
    one.add_argument("--name", default="")
    one.add_argument("--public", action="append", default=[], metavar="CLIENT")
    one.add_argument("--home", action="append", default=[], metavar="NAT=CLIENT")
    one.add_argument("--public-seed", action="store_true", help="the first public peer has the data")
    one.add_argument("--seconds", type=float, default=420)
    one.add_argument("--spread", type=float, default=60)
    one.add_argument("--delay", default="5-60", help="ms one way between a home peer and its router, from-to")
    one.add_argument("--up", type=int, default=1024, help="KiB/s every peer uploads at most, 0 = no limit")
    one.add_argument("--mib", type=int, default=1024)
    one.add_argument("--until-pair", action="store_true", help="stop 45 s after every pair of home peers was connected")
    one.add_argument("--until-done", action="store_true", help="stop when everybody has the data")
    one.add_argument("--random", type=int, default=1)
    one.add_argument("--log-lines", type=int, default=12)
    one.add_argument("--keep", action="store_true")
    many = commands.add_parser("matrix")
    many.add_argument("cells")
    many.add_argument("results")
    many.add_argument("--rounds", type=int, default=5)
    many.add_argument("--side-by-side", type=int, default=8)
    many.add_argument("--only", default="")
    commands.add_parser("table").add_argument("results")
    options = parser.parse_args()
    sys.exit({"run": nat_run, "matrix": matrix, "table": table}[options.command](options))


if __name__ == "__main__":
    main()
