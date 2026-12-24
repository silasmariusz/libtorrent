#!/usr/bin/env python3
"""What a seeding NAS does to its own local network, on real cables (README.md "The local network").

  lan.py run RESULTS --hosts hosts.json [--rows "copy tcp safe …"] [--rounds 3] [--mark TEXT]
  lan.py table RESULTS

Three machines on one switch: the NAS seeds one torrent, the peer takes it as fast as it comes and throws it away, and the
device is anybody else at home. hosts.json says how this script is started on each of them. A run takes 60 seconds:

  0-5 s    nothing but the pings and the calls
  5 s      the peer dials the NAS, or the file copy starts
  10-30 s  measured
  30-45 s  the device also copies a file from the NAS over TCP; measured from 33 s on
  45-60 s  the device also copies a file to the peer over TCP; measured from 48 s on

All the while the device pings the NAS and the peer over UDP and holds a call with each, the NAS and the peer ping the
router, and the device opens TCP connections to it. Every run adds one JSON line to RESULTS; runs that are there are
skipped. The limits the results are held against are in docs/research/utp-home-line.md.
"""
import argparse
import collections
import concurrent.futures
import ipaddress
import json
import multiprocessing
import os
import socket
import statistics
import struct
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import clients  # noqa: E402
import home  # noqa: E402
import runner  # noqa: E402

# transport of the NAS, share of peers with TCP only, share with uTP only, upload limit in KiB/s
ROWS = {
    "nothing": None,
    "copy": None,                                # a plain file copy over TCP from the NAS to the peer
    "tcp": ("tcp", 1, 0, 0),
    "full": ("both", 0, 1, 0),
    "safe": ("safe", 0, 1, 0),                   # the peer has no TCP: a local peer gets a delay limit of its own
    "safe-any": ("safe", 0, 0, 0),               # an ordinary local peer
    "tcp-gigabit": ("tcp", 1, 0, 110 << 10),     # as much as a gigabit port carries
    "full-gigabit": ("both", 0, 1, 110 << 10),
    "safe-gigabit": ("safe", 0, 1, 110 << 10),
    "safe-uplink": ("safe", 0, 1, 2441),         # as much as a 20 Mbit/s internet line takes
}
STARTS, LOAD, FROM_NAS, TO_PEER, END = 5, 10, 30, 45, 60
PHASES = {"idle": (0.5, STARTS), "start": (STARTS, LOAD), "load": (LOAD, FROM_NAS), "from_nas": (FROM_NAS + 3, TO_PEER), "to_peer": (TO_PEER + 3, END)}
home.END = END
LISTEN, PEER_PORT, NAS_CALL, PEER_CALL, FROM_NAS_PORT, TO_PEER_PORT, COPY_PORT = 22000, 23881, 23102, 23106, 23103, 23104, 23105
ROUTER_EVERY = 0.1
OTHER_RATE = 50_000_000  # bytes a second of the device's own copies
TORRENT_MIB = 1400
PEER_WINDOW_KIB = 12 << 10  # what rtorrent offers


# ---- the other traffic; every one is a process of its own ----

def checksum(data):
    total = sum(struct.unpack("!%dH" % (len(data) // 2), data))
    total = (total >> 16) + (total & 0xffff)
    return ~(total + (total >> 16)) & 0xffff


def ping_router(router, start):
    """ICMP echo, as the command ping does it"""
    sock, came, identity = socket.socket(socket.AF_INET, socket.SOCK_RAW, socket.IPPROTO_ICMP), {}, os.getpid() & 0xffff
    sock.setsockopt(socket.SOL_SOCKET, home.SO_TIMESTAMPNS, 1)
    sock.settimeout(0)

    def take(data, sender, at):
        answer = data[(data[0] & 15) * 4:]
        if sender[0] == router and answer[0] == 0 and struct.unpack("!H", answer[4:6])[0] == identity:
            came[struct.unpack("!I", answer[8:12])[0]] = at - start

    def send(number):
        body = struct.pack("!I", number) + bytes(52)
        header = struct.pack("!BBHHH", 8, 0, 0, identity, number & 0xffff)
        sock.sendto(header[:2] + struct.pack("!H", checksum(header + body)) + header[4:] + body, (router, 0))

    with concurrent.futures.ThreadPoolExecutor(1) as listener:
        listener.submit(home.receive, sock, take, start + END + 1)
        sent = home.send_steadily(send, start, ROUTER_EVERY)
    return {"sent": sent, "came": came}


def connect_to_router(router, port, start):
    """the time a TCP connection takes, for a device that may not send ICMP"""
    came = {}

    def connect(number):
        sock = socket.socket()
        sock.settimeout(1)
        try:
            sock.connect((router, port))
            came[number] = time.time() - start
        except OSError:
            pass
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
        sock.close()

    return {"sent": home.send_steadily(connect, start, 2 * ROUTER_EVERY), "came": came}


def send_file(own, port, start, end, rate=None):
    """waits for one connection and fills it"""
    server = socket.create_server((own, port))
    server.settimeout(end + home.LAST_ANSWER)
    home.fill(home.cubic(server.accept()[0]), start + end, rate)


def fetch_file(own, other, port, start, begin):
    time.sleep(max(0, start + begin - time.time()))
    return home.count_arrivals(socket.create_connection((other, port), source_address=(own, 0)), start)


def give_file(own, other, port, start, begin, end, rate=None):
    time.sleep(max(0, start + begin - time.time()))
    home.fill(home.cubic(socket.create_connection((other, port), source_address=(own, 0))), start + end, rate)


def take_file(own, port, start):
    server = socket.create_server((own, port))
    server.settimeout(END + home.LAST_ANSWER)
    return home.count_arrivals(server.accept()[0], start)


# ---- the three machines ----

def network_counters(interface):
    """packets and bytes the port sent, packets it dropped, and datagrams this machine lost at a full socket"""
    port = next(line for line in open("/proc/net/dev") if line.strip().startswith(interface + ":")).split(":", 1)[1].split()
    names, values = [line.split()[1:] for line in open("/proc/net/snmp") if line.startswith("Udp:")]
    return {"packets": int(port[9]), "bytes": int(port[8]), "dropped": int(port[11]) + int(port[3]),
            "udp_lost": int(dict(zip(names, values))["RcvbufErrors"])}


def swarm_torrent(folder, with_data):
    runner.SEED_ADDRESS = "127.0.0.1"  # nobody asks the tracker
    if not os.path.exists(folder + "/list"):
        runner.make_swarm_torrents(folder, 1, TORRENT_MIB, with_data)
    return folder + "/swarm-1-0.torrent"


class Nas:
    def __init__(self, plan):
        self.plan, self.client, self.usage = plan, None, 0
        if not (row := ROWS[plan["row"]]):
            return
        transport, _, _, limit = row
        folder = plan["work"] + "/swarm"
        torrent = swarm_torrent(folder, True)
        self.client = clients.Rtorrent(None, plan["work"] + "/nas", LISTEN, transport, plan["binary"],
                                       "throttle.global_up.max_rate.set_kb = %d" % limit if limit else "", True)
        self.client.start()
        self.client.add(torrent, folder)
        if not runner.wait_for(lambda: self.client.progress()[1] == 1, 120, 0.2):
            raise SystemExit("the client has %s" % (self.client.progress(),))

    def jobs(self, start):
        own = self.plan["address"]
        found = {"echo": (home.run_echo, own, start), "call": (home.run_call, own, self.plan["device"], start, NAS_CALL),
                 "send_file": (send_file, own, FROM_NAS_PORT, start, TO_PEER, OTHER_RATE)}
        if self.plan["router"]:
            found["router"] = (ping_router, self.plan["router"], start)
        if self.plan["row"] == "copy":
            found["copy"] = (give_file, own, self.plan["peer"], COPY_PORT, start, STARTS, END)
        return found

    def at(self, moment):
        if self.client and moment in (LOAD, FROM_NAS):
            self.usage = sum(self.client.usage()[:2]) - self.usage

    def end(self):
        if not self.client:
            return {}
        found = {"cpu": self.usage, "version": self.client.version(), "details": self.client.details()}
        self.client.stop()
        return found


class Peer:
    def __init__(self, plan):
        self.plan, self.process, self.stats, self.started = plan, None, plan["work"] + "/swarm.jsonl", 0
        swarm_torrent(plan["work"] + "/swarm", False)

    def jobs(self, start):
        own = self.plan["address"]
        self.start = start
        found = {"echo": (home.run_echo, own, start), "call": (home.run_call, own, self.plan["device"], start, PEER_CALL),
                 "take_file": (take_file, own, TO_PEER_PORT, start)}
        if self.plan["router"]:
            found["router"] = (ping_router, self.plan["router"], start)
        if self.plan["row"] == "copy":
            found["copy"] = (take_file, own, COPY_PORT, start)
        return found

    def at(self, moment):
        row = ROWS[self.plan["row"]]
        if not row or moment != STARTS:
            return
        # The generator counts a peer's address up from its network, one with uTP only from 0x8100 and others from 0x100.
        network = ipaddress.ip_address(self.plan["address"]) - (0x8100 if row[2] else 0x100)
        if os.path.exists(self.stats):
            os.remove(self.stats)
        self.started = time.time() - self.start
        self.process = subprocess.Popen([
            self.plan["binary"], "--mode", "leech", "--torrents", self.plan["work"] + "/swarm/list", "--stats", self.stats, "--peers", "1",
            "--per-torrent", "1", "--threads", "1", "--target", "%s:%d" % (self.plan["nas"], LISTEN), "--network", str(network),
            "--port", str(PEER_PORT), "--tracker", "127.0.0.1:%d" % runner.TRACKER_PORT, "--tcp-only", str(row[1]),
            "--utp-only", str(row[2]), "--times", "1000", "--retry", "2", "--pipeline", "1024", "--window-kib", str(PEER_WINDOW_KIB)], stdout=subprocess.DEVNULL)

    def end(self):
        if not self.process:
            return {}
        if self.process.poll() is not None:
            raise SystemExit("the generator ended with code %d" % self.process.returncode)
        self.process.kill()
        self.process.wait()
        lines = [json.loads(line) for line in open(self.stats) if line.endswith("}\n")]
        return {"received": [(line["at"] + self.started, line["received_tcp"], line["received_utp"]) for line in lines]}


class Device:
    def __init__(self, plan):
        self.plan = plan

    def jobs(self, start):
        own, nas, peer = self.plan["address"], self.plan["nas"], self.plan["peer"]
        found = {"ping_nas": (home.run_ping, own, nas, start), "ping_peer": (home.run_ping, own, peer, start),
                 "call_nas": (home.run_call, own, nas, start, NAS_CALL), "call_peer": (home.run_call, own, peer, start, PEER_CALL),
                 "from_nas": (fetch_file, own, nas, FROM_NAS_PORT, start, FROM_NAS),
                 "to_peer": (give_file, own, peer, TO_PEER_PORT, start, TO_PEER, END, OTHER_RATE)}
        if self.plan["router"]:
            found["router"] = (connect_to_router, self.plan["router"], self.plan["router_port"], start)
        return found

    def at(self, moment):
        pass

    def end(self):
        return {}


def role(name):
    """one machine's part of a run; asked over stdin and answering over stdout, one JSON line each"""
    plan = json.loads(sys.stdin.readline())
    os.makedirs(plan["work"], exist_ok=True)
    machine = {"nas": Nas, "peer": Peer, "device": Device}[name](plan)
    found = {}
    try:
        print(json.dumps("ready"), flush=True)
        while (line := json.loads(sys.stdin.readline() or "null")) == "clock":
            print(json.dumps(time.time()), flush=True)
        if line is None:
            raise SystemExit("nobody asked for a run")
        start, counters = line, []
        jobs = machine.jobs(start)
        with concurrent.futures.ProcessPoolExecutor(len(jobs), multiprocessing.get_context("fork")) as pool:
            running = {job: pool.submit(*call) for job, call in jobs.items()}
            for moment in (STARTS, LOAD, FROM_NAS, TO_PEER, END):
                time.sleep(max(0, start + moment - time.time()))
                machine.at(moment)
                counters.append(network_counters(plan["port"]))
            found = {job: future.result() for job, future in running.items()}
        found["counters"] = counters
    finally:
        found.update(machine.end())
    print(json.dumps(found), flush=True)


# ---- a run ----

class Remote:
    def __init__(self, name, hosts, row):
        host = hosts[name]
        self.name = name
        self.process = subprocess.Popen(host["command"] + ["role", name], stdin=subprocess.PIPE, stdout=subprocess.PIPE, text=True)
        self.say({"row": row, "address": host["address"], "nas": hosts["nas"]["address"], "peer": hosts["peer"]["address"],
                  "device": hosts["device"]["address"], "router": hosts.get("router"), "router_port": hosts.get("router_port", 443),
                  "port": host["port"], "binary": host.get("binary"), "work": host["work"]})

    def say(self, value):
        self.process.stdin.write(json.dumps(value) + "\n")
        self.process.stdin.flush()

    def hear(self):
        if not (line := self.process.stdout.readline()):
            raise SystemExit("%s ended with code %d" % (self.name, self.process.wait()))
        return json.loads(line)

    def clock_ahead(self):
        """seconds this machine's clock is ahead of ours, from the fastest of ten questions"""
        answers = []
        for _ in range(10):
            asked = time.time()
            self.say("clock")
            there = self.hear()
            answers.append((time.time() - asked, there - (asked + time.time()) / 2))
        return min(answers)[1]


def seed_rate(received, phase):
    """MiB/s over TCP and over uTP that reached the peer"""
    inside = [line for line in received if phase[0] <= line[0] <= phase[1]]
    if len(inside) < 2:
        return 0.0, 0.0
    span = inside[-1][0] - inside[0][0]
    return tuple(round((inside[-1][column] - inside[0][column]) / span / (1 << 20), 1) for column in (1, 2))


def summary_of(nas, peer, device):
    phases, moments = {}, (STARTS, LOAD, FROM_NAS, TO_PEER, END)
    for name, phase in PHASES.items():
        found = {"ping_nas": home.delays(device["ping_nas"]["sent"], device["ping_nas"]["came"], phase),
                 "ping_peer": home.delays(device["ping_peer"]["sent"], device["ping_peer"]["came"], phase)}
        for other, records in (("nas", nas), ("peer", peer)):
            # The machines' clocks differ, so of a call only its loss and its jitter say something.
            for direction, sent, came in (("to", device["call_" + other], records["call"]), ("from", records["call"], device["call_" + other])):
                call = home.delays(sent["sent"], came["came"], phase)
                found["call_%s_%s" % (direction, other)] = {key: call[key] for key in ("lost_percent", "jitter_p95")}
        for machine, records in (("nas", nas), ("peer", peer), ("device", device)):
            if "router" in records:
                found["router_from_" + machine] = home.delays(records["router"]["sent"], records["router"]["came"], phase)
        if "received" in peer:
            found["seed_tcp"], found["seed_utp"] = seed_rate(peer["received"], phase)
        elif "copy" in peer:
            found["seed_tcp"], found["seed_utp"] = home.rate_of(peer["copy"], phase), 0.0
        if phase[1] in moments[1:]:
            number = moments.index(phase[1])
            for machine, records in (("nas", nas), ("peer", peer)):
                last, first = records["counters"][number], records["counters"][number - 1]
                gained = {key: last[key] - first[key] for key in last}
                found["port_of_" + machine] = {"packets_s": round(gained["packets"] / (moments[number] - moments[number - 1])),
                                               "mean_bytes": round(gained["bytes"] / max(1, gained["packets"])),
                                               "dropped": gained["dropped"], "udp_lost": gained["udp_lost"]}
        phases[name] = found
    phases["from_nas"]["other_mib_s"] = home.rate_of(device["from_nas"], PHASES["from_nas"])
    phases["to_peer"]["other_mib_s"] = home.rate_of(peer["take_file"], PHASES["to_peer"])
    moved = sum(phases["load"].get(key, 0) for key in ("seed_tcp", "seed_utp")) * (FROM_NAS - LOAD) / 1024
    return {"phases": phases, "cpu_s_gib": round(nas["cpu"] / moved, 2) if "cpu" in nas and moved > 0.01 else None,
            "version": nas.get("version"), "details": nas.get("details", [])}


def lan_run(row, hosts):
    machines = {name: Remote(name, hosts, row) for name in ("nas", "peer", "device")}
    try:
        for machine in machines.values():
            machine.hear()
        ahead = {name: machine.clock_ahead() for name, machine in machines.items()}
        start = time.time() + 2
        for name, machine in machines.items():
            machine.say(start + ahead[name])
        return summary_of(*(machines[name].hear() for name in ("nas", "peer", "device")))
    finally:
        for machine in machines.values():
            machine.process.stdin.close()
            machine.process.wait(30)


def run(options):
    hosts, done = json.load(open(options.hosts)), set()
    if os.path.exists(options.results):
        done = {(run["row"], run["round"], run["mark"]) for run in map(json.loads, open(options.results))}
    for number in range(options.rounds):
        for row in options.rows.split():
            if (row, number, options.mark) in done:
                continue
            found = lan_run(row, hosts)
            with open(options.results, "a") as out:
                out.write(json.dumps({"row": row, "round": number, "mark": options.mark, "result": found}) + "\n")
            load, idle = found["phases"]["load"], found["phases"]["idle"]
            print("%s %d: %s MiB/s, ping of the NAS %s -> %s ms, p95 %s, of the peer %s -> %s ms, p95 %s" % (
                row, number, load.get("seed_tcp", 0) + load.get("seed_utp", 0), idle["ping_nas"]["median"], load["ping_nas"]["median"],
                load["ping_nas"]["p95"], idle["ping_peer"]["median"], load["ping_peer"]["median"], load["ping_peer"]["p95"]), flush=True)


# ---- the table ----

def table(options):
    runs = collections.defaultdict(list)
    for run in map(json.loads, open(options.results)):
        runs[run["mark"], run["row"]].append(run["result"]["phases"])
    print("| Row | Seeding, MiB/s | Added ping of the NAS, median / p95 ms | Of the peer | Of the router, from the device | "
          "Call lost, % | Jitter, p95 ms | Copy from the NAS, MiB/s | Copy to the peer | Packets/s, bytes |\n" + "|---|" * 1 + "---:|" * 9)
    for (mark, row), found in runs.items():
        def middle(value):
            values = [value(phases) for phases in found]
            return None if None in values else statistics.median(values)

        def added(ping):
            if ping not in found[0]["load"]:
                return "–"
            return "%.2f / %.2f" % tuple(middle(lambda phases: phases["load"][ping][key] - phases["idle"][ping]["median"]) for key in ("median", "p95"))

        calls = ["call_%s_%s" % pair for pair in (("to", "nas"), ("from", "nas"), ("to", "peer"), ("from", "peer"))]
        print("| %s | %s | %s | %s | %s | %.2f | %.2f | %.1f | %.1f | %d, %d |" % (
            " ".join(filter(None, (row, mark))), "%.1f" % middle(lambda phases: phases["load"].get("seed_tcp", 0) + phases["load"].get("seed_utp", 0)),
            added("ping_nas"), added("ping_peer"), added("router_from_device"),
            max(middle(lambda phases: phases["load"][call]["lost_percent"]) for call in calls),
            max(middle(lambda phases: phases["load"][call]["jitter_p95"]) for call in calls),
            middle(lambda phases: phases["from_nas"]["other_mib_s"]), middle(lambda phases: phases["to_peer"]["other_mib_s"]),
            middle(lambda phases: phases["load"]["port_of_nas"]["packets_s"]), middle(lambda phases: phases["load"]["port_of_nas"]["mean_bytes"])))


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    one = commands.add_parser("run")
    one.add_argument("results")
    one.add_argument("--hosts", required=True)
    one.add_argument("--rows", default=" ".join(ROWS))
    one.add_argument("--rounds", type=int, default=3)
    one.add_argument("--mark", default="")
    commands.add_parser("table").add_argument("results")
    commands.add_parser("role").add_argument("name")
    options = parser.parse_args()
    if options.command == "role":
        role(options.name)
    else:
        {"run": run, "table": table}[options.command](options)


if __name__ == "__main__":
    main()
