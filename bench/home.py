#!/usr/bin/env python3
"""What a seeding NAS does to the other devices of a home; inside the rig container (rig.sh <host> run home …).

  home.py run RESULTS --cells "slow:tcp:10 slow:utp:10 …" [--rounds 3] [--binary rtorrent] [--mark TEXT]
  home.py table RESULTS

A cell is LINE:ROW:PEERS[:SECONDS], SECONDS being the time between one peer's arrival and the next one's (0: all at once).
LINES and ROWS below say what the names stand for. A run takes 82 seconds, the same for every cell:

  0-5 s    nothing but the home's other devices: a ping every 20 ms and a video call of 2 Mbit/s each way
  5 s      the peers dial the NAS, which has everything they want
  15-45 s  the NAS uploads; measured
  45-65 s  another device uploads a file over TCP; measured from 50 s on
  67-82 s  another device downloads over TCP, as a television does; measured from 70 s on

Ping, call, upload and download belong to a second address behind the same router as the NAS, so their packets wait in the
same queue. Every run adds one JSON line to RESULTS; runs that are there are skipped. The limits the results are held
against are in docs/research/utp-home-line.md.
"""
import argparse
import collections
import json
import os
import shutil
import socket
import statistics
import struct
import subprocess
import sys
import threading
import time
import types

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
import runner  # noqa: E402

# Mbit/s to the home and from it, round trip in ms, full-size packets the router holds, private addresses, MiB to seed
LINES = {
    "slow": (100, 20, 50, 1000, False, 1400),   # the router holds 600 ms of the upload: Linux's own queue, no fq_codel
    "short": (100, 20, 50, 167, False, 1400),   # the same line, 100 ms
    "fiber": (100, 100, 20, 1000, False, 1400),  # 120 ms
    "lan": (1000, 1000, 0.5, 256, True, 4500),  # a gigabit switch: 3 ms
}
# client:transport, share of peers with TCP only, share with uTP only, limit the NAS's upload to 80 % of the line
ROWS = {
    "nothing": ("rtorrent:tcp", 0, 0, False),
    "tcp": ("rtorrent:tcp", 1, 0, False),
    "tcp-limited": ("rtorrent:tcp", 1, 0, True),
    "utp": ("rtorrent:both", 0, 1, False),
    "utp-limited": ("rtorrent:both", 0, 1, True),
    "safe": ("rtorrent:safe", 0, 1, False),
    "safe-limited": ("rtorrent:safe", 0, 1, True),
    "safe-any": ("rtorrent:safe", 0, 0, False),
    "mixed-limited": ("rtorrent:both", 0.5, 0.5, True),
    "qbittorrent-utp": ("qbittorrent:utp", 0, 1, False),
}
PEERS_COME, UPLOAD, OTHER_UPLOAD, OTHER_UPLOAD_ENDS, OTHER_DOWNLOAD, END = 5, 15, 45, 65, 67, 82
# what is measured when; the first seconds of a TCP connection are not
PHASES = {"idle": (0.5, PEERS_COME), "start": (PEERS_COME, UPLOAD), "upload": (UPLOAD, OTHER_UPLOAD),
          "other_upload": (OTHER_UPLOAD + 5, OTHER_UPLOAD_ENDS), "other_download": (OTHER_DOWNLOAD + 3, END)}
ECHO_PORT, CALL_PORT, UPLOAD_PORT, DOWNLOAD_PORT = 23101, 23102, 23103, 23104
PING_EVERY, CALL_EVERY, CALL_BYTES = 0.02, 0.0048, 1172  # 1,200 bytes with the headers, 2 Mbit/s
LAST_ANSWER = 3  # seconds a packet may take before it counts as lost
SO_TIMESTAMPNS, SO_MAX_PACING_RATE = 35, 47


# ---- the other devices, each a process of its own in one of the two namespaces ----

def device_address():
    """another device behind the same router as the NAS"""
    return runner.LEECH_ADDRESS.rsplit(".", 1)[0] + ".3"


def datagram_socket(address, port):
    """a UDP socket whose packets carry the time the kernel received them"""
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.setsockopt(socket.SOL_SOCKET, SO_TIMESTAMPNS, 1)
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 1 << 22)
    sock.bind((address, port))
    return sock


def receive(sock, handle, until):
    """handle(data, sender, time received) for every datagram"""
    while (left := until - time.time()) > 0:
        sock.settimeout(left)
        try:
            data, control, _, sender = sock.recvmsg(2048, 64)
        except socket.timeout:
            return
        seconds, nanoseconds = struct.unpack("qq", control[0][2])
        handle(data, sender, seconds + nanoseconds / 1e9)


def send_steadily(send, start, every):
    """send(number) at start and every so often until END; returns when each was sent, in seconds after start"""
    sent = []
    while (due := start + len(sent) * every) < start + END:
        time.sleep(max(0, due - time.time()))
        sent.append(time.time() - start)
        try:
            send(len(sent) - 1)
        except PermissionError:
            pass  # this machine's own firewall dropped it: it counts as lost
    return sent


def run_echo(own, start):
    sock = datagram_socket(own, ECHO_PORT)
    receive(sock, lambda data, sender, _: sock.sendto(data, sender), start + END + LAST_ANSWER)


def run_ping(own, other, start):
    sock, came = datagram_socket(own, 0), {}
    listener = threading.Thread(target=receive, args=(
        sock, lambda data, _, at: came.update({struct.unpack("!I", data[:4])[0]: at - start}), start + END + LAST_ANSWER))
    listener.start()
    sent = send_steadily(lambda number: sock.sendto(struct.pack("!I", number) + bytes(60), (other, ECHO_PORT)), start, PING_EVERY)
    listener.join()
    return {"sent": sent, "came": came}


def run_call(own, other, start, port=CALL_PORT):
    sock, came = datagram_socket(own, port), {}
    listener = threading.Thread(target=receive, args=(
        sock, lambda data, _, at: came.update({struct.unpack("!I", data[:4])[0]: at - start}), start + END + LAST_ANSWER))
    listener.start()
    sent = send_steadily(lambda number: sock.sendto(struct.pack("!I", number) + bytes(CALL_BYTES - 4), (other, port)), start, CALL_EVERY)
    listener.join()
    return {"sent": sent, "came": came}


def count_arrivals(connection, start):
    """bytes received so far, about every 50 ms, until the other end closes or END"""
    record, total, connection_end = [], 0, start + END
    connection.settimeout(1)
    while time.time() < connection_end:
        try:
            data = connection.recv(1 << 20)
        except socket.timeout:
            continue
        except ConnectionResetError:
            break
        if not data:
            break
        total += len(data)
        at = time.time() - start
        if not record or at - record[-1][0] >= 0.05:
            record.append((at, total))
    return record


def fill(connection, until, rate=None):
    """sends until then, at most rate bytes a second, and drops what is left"""
    if rate:
        connection.setsockopt(socket.SOL_SOCKET, SO_MAX_PACING_RATE, rate)
    connection.settimeout(0.5)
    data = bytes(1 << 16)
    while time.time() < until:
        try:
            connection.send(data)
        except socket.timeout:
            pass
        except OSError:
            return
    connection.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
    connection.close()


def cubic(sock):
    sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_CONGESTION, b"cubic")
    return sock


def run_upload(own, other, start, rate=None):
    time.sleep(max(0, start + OTHER_UPLOAD - time.time()))
    sock = cubic(socket.socket())
    sock.bind((own, 0))
    sock.connect((other, UPLOAD_PORT))
    fill(sock, start + OTHER_UPLOAD_ENDS, rate)


def run_upload_far(own, start):
    return count_arrivals(socket.create_server((own, UPLOAD_PORT)).accept()[0], start)


def run_download(own, other, start):
    time.sleep(max(0, start + OTHER_DOWNLOAD - time.time()))
    return count_arrivals(socket.create_connection((other, DOWNLOAD_PORT), source_address=(own, 0)), start)


def run_download_far(own, start, rate=None):
    fill(cubic(socket.create_server((own, DOWNLOAD_PORT)).accept()[0]), start + END, rate)


DEVICES = {
    "echo": (runner.SEED, lambda start: run_echo(runner.SEED_ADDRESS, start)),
    "call-far": (runner.SEED, lambda start: run_call(runner.SEED_ADDRESS, device_address(), start)),
    "upload-far": (runner.SEED, lambda start: run_upload_far(runner.SEED_ADDRESS, start)),
    "download-far": (runner.SEED, lambda start: run_download_far(runner.SEED_ADDRESS, start)),
    "ping": (runner.LEECH, lambda start: run_ping(device_address(), runner.SEED_ADDRESS, start)),
    "call": (runner.LEECH, lambda start: run_call(device_address(), runner.SEED_ADDRESS, start)),
    "upload": (runner.LEECH, lambda start: run_upload(device_address(), runner.SEED_ADDRESS, start)),
    "download": (runner.LEECH, lambda start: run_download(device_address(), runner.SEED_ADDRESS, start)),
}


def start_devices(start, is_lan):
    """nice: a late timestamp of the bench would look like a delay of the line"""
    return {name: subprocess.Popen(["ip", "netns", "exec", namespace, "nice", "-n", "-10", sys.executable, "-I", os.path.abspath(__file__),
                                    "device", name, repr(start)] + (["--lan"] if is_lan else []), stdout=subprocess.PIPE, text=True)
            for name, (namespace, _) in DEVICES.items()}


# ---- what the records say ----

def percentile(values, share):
    return sorted(values)[min(len(values) - 1, int(len(values) * share))] if values else None


def in_ms(seconds):
    return None if seconds is None else round(seconds * 1000, 2)


def delays(sent, came, phase):
    """median, 95th and 99th percentile of the time under way, the share lost and RFC 3550's jitter for one phase"""
    begin, end = phase
    taken, lost, jitter, jitters, last = [], 0, 0.0, [], None
    for number, at in enumerate(sent):
        if not begin <= at < end:
            continue
        if str(number) not in came:
            lost += 1
            continue
        transit = came[str(number)] - at
        taken.append(transit)
        if last is not None:
            jitter += (abs(transit - last) - jitter) / 16
            jitters.append(jitter)
        last = transit
    return {"median": in_ms(statistics.median(taken) if taken else None), "p95": in_ms(percentile(taken, 0.95)),
            "p99": in_ms(percentile(taken, 0.99)), "lost_percent": round(100 * lost / max(1, lost + len(taken)), 3),
            "jitter_p95": in_ms(percentile(jitters, 0.95))}


def rate_of(record, phase):
    """MiB/s of one TCP transfer"""
    inside = [point for point in record or [] if phase[0] <= point[0] <= phase[1]]
    if len(inside) < 2:
        return 0.0
    return round((inside[-1][1] - inside[0][1]) / (inside[-1][0] - inside[0][0]) / (1 << 20), 2)


def line_between(lines, phase):
    """what the emulator counted for each owner between two moments; its lines come once a second"""
    begin = min(lines, key=lambda line: abs(line["at"] - phase[0]))
    end = min(lines, key=lambda line: abs(line["at"] - phase[1]))
    span, found = max(end["at"] - begin["at"], 0.001), {}
    for direction, name in (("ba", "up"), ("ab", "down")):
        first, last = begin[direction], end[direction]
        queued = last["queued"] - first["queued"]
        found[name + "_queue_ms"] = round((last["waited_us"] - first["waited_us"]) / queued / 1000, 2) if queued else 0
        for owner in ("nas", "others"):
            gained = {key: last[owner][key] - first[owner][key] for key in ("pkts", "bytes", "full")}
            small = sum(last[owner]["sizes"][:2]) - sum(first[owner]["sizes"][:2])
            found["%s_%s" % (name, owner)] = {
                "mib_s": round(gained["bytes"] / span / (1 << 20), 3), "packets_s": round(gained["pkts"] / span),
                "mean_bytes": round(gained["bytes"] / gained["pkts"]) if gained["pkts"] else 0,
                "small_percent": round(100 * small / gained["pkts"], 1) if gained["pkts"] else 0, "dropped": gained["full"]}
    return found


def summary_of(records, lines, generator_lines, usage):
    phases = {}
    for name, phase in PHASES.items():
        found = {"ping": delays(records["ping"]["sent"], records["ping"]["came"], phase),
                 "call_up": delays(records["call"]["sent"], records["call-far"]["came"], phase),
                 "call_down": delays(records["call-far"]["sent"], records["call"]["came"], phase), **line_between(lines, phase)}
        if generator_lines:
            last = max((line for line in generator_lines if line["at"] <= phase[1]), key=lambda line: line["at"], default=generator_lines[0])
            found["open"] = {"tcp": last["open_tcp"], "utp": last["open_utp"]}
        phases[name] = found
    phases["other_upload"]["other_mib_s"] = rate_of(records["upload-far"], PHASES["other_upload"])
    phases["other_download"]["other_mib_s"] = rate_of(records["download"], PHASES["other_download"])
    moved = phases["upload"]["up_nas"]["mib_s"] * (OTHER_UPLOAD - UPLOAD) / 1024
    return {"phases": phases, "connections": lines[-1]["ba"]["nas"]["connections"], "cpu_s_gib": round(usage / moved, 2) if moved > 0.01 else None}


# ---- one run ----

def home_run(cell, options):
    line, row, peers = cell[0], cell[1], int(cell[2])
    ramp = float(cell[3]) if len(cell) > 3 else 0.0
    rate, rate_back, rtt, packets, is_lan, mib = LINES[line]
    client_name, tcp_only, utp_only, is_limited = ROWS[row]
    if is_lan:
        runner.use_lan()
    os.makedirs(runner.WORK, exist_ok=True)
    folder, stats = runner.WORK + "/swarm", runner.WORK + "/swarm.jsonl"
    for name in ("payload", "seed", "leech"):
        shutil.rmtree(runner.WORK + "/" + name, ignore_errors=True)
    torrents = runner.make_swarm_torrents(folder, 1, mib, True)
    if os.path.exists(stats):
        os.unlink(stats)
    path = runner.Path(rate, rtt, tcp_control="cubic", rate_back=rate_back, packets=packets)
    runner.open_peers_network()
    runner.run("ip -n %s addr add %s/24 dev tunL" % (runner.LEECH, device_address()))
    limit = "throttle.global_up.max_rate.set_kb = %d" % (rate_back * 1e6 / 8 * 0.8 / 1024) if is_limited else ""
    client = runner.parse_client(client_name + (":" + options.binary if client_name.startswith("rtorrent") else ""), runner.LEECH,
                                 runner.WORK + "/leech", runner.LEECH_PORT, types.SimpleNamespace(equal=True, seed_extra="", leech_extra=limit))
    generator, devices, records = None, {}, {}
    try:
        client.start()
        client.add(torrents[0], folder)
        if not runner.wait_for(lambda: client.progress()[1] == 1, 600, 0.5):
            raise SystemExit("the client has %s" % (client.progress(),))
        time.sleep(1)
        start = time.time() + 1
        realtime_ahead = time.time() - time.monotonic()
        devices = start_devices(start, is_lan)
        time.sleep(max(0, start + PEERS_COME - time.time()))
        generator_start = time.time() - start
        if peers:
            generator = runner.start_generator(types.SimpleNamespace(
                mode="leech", peers=peers, per_torrent=peers, peer_rate=0, tcp_only=tcp_only, utp_only=utp_only, threads=4), folder, stats, ramp)
        time.sleep(max(0, start + UPLOAD - time.time()))
        usage_begin = sum(client.usage()[:2])
        time.sleep(max(0, start + OTHER_UPLOAD - time.time()))
        usage = sum(client.usage()[:2]) - usage_begin
        for name, process in devices.items():
            text = process.communicate(timeout=END + 30)[0]
            if process.returncode:
                raise SystemExit("%s ended with code %d" % (name, process.returncode))
            records[name] = json.loads(text)
        details, version = client.details(), client.version()
    finally:
        for process in devices.values():
            process.kill()
        if generator:
            generator.terminate()
            generator.wait()
        client.stop()
        path.close()
    lines = [json.loads(text) for text in open(path.stats) if text.endswith("\n")]
    for entry in lines:
        entry["at"] += realtime_ahead - start
    generator_lines = [json.loads(text) for text in open(stats) if text.endswith("\n")] if peers else []
    for entry in generator_lines:
        entry["at"] += generator_start
    return {"line": line, "row": row, "peers": peers, "ramp": ramp, "binary": options.binary, "mark": options.mark, "version": version,
            "rate": rate, "rate_back": rate_back, "rtt": rtt, "queue_packets": packets,
            **summary_of(records, lines, generator_lines, usage),
            "ping_curve": one_a_second(records["ping"]), "details": details}


def one_a_second(record):
    """the median ping of every second, to see the start and what the later peers do"""
    seconds = collections.defaultdict(list)
    for number, at in enumerate(record["sent"]):
        if str(number) in record["came"]:
            seconds[int(at)].append(record["came"][str(number)] - at)
    return [in_ms(statistics.median(seconds[at])) if seconds[at] else None for at in range(END)]


def cell_of(result):
    return result["line"], result["row"], result["peers"], result["ramp"], result["binary"], result["mark"]


def run_cells(options):
    done = collections.Counter()
    if os.path.exists(options.results):
        done.update(cell_of(json.loads(line)) for line in open(options.results) if line.startswith("{"))
    for number in range(options.rounds):
        for text in options.cells.split():
            cell = text.split(":")
            key = (cell[0], cell[1], int(cell[2]), float(cell[3]) if len(cell) > 3 else 0.0, options.binary, options.mark)
            if done[key] > number:
                continue
            done[key] += 1
            # a process of its own: the private addresses of one line stay out of the next one
            output = subprocess.run([sys.executable, "-I", os.path.abspath(__file__), "one", text, "--binary", options.binary, "--mark", options.mark],
                                    stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True).stdout
            result = next((found for found in output.splitlines() if found.startswith("{")), None)
            if result is None:
                print(text, "failed:", output[-2000:], flush=True)
                continue
            with open(options.results, "a") as out:
                out.write(result + "\n")
            print(text, short(json.loads(result)), flush=True)


# ---- tables ----

def added(result, phase, key="median"):
    """ms the ping takes longer than on the idle line"""
    now, idle = result["phases"][phase]["ping"][key], result["phases"]["idle"]["ping"]["median"]
    return None if now is None or idle is None else round(now - idle, 1)


def short(result):
    upload = result["phases"]["upload"]
    return "ping +%s ms (p95 +%s), %.2f MiB/s, %d packets/s of %d bytes, %d dropped, other upload %.2f, download %.2f" % (
        added(result, "upload"), added(result, "upload", "p95"), upload["up_nas"]["mib_s"], upload["up_nas"]["packets_s"],
        upload["up_nas"]["mean_bytes"], upload["up_nas"]["dropped"], result["phases"]["other_upload"]["other_mib_s"],
        result["phases"]["other_download"]["other_mib_s"])


COLUMNS = (
    ("Ping added, ms", lambda run: added(run, "upload")),
    ("p95", lambda run: added(run, "upload", "p95")),
    ("p95, first 10 s", lambda run: added(run, "start", "p95")),
    ("Call: jitter, ms", lambda run: run["phases"]["upload"]["call_up"]["jitter_p95"]),
    ("lost, %", lambda run: run["phases"]["upload"]["call_up"]["lost_percent"]),
    ("NAS, MiB/s", lambda run: run["phases"]["upload"]["up_nas"]["mib_s"]),
    ("Packets/s", lambda run: run["phases"]["upload"]["up_nas"]["packets_s"]),
    ("Bytes each", lambda run: run["phases"]["upload"]["up_nas"]["mean_bytes"]),
    ("under 200 B, %", lambda run: run["phases"]["upload"]["up_nas"]["small_percent"]),
    ("Dropped", lambda run: run["phases"]["upload"]["up_nas"]["dropped"]),
    ("Other upload, MiB/s", lambda run: run["phases"]["other_upload"]["other_mib_s"]),
    ("Other download, MiB/s", lambda run: run["phases"]["other_download"]["other_mib_s"]),
    ("Connections", lambda run: run["connections"]),
    ("CPU, s/GiB", lambda run: run["cpu_s_gib"]),
)


def print_table(path):
    """medians over the rounds, with the lowest and the highest run in brackets where they differ"""
    runs = collections.defaultdict(list)
    for line in open(path):
        if line.startswith("{"):
            result = json.loads(line)
            runs[cell_of(result)].append(result)
    print("| Line | Row | Peers | Runs | " + " | ".join(name for name, _ in COLUMNS) + " |")
    print("|---" * (len(COLUMNS) + 4) + "|")
    for (line, row, peers, ramp, binary, mark), group in runs.items():
        cells = []
        for _, value_of in COLUMNS:
            values = [value for value in map(value_of, group) if value is not None]
            if not values:
                cells.append("")
                continue
            low, middle, high = min(values), statistics.median(values), max(values)
            cells.append("%g" % round(middle, 2) + ("" if low == high else " (%g–%g)" % (low, high)))
        name = " ".join(part for part in (row, "every %g s" % ramp if ramp else "", mark) if part)
        print("| %s | %s | %d | %d | %s |" % (line, name, peers, len(group), " | ".join(cells)))


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(dest="command", required=True)
    several = commands.add_parser("run")
    several.add_argument("results")
    several.add_argument("--cells", required=True)
    several.add_argument("--rounds", type=int, default=3)
    one = commands.add_parser("one")
    one.add_argument("cell")
    for command in (several, one):
        command.add_argument("--binary", default="rtorrent")
        command.add_argument("--mark", default="", help="kept with the results, to tell two builds apart")
    commands.add_parser("table").add_argument("results")
    device = commands.add_parser("device")
    device.add_argument("name")
    device.add_argument("start", type=float)
    device.add_argument("--lan", action="store_true")
    options = parser.parse_args()
    if options.command == "run":
        run_cells(options)
    elif options.command == "one":
        print(json.dumps(home_run(options.cell.split(":"), options)), flush=True)
    elif options.command == "table":
        print_table(options.results)
    else:
        if options.lan:
            runner.use_lan()
        print(json.dumps(DEVICES[options.name][1](options.start)), flush=True)


if __name__ == "__main__":
    main()
