#!/usr/bin/env python3
"""What one TCP connection tells about its path, and what a change of its congestion control does (inside the rig container).

  tcp_signals.py --rate MBIT --rtt MS [--loss PERCENT] [--queue MS] [--seconds 30]

One upload over the emulated path of runner.py: --seconds with cubic, then --seconds with bbr on the same connection.
Prints one JSON line with, for both halves (their first five seconds left out): the speed, the share of bytes sent
again, and how long packets waited in a queue, which is the round trip minus the lowest round trip seen. All of them
come from TCP_INFO, so a program can read them for each of its connections at any time.
"""
import argparse
import json
import os
import socket
import struct
import subprocess
import sys
import time

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from runner import LEECH, LEECH_ADDRESS, OTHER_PORT, SEED, WORK, Path  # noqa: E402

SETTLE_SECONDS = 5


def read_signals(connection):
    """the fields of struct tcp_info (linux/tcp.h) used here"""
    info = connection.getsockopt(socket.IPPROTO_TCP, socket.TCP_INFO, 256)
    rtt, = struct.unpack_from("I", info, 68)
    acked, = struct.unpack_from("Q", info, 120)
    lowest_rtt, = struct.unpack_from("I", info, 148)
    sent, sent_again = struct.unpack_from("QQ", info, 200)
    return {"rtt_ms": rtt / 1000, "lowest_rtt_ms": lowest_rtt / 1000, "acked": acked, "sent": sent, "sent_again": sent_again}


def upload(seconds):
    """runs in the seeder's namespace"""
    connection = socket.socket()
    connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_CONGESTION, b"cubic")
    connection.connect((LEECH_ADDRESS, OTHER_PORT))
    connection.settimeout(0.05)
    data, result = bytes(1 << 16), {}
    for control in ("cubic", "bbr"):
        connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_CONGESTION, control.encode())
        begin, samples = time.time(), []
        while (now := time.time()) < begin + seconds:
            try:
                connection.send(data)
            except socket.timeout:
                pass
            if now - begin >= SETTLE_SECONDS and (not samples or now - samples[-1][0] >= 0.1):
                samples.append((now, read_signals(connection)))
        (first_time, first), (last_time, last) = samples[0], samples[-1]
        result[control] = {
            "mib_s": round((last["acked"] - first["acked"]) / (last_time - first_time) / (1 << 20), 2),
            "sent_again_percent": round(100 * (last["sent_again"] - first["sent_again"]) / max(last["sent"] - first["sent"], 1), 3),
            "waited_ms": round(sum(each["rtt_ms"] - each["lowest_rtt_ms"] for _, each in samples) / len(samples), 1),
            "lowest_rtt_ms": last["lowest_rtt_ms"]}
    connection.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
    connection.close()
    print(json.dumps(result), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--rate", type=float, required=True)
    parser.add_argument("--rtt", type=float, required=True)
    parser.add_argument("--loss", type=float, default=0)
    parser.add_argument("--queue", type=float, default=100)
    parser.add_argument("--seconds", type=float, default=30)
    parser.add_argument("--upload", action="store_true", help=argparse.SUPPRESS)
    options = parser.parse_args()
    if options.upload:
        return upload(options.seconds)
    os.makedirs(WORK, exist_ok=True)
    path = Path(options.rate, options.rtt, options.loss, options.queue)
    here = os.path.dirname(os.path.abspath(__file__))
    receiver = subprocess.Popen(["ip", "netns", "exec", LEECH, sys.executable, here + "/runner.py", "other-program-receives"],
                                stdout=subprocess.PIPE, text=True)
    try:
        receiver.stdout.readline()
        given = ["--rate", str(options.rate), "--rtt", str(options.rtt), "--seconds", str(options.seconds)]
        sender = subprocess.run(["ip", "netns", "exec", SEED, sys.executable, os.path.abspath(__file__), *given, "--upload"],
                                stdout=subprocess.PIPE, text=True, check=True)
        receiver.wait(timeout=30)
    finally:
        receiver.kill()
        path.close()
    print(json.dumps({"rate": options.rate, "rtt": options.rtt, "loss": options.loss, "queue": options.queue, **json.loads(sender.stdout)}), flush=True)


if __name__ == "__main__":
    sys.exit(main())
