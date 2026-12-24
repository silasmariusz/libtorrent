#!/usr/bin/env python3
"""One connection over the emulated lines, every client against itself, in rounds; inside the rig container.

  grid.py RESULTS [--rounds 3] [--binary rtorrent] [--clients rtorrent-tcp,rtorrent-utp,...] [--seconds 60]

It adds one JSON line per run to RESULTS and skips the runs that are already there, so it can be stopped and started again.
compare.py makes the tables. rtorrent-utp runs uTP in the mode full and rtorrent-safe in the mode safe; both have their TCP
dialling cut off, because rtorrent takes TCP when it can.
"""
import argparse
import collections
import json
import os
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
# Mbit/s, round trip in ms, loss in percent; the first is a direct link without a limit
LINES = ((0, 0, 0), (200, 20, 0), (200, 100, 0), (200, 200, 0), (200, 20, 0.1), (200, 100, 0.1))
CLIENTS = ("rtorrent-tcp", "rtorrent-utp", "rtorrent-safe", "qbittorrent-tcp", "qbittorrent-utp", "transmission-tcp",
           "transmission-utp")


def cell_of(run):
    seed = run["seed"].split(":")
    return seed[0] + "-" + {"both": "utp"}.get(seed[1], seed[1]), run["rate"] or 0, run["rtt"], run["loss"]


def command_of(client, line, options):
    name, transport = client.split("-")
    what = "rtorrent:%s:%s" % ({"utp": "both"}.get(transport, transport), options.binary) if name == "rtorrent" else name + ":" + transport
    rate, rtt, loss = line
    command = [sys.executable, "-I", HERE + "/runner.py", "path", "--seed", what, "--leech", what, "--equal", "--mib", "1400",
               "--limit", str(options.seconds)]
    if rate:
        command += ["--rate", str(rate), "--rtt", str(rtt), "--loss", str(loss)]
    return command + (["--no-tcp"] if client in ("rtorrent-utp", "rtorrent-safe") else [])


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("results")
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--binary", default="rtorrent")
    parser.add_argument("--clients", default=",".join(CLIENTS))
    parser.add_argument("--seconds", type=int, default=60)
    options = parser.parse_args()

    done = collections.Counter()
    if os.path.exists(options.results):
        done.update(cell_of(json.loads(line)) for line in open(options.results) if line.startswith("{"))
    for number in range(options.rounds):
        for line in LINES:
            for client in options.clients.split(","):
                cell = (client,) + line
                if done[cell] > number:
                    continue
                done[cell] += 1
                output = subprocess.run(command_of(client, line, options), stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True).stdout
                result = next((text for text in output.splitlines() if text.startswith("{")), None)
                if result is None:
                    print(cell, "failed:", output[-2000:], flush=True)
                    continue
                with open(options.results, "a") as out:
                    out.write(result + "\n")
                print(cell, "%.1f MiB/s" % json.loads(result)["mib_s"], flush=True)


main()
