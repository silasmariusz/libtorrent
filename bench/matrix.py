#!/usr/bin/env python3
"""Every cell of the swarm comparison, inside the rig container: peers x torrents x direction x client, in rounds.

  matrix.py run RESULTS [--rounds 3] [--peers 100,1000] [--torrents 10,100,1000] [--modes seed,leech]
            [--clients rtorrent,rtorrent-tcp,rtorrent-tcp-peers,rtorrent-utp-peers,qbittorrent,transmission,deluge]
            [--binary rtorrent]
            [--without BINARY] [--rate MBIT --rtt MS] [--all-peers-mib-s 1000]
  matrix.py table RESULTS

run adds one JSON line per run to RESULTS and skips what is already there, so it can be stopped and started again. The
order of the clients turns by one from cell to cell. table prints the medians as Markdown. A line of its own (--rate,
--rtt) goes into a results file of its own: a line in RESULTS counts for its cell whatever the line was.

The generated peers send or take up to 1000 MiB/s together in every cell (--all-peers-mib-s; also a file of its own).
A client that reaches this rate can be faster than its row says. They take both transports and dial uTP first,
the way today's clients do. rtorrent runs uTP in its mode safe, the one our package has by default. Two rows have other
peers: rtorrent-tcp-peers meets peers without uTP and rtorrent-utp-peers peers that only uTP reaches, so these two
compare the transports themselves. --without adds one more client: an rtorrent built without the uTP patches, which
shows what the patches change for a user who leaves uTP off.
"""
import argparse
import collections
import json
import os
import statistics
import subprocess
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
CLIENTS = ("rtorrent-without", "rtorrent-tcp", "rtorrent", "rtorrent-tcp-peers", "rtorrent-utp-peers", "qbittorrent",
           "transmission", "deluge")
NAMES = {"rtorrent-without": "rtorrent without the patches", "rtorrent-tcp": "rtorrent, uTP off",
         "rtorrent": "rtorrent, uTP on (safe)",
         "rtorrent-tcp-peers": "rtorrent, all peers TCP only", "rtorrent-utp-peers": "rtorrent, all peers uTP only",
         "qbittorrent": "qBittorrent", "transmission": "Transmission", "deluge": "Deluge"}
OTHER_PEERS = {"rtorrent-tcp-peers": ["--tcp-only", "1"], "rtorrent-utp-peers": ["--utp-only", "1"]}
# peers of one torrent, by (peers, torrents)
PER_TORRENT = {(100, 10): 50, (100, 100): 20, (100, 1000): 5, (1000, 10): 100, (1000, 100): 20, (1000, 1000): 5}


def read(path):
    if not os.path.exists(path):
        return []
    return [json.loads(line) for line in open(path) if line.startswith("{")]


def cell_of(result):
    return result["mode"], result["peers"], result["torrents"], result["matrix_client"]


def command_of(cell, options):
    mode, peers, torrents, client = cell
    what = {"rtorrent-tcp": "rtorrent:tcp:" + options.binary, "rtorrent-without": "rtorrent:tcp:%s" % options.without}.get(
        client, "rtorrent:safe:" + options.binary if client.startswith("rtorrent") else client)
    command = [sys.executable, "-I", HERE + "/runner.py", "swarm", "--mode", mode, "--client", what, "--peers", str(peers),
               "--torrents", str(torrents), "--per-torrent", str(PER_TORRENT[peers, torrents]), "--equal",
               "--peer-rate", str(options.all_peers_mib_s / peers)]
    if options.rate:
        command += ["--rate", str(options.rate), "--rtt", str(options.rtt)]
    # With few copies of each torrent the peers reach the end, so give the slower clients time to get there too.
    if mode == "leech" and PER_TORRENT[peers, torrents] == 5:
        command += ["--seconds", "90"]
    return command + OTHER_PEERS.get(client, [])


def run_all(options):
    done = collections.Counter(cell_of(result) for result in read(options.results))
    clients = [client for client in options.clients.split(",") if client != "rtorrent-without" or options.without]
    for number in range(options.rounds):
        cells = [(mode, int(peers), int(torrents)) for torrents in options.torrents.split(",") for peers in options.peers.split(",")
                 for mode in options.modes.split(",")]
        for index, cell in enumerate(cells):
            turn = (index + number) % len(clients)
            for client in clients[turn:] + clients[:turn]:
                if done[cell + (client,)] > number:
                    continue
                done[cell + (client,)] += 1
                output = subprocess.run(command_of(cell + (client,), options), stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True).stdout
                line = next((line for line in output.splitlines() if line.startswith("{")), None)
                result = json.loads(line) if line else {"mode": cell[0], "peers": cell[1], "torrents": cell[2], "failed": output[-2000:]}
                result.update(matrix_client=client, round=number)
                with open(options.results, "a") as out:
                    out.write(json.dumps(result) + "\n")
                print(cell, client, result.get("failed") or "%.1f MiB/s, %.2f s/GiB" % (result["mib_s"], result["cpu"]), flush=True)


def table(options):
    cells = collections.defaultdict(list)
    for result in read(options.results):
        if "failed" not in result:
            cells[cell_of(result)].append(result)
    columns = [("Peers", "%d", "peers"), ("Torrents", "%d", "torrents"), ("Client", "%s", "name"), ("MiB/s", "%.0f", "mib_s"),
               ("Seconds", "%.0f", "seconds"), ("Finished", "%s", "finished"), ("Over uTP", "%.0f %%", "over_utp"),
               ("CPU s/GiB", "%.2f", "cpu"), ("Private memory MiB", "%d", "private"), ("Peers served", "%d", "peers_served"),
               ("Connections", "%d", "most_open"), ("Runs", "%d", "runs")]
    for mode, title in (("seed", "Downloading from the swarm"), ("leech", "Serving the swarm")):
        print("\n%s\n\n| %s |\n|%s" % (title, " | ".join(name for name, _, _ in columns), "---|" * len(columns)))
        for cell in sorted((cell for cell in cells if cell[0] == mode), key=lambda cell: (cell[1], cell[2], CLIENTS.index(cell[3]))):
            results = cells[cell]
            all_copies = cell[2] * (PER_TORRENT[cell[1], cell[2]] if mode == "leech" else 1)
            copies = [result["complete"] for result in results]  # None: the time was up and nobody counted
            finished = "-" if None in copies else "all" if min(copies) == all_copies else "%.1f %%" % min(min(copies) / all_copies * 100, 99.9)
            values = {"peers": cell[1], "torrents": cell[2], "name": NAMES[cell[3]], "runs": len(results), "finished": finished}
            for _, _, key in columns:
                if key not in values:
                    values[key] = statistics.median(result[key] for result in results)
            values["over_utp"] *= 100
            print("| %s |" % " | ".join(form % values[key] for _, form, key in columns))


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("what", choices=("run", "table"))
    parser.add_argument("results")
    parser.add_argument("--rounds", type=int, default=3)
    parser.add_argument("--peers", default="100,1000")
    parser.add_argument("--torrents", default="10,100,1000")
    parser.add_argument("--modes", default="seed,leech")
    parser.add_argument("--clients", default=",".join(CLIENTS))
    parser.add_argument("--binary", default="rtorrent")
    parser.add_argument("--without", help="an rtorrent built without the uTP patches: runs as one more client")
    parser.add_argument("--rate", type=float, help="Mbit/s of the line between the client and the peers (default: none)")
    parser.add_argument("--rtt", type=float, default=0)
    parser.add_argument("--all-peers-mib-s", type=float, default=1000, help="the most that all peers together send or take")
    options = parser.parse_args()
    {"run": run_all, "table": table}[options.what](options)


if __name__ == "__main__":
    main()
