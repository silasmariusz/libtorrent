#!/usr/bin/env python3
"""The comparison table of results-path.jsonl as Markdown: medians per client, transport and line.

  compare.py results-path.jsonl [--binary rtorrent] [--from-line N] [--spread]

The first table counts the whole run, from the start of the downloading client, so the time it takes to find the other
one is in it. The second counts from the first byte to the last. A run without a limit lasts a few seconds or less, and a
client that shows its data late makes the second figure too good there: read the first. A cell with fewer runs than the
others says so.
"""
import argparse
import json
import statistics


def client_of(run, binary):
    """The name for the row, or None when the run does not belong in the table."""
    seed, leech = run["seed"].split(":"), run["leech"].split(":")
    if seed != leech or run.get("tcp_control") or run.get("beside") or run["torrents"] != 1:
        return None
    if seed[0] == "rtorrent":
        if seed[2:] != [binary]:
            return None
        if seed[1] == "tcp":
            return "rtorrent, TCP"
        return {"safe": "rtorrent, uTP safe"}.get(seed[1], "rtorrent, uTP") if run["no_tcp"] else None
    return "%s, %s" % ({"qbittorrent": "qBittorrent"}.get(seed[0], seed[0].capitalize()), {"utp": "uTP", "tcp": "TCP"}[seed[1]])


def line_of(run):
    if not run["rate"]:
        return (0, 0, 0)
    return (run["rate"], run["loss"], run["rtt"])


def line_name(line):
    rate, loss, rtt = line
    if not rate:
        return "no limit, 0 ms"
    return "%d Mbit/s, %d ms" % (rate, rtt) + (", %g %% loss" % loss if loss else "")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("file")
    parser.add_argument("--binary", default="rtorrent")
    parser.add_argument("--from-line", type=int, default=1)
    parser.add_argument("--spread", action="store_true", help="add the lowest and the highest run")
    options = parser.parse_args()

    cells = {}
    with open(options.file) as source:
        for number, text in enumerate(source, 1):
            if number < options.from_line or not text.startswith("{"):
                continue
            run = json.loads(text)
            client = client_of(run, options.binary)
            if client and run["first_byte"] is not None:
                cells.setdefault((client, line_of(run)), []).append(run)

    clients = sorted({client for client, _ in cells}, key=lambda name: (not name.startswith("rtorrent"), name))
    lines = sorted({line for _, line in cells})
    most = max(len(runs) for runs in cells.values())

    def table(title, value, form):
        print("\n%s\n" % title)
        print("| | " + " | ".join(line_name(line) for line in lines) + " |")
        print("|---" * (len(lines) + 1) + "|")
        for client in clients:
            row = []
            for line in lines:
                runs = [value(run) for run in cells.get((client, line), [])]
                if not runs:
                    row.append("not run")
                    continue
                text = form % statistics.median(runs)
                if options.spread and len(runs) > 1:
                    text += (" (" + form + " to " + form + ")") % (min(runs), max(runs))
                if len(runs) < most:
                    text += " [%d]" % len(runs)
                row.append(text)
            print("| %s | %s |" % (client, " | ".join(row)))

    print("Medians of %d runs; [n] marks a cell with fewer." % most)
    table("MiB/s over the whole run", lambda run: run["had_mib"] / run["seconds"], "%.1f")
    table("MiB/s from the first byte to the last", lambda run: run["had_mib"] / (run["seconds"] - run["first_byte"]), "%.1f")
    table("Processor time, sender and receiver together, seconds per GiB", lambda run: run["cpu_seed"] + run["cpu_leech"], "%.2f")
    table("Processor time of the sender alone, seconds per GiB", lambda run: run["cpu_seed"], "%.2f")
    table("Seconds to the first byte", lambda run: run["first_byte"], "%.1f")


main()
