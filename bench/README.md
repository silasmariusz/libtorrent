# uTP bench

Measures BitTorrent clients over uTP and TCP on one machine: rtorrent, qBittorrent, Transmission and Deluge, first
as one seeder and one downloader over a path with a chosen rate, delay and loss, then alone among 100 or 1,000
generated peers with 10, 100 or 1,000 torrents. The results and what they decide are in
[results](../results). `nat.py` measures something else on the same rig: which peers
behind home routers reach each other ([below](#peers-behind-routers)).

## Run it

```sh
export UTP_BENCH_DIR=/var/tmp/.utp-bench      # optional: the folder on HOST
bench/rig.sh HOST setup rtorrent=/path/to/rtorrent stock=/path/to/another
bench/rig.sh HOST run path --seed rtorrent:both --leech rtorrent:both --no-tcp --rate 200 --rtt 100 --equal
bench/rig.sh HOST run swarm --mode seed --client qbittorrent --peers 100 --torrents 10 --per-torrent 50 --equal --peer-rate 10
bench/rig.sh HOST run matrix run /b/results/matrix.jsonl --rounds 3
bench/rig.sh HOST run matrix table /b/results/matrix.jsonl
bench/rig.sh HOST run grid /b/results/grid.jsonl --rounds 3
bench/rig.sh HOST run home run /b/results/home.jsonl --cells "slow:nothing:0 slow:tcp:10 slow:utp:10"
bench/rig.sh HOST fetch matrix.jsonl > matrix.jsonl
bench/rig.sh HOST down
```

Let nothing else run on the machine: every number here is a speed or a CPU time. `matrix run`
adds one line a run and skips what its file already has, so it goes on after a stop.

In a matrix all peers together send or take at most 1000 MiB/s, so a client faster than that shows the peers' limit and not its
own. `--all-peers-mib-s 4000` lifts it. Give such a run a file of its own: the limit is not part of what `matrix run` compares
when it skips finished runs.

With `--without NAME` the matrix runs one more client: an rtorrent built without the uTP patches. Next to "rtorrent, uTP
off" it shows what the patches change for a user who never turns uTP on.

A client is `NAME[:TRANSPORT[:BINARY]]`. TRANSPORT is `both` (TCP and uTP; for rtorrent its mode `full`), `safe`
(rtorrent's mode `safe`), `tcp` (uTP off) or `utp` (TCP off, where the client has such a switch; for rtorrent `--no-tcp`
closes TCP between the two sides instead). BINARY is a name given to `setup` or `put` and exists for rtorrent only.

## How it is put together

```mermaid
flowchart LR
  subgraph unit["HOST, one container without a network"]
    subgraph seed["Namespace seed"]
      tracker["Tracker"]
      peers["Generated peers<br/>198.18.0.1 … one address each<br/>or one seeding client"]
    end
    path["veth pair, or duel pathemu:<br/>rate, delay, loss, queue, packet size"]
    subgraph leech["Namespace leech"]
      client["Client under test<br/>198.19.0.2"]
    end
    peers <-->|"TCP or uTP"| path <--> client
    client -->|announce| tracker
  end
  runner["runner.py"] -->|"starts, adds torrents,<br/>reads /proc"| client
  runner --> peers
  runner --> json["One JSON line a run"]
  json --> matrix["matrix.py: medians as Markdown"]
```

| File | What it does |
|---|---|
| `rig.sh` | Builds the rig on HOST, runs the scripts below in it, removes it |
| `runner.py` | One run: namespaces, path, clients, numbers |
| `matrix.py` | All cells of the swarm comparison in rounds, and their table |
| `grid.py` | The `path` runs for the comparison: six lines, each client against itself over TCP and over uTP, in rounds |
| `home.py` | What a seeding NAS does to the other devices behind the same router: ping, call, upload, download, dropped packets. |
| `lan.py` | The same question on real cables: what the seeding does to the local network ([below](#the-local-network)) |
| `compare.py` | The tables of the `path` runs: medians per client, transport and line |
| `tcp_signals.py` | What one TCP connection tells a program about its path, and what a change from CUBIC to BBR does to it |
| `nat.py` | Peers behind routers: one run, all cells in rounds, and their table |
| `clients.py`, `deluge_rpc.py` | Starts a client, gives it torrents, reads its progress |
| `swarm/swarm.cc` | Up to thousands of peers and their tracker in one process, over TCP and uTP |
| `../duel` | The path with delay, loss and a router's queue, and the tracker of `path` |

## Peers behind routers

`run nat` builds a small internet in the container: one switch, a tracker, public peers with an address of their own, and
home peers, each in a private network behind its own router. A router is a namespace with connection tracking and
address translation, as in a home router's Linux. No router forwards a port, so nobody can dial a home peer directly.

```sh
export RIG=nat-bench RIG_WORK=disk UTP_BENCH_DIR=/var/tmp/.nat-bench
bench/rig.sh HOST setup base=/path/to/rtorrent punch=/path/to/another
bench/rig.sh HOST run nat run --public rtorrent:both:punch \
  --home restricted=rtorrent:both:punch --home restricted=rtorrent:both:punch --until-pair
bench/rig.sh HOST run nat matrix /b/results/pairs.cells /b/results/pairs.jsonl --rounds 5 --side-by-side 8
bench/rig.sh HOST run nat table /b/results/pairs.jsonl
```

```mermaid
flowchart LR
  subgraph home1["Home 1"]
    a["Peer 192.168.1.2"] --- la["Line: 100 Mbit/s,<br/>5 to 60 ms one way"] --- ra["Router"]
  end
  subgraph wan["Switch 198.51.100.0/24"]
    tracker["Tracker"]
    relay["Public peer"]
  end
  subgraph home2["Home 2"]
    rb["Router"] --- lb["Line"] --- b["Peer 192.168.1.2"]
  end
  ra <--> relay <--> rb
  ra <-.->|"the connection<br/>that is counted"| rb
  a -.->|announce| tracker
  b -.->|announce| tracker
```

| Router | Packets nobody inside has asked for | Port it uses outside |
|---|---|---|
| `restricted` | dropped | the peer's own (Linux MASQUERADE) |
| `reject` | answered with "port closed" | the peer's own |
| `symmetric` | dropped | a new random one for every address |

A cells file has one line a cell, `NAME: OPTIONS OF run`. The number of the round is also the seed of the random delays
and starting moments, so every cell of a round gets the same ones. `matrix` skips what its results file already has.

- **Pairs connected** counts pairs of home peers that had a connection at any second of the run, as the clients list
  them. For qBittorrent only peers with a client name count, because it also lists those it is still dialling.
- **Received** is what each downloading peer has at the end. With 8 swarms side by side the machine's processor is shared,
  so every peer's upload is held at 1 MiB/s (`--up`), far below what the machine can do.
- The peers know each other from the tracker, which names every peer all that came before it, and from PEX.

## What a number means

- **MiB/s** of `path` is all data over the whole time, the client's first announce included. **Steady** leaves out the
  first and the last tenth of the data. `compare.py` has a table for the whole run, one from the first byte to the last, and one
  with the time to the first byte. For the link without a limit read the first: 1400 MiB take less than a second there, and
  a client that reports late what it has looks too fast in the second.
- **MiB/s** of `swarm` is all torrent data over the whole time, from the start of the peers to the last finished torrent
  or to the end of the run. **Finished** says how many copies were complete by then, in the worst of the runs. The bytes and
  the end of the clock come from the same line of the generator, before the client is asked for its details: a client that
  answers late must not gain bytes by it.
- The peers of `swarm` take both transports and dial uTP first. A client without uTP does not answer, so such a peer waits
  for libutp's timeout before it dials TCP. The rows "all peers TCP only" and "all peers uTP only" leave that wait out.
- **CPU s/GiB** is the user and system time of the client's process, from `/proc/<pid>/stat`, per GiB of torrent data.
- **Private memory** is memory of the process that no file backs. rtorrent and libtorrent 2 map their files, so their
  resident memory also counts pages the kernel can take back.
- **Over uTP** comes from the generator's own counters in `swarm`, and from the datagrams and TCP segments the
  downloader's namespace received in `path`: what a client says about itself is not used.
- `--equal` lifts each client's own limits on connections, slots and active torrents, and turns encryption off. Without
  it each client runs with its defaults.
- All data lies on a memory disk. Disk speed is not part of these numbers.

## Questions `path` can answer

| Question | Options |
|---|---|
| Does the upload leave room for a video call or a backup? | `--other-program 20 20`: another program uploads over TCP in seconds 20 to 40; the line then reports both speeds, the wait in the router's queue and the packets it dropped |
| What does an upload limit change? | `--seed-extra "throttle.global_up.max_rate.set_kb = 4500"`; for rtorrent rc lines separated by `;`, for Transmission JSON for its `settings.json`. `--leech-extra` is the same for the downloader |
| What does TCP do with BBR? | `--tcp-control bbr` (the machine's kernel needs the module) |
| A path that drops large packets and tells nobody (PPPoE, a VPN) | `--mtu 1420` |
| How long is the router's queue? | `--queue 40` in ms at the path's rate |
| A line that is slower one way | `--rate 100 --rate-back 20` of `swarm`, in Mbit/s; the second is from the client to the peers. `--queue` counts at the first |
| Is it different for private addresses? | `--lan`: 10.90.x and 10.91.x instead of 198.18.0.0/15, which rtorrent takes for the internet |
| Why did this run end so? | `--keep` leaves the clients' folders and logs in `/work` |

## The local network

`lan.py` needs three machines on one switch. The NAS seeds one torrent, the peer takes it as fast as it comes, and the
device is anybody else at home: it pings both, holds a call with both and copies files from the NAS and to the peer. The
script runs on the machine that has `hosts.json` and starts itself on the others through the commands written there.

```mermaid
flowchart LR
  subgraph home["One switch"]
    nas["NAS<br/>rtorrent seeds"]
    peer["Peer<br/>swarm --mode leech"]
    device["Device<br/>pings, calls, copies"]
    router["Router"]
  end
  nas ==>|"TCP or uTP, or a file copy"| peer
  device <-->|"UDP ping every 20 ms,<br/>call of 2 Mbit/s"| nas
  device <-->|"the same"| peer
  nas -->|"file, 50 MB/s"| device
  device -->|"file, 50 MB/s"| peer
  nas & peer -->|"ICMP ping"| router
  device -->|"TCP connect"| router
  control["lan.py run"] -->|"plan, clock, start time<br/>over stdin"| nas & peer & device
  control --> json["One JSON line a run"]
```

```json
{
  "router": "192.168.1.1", "router_port": 443,
  "nas":    {"address": "192.168.1.10", "port": "eth0", "work": "/work", "binary": "/b/bin/rtorrent",
             "command": ["ssh", "nas", "docker exec -i rig python3 -I /b/bench/lan.py"]},
  "peer":   {"address": "192.168.1.11", "port": "eth0", "work": "/work", "binary": "/b/bin/swarm",
             "command": ["ssh", "peer", "docker exec -i rig python3 -I /b/bench/lan.py"]},
  "device": {"address": "192.168.1.12", "port": "eth0", "work": "/tmp/lan",
             "command": ["python3", "-I", "tools/utp-bench/lan.py"]}
}
```

```sh
tools/utp-bench/lan.py run lan.jsonl --hosts hosts.json --rounds 3
tools/utp-bench/lan.py table lan.jsonl
```

The containers run with `--network host` and need 1.5 GiB of memory disk in `work`. TCP and UDP ports 22000, 23101 to
23106 and 23881 must be free. The peer keeps nothing: `--times` makes it ask for the torrent again and again on the same
connection, and `--window-kib` gives it the receive window of rtorrent with this branch. Build it with rtorrent's copy of libutp when
the peer stands for another rtorrent. `tcp`, `full` and `safe` differ in the peer too: with `full` and `safe` it speaks
uTP only, because rtorrent takes a local peer over TCP whenever it can (`safe-any`).

## Limits

- The generator and the client share the machine's processor. Every result has `generator_cores`; a cell where it comes
  near the number of its threads measures the generator.
- The generated peers speak uTP through the libutp that Transmission uses (retransmission/libutp 5de78d1), not through
  rtorrent's changed copy. It has two repairs, the same for every client under test: a list of buffers that four threads
  shared, and a write that leaves a short rest and never hears that the socket has room again. Without the second one 702
  of 5,000 downloads stood still for good in one run out of five.
- The generated peers send one datagram a call, as today's clients do. Between two rtorrents both ends send in batches,
  so `path` shows a higher uTP speed than `swarm`.
- Random loss (`--loss`) and late packets (`--late`) hit data packets only, not the acknowledgements.
- `--jitter` gives each direction a random extra delay that changes every 20 ms. Packets keep their order. The number is
  the mean difference between neighbouring round trips, as RIPE Atlas reports it.
- The path without `--rate` is a veth pair, where the kernel copies memory and computes no checksums. A 2.5 GbE card costs
  both transports more, so take the real network's numbers for a real network.
- Deluge has no switch for uTP. It dials over uTP first, so it runs only as `both`.
