# The measurements behind uTP in libtorrent

The scripts, the raw results and the way to repeat them. The code itself is in the branch `utp`.

| Folder | What is in it |
|---|---|
| `bench/` | The bench: rtorrent, qBittorrent, Transmission and Deluge, two at a time or against 100 to 1000 generated peers. Its [README](bench/README.md) says how to run it |
| `duel/` | The emulated line (delay, loss, rate, a router's queue) and a small tracker, in Go. `bench/rig.sh` builds it |
| `simulator/` | Many uploads behind one home uplink, on a virtual clock, with libutp itself as the sender |
| `libutp-patches/` | The changes to libutp as patches against retransmission/libutp 5de78d1 |
| `results/` | One JSON object per run and line |

All runs were made on two machines with an Intel Core i5-1235U and 16 GB of memory, Linux 6.6. Addresses in the results
are those of the emulated line.

## Results

| File | What was measured |
|---|---|
| `clients/matrix.jsonl` | 100 and 1000 peers with 10, 100 and 1000 torrents, all clients, three rounds; made with `matrix.py` |
| `clients/matrix-fast.jsonl` | Four cells of the same with peers that give or take 4000 MiB/s together instead of 1000 |
| `clients/matrix-line.jsonl` | 100 peers and 100 torrents over a line of 1000 Mbit/s and 40 ms |
| `clients/final.jsonl` | The finished engine in four cells of the matrix, and in turn with the engine of the matrix, 32 runs |
| `clients/upstream-matrix.jsonl`, `upstream-fast.jsonl`, `upstream-grid.jsonl` | The code of the pull request itself on 0.16.32, and 0.16.32 without it: the rtorrent rows of its tables |
| `clients/utponly.jsonl` | 100 torrents from 100 peers without TCP, for an rtorrent without uTP |
| `clients/nolimit.jsonl` | One seeder and one downloader without a limit, five builds, five runs each |
| `clients/restart.jsonl` | The same pair with and without the UDP sockets kept open when the listen port is restarted, five runs each |
| `clients/grid.jsonl` | One seeder, one downloader and a line of 200 Mbit/s: 20, 100 and 200 ms, with and without loss; made with `grid.py` |
| `clients/cpu.jsonl` | The CPU time of the receiver, with and without the write threads of our package |
| `home-line/home11.jsonl`, `home12.jsonl` | A home uplink with 1 to 200 peers: ping, a call, another device's upload and download; made with `home.py` |
| `home-line/upstream-home.jsonl` | The home uplink with 10 and 200 peers, with the code of the pull request |
| `home-line/safe.jsonl`, `safe2.jsonl` | The same lines in the mode `safe`; `safe2` is the final engine |
| `home-line/sweep.jsonl` | The same lines with other queue targets, the choice of the 25 ms |
| `home-line/tick.jsonl` | The same lines under an upload limit, with the rate limit's turn at 100, 20 and 10 ms |
| `home-line/grow.jsonl` | 30 minutes of seeding in `full` and in `safe` |
| `home-line/lan.jsonl` | A real local network with 2.5 Gbit/s ports; made with `lan.py` |
| `home-line/serve.jsonl` | 1000 peers download 1000 torrents from one client |
| `home-line/jitter.jsonl`, `down.jsonl` | A line whose delay changes; a download through a home line and the packets it sends back |
| `seed-speed/final.jsonl` | rtorrent to rtorrent over 500 Mbit/s, 25 to 200 ms, with the final engine; `seed.jsonl` is the same before the last changes |
| `seed-speed/window.jsonl`, `table.jsonl` | The choice of the receive window and of the packet tables |
| `seed-speed/rare.jsonl` | Rare loss, 0.001 % and 0.01 %, before the changes for it |
| `seed-speed/pairs.jsonl`, `pairs2.jsonl` | rtorrent, qBittorrent and Transmission with each other; `pairs2` is the final engine |
| `seed-speed/far.jsonl` | The same pairs at 50, 100 and 200 ms |
| `routers/*.jsonl`, `*.cells` | Peers behind home routers, with and without hole punching (BEP 55), and among qBittorrent peers; made with `nat.py`. The `.cells` files hold the peers of each cell |
| `first-engine/` | Runs with earlier states of the code: `results-order.jsonl` is packets out of order before and after, `results-closed.jsonl` a client whose port is closed, `results-bbr.jsonl` TCP with BBR and CUBIC, `hunt*.log` connections that stood still, `patches.log` each libutp change by itself, `plain.log` one datagram per system call |

The bench once went on counting bytes after it had stopped the clock. The rows of `clients/matrix.jsonl` that this touched were counted again from
their own samples. The other files were not affected.

## Names of the engines

| Name in the results | What it is |
|---|---|
| `rt-final2` | rtorrent and libtorrent 0.16.31 with uTP and the other patches of our package |
| `rt-guard` | `rt-final2` with one SIGBUS handler for all peers that are ready |
| `rt-keep` | `rt-guard` that also keeps its UDP sockets open when the listen port is restarted |
| `rt-final3` | `rt-keep` that also forgets which networks reached us over TCP when the mode changes: the finished code |
| `rt-upstream` | The two branches of the pull request on 0.16.32, nothing else |
| `rt-base32` | 0.16.32 as released |
| `rt-without` | `rt-final2` without uTP |
| `rt-safe` | 0.16.31 with uTP only |
| `rt-full`, `rt-order`, `rt-seg`, `rt-final` | Earlier states of the same code |
| `rt-win*`, `rt-target`, `rt-tick*`, `rt-throttle` | Builds that read the value under test from the environment |
| `base`, `punch`, `beta` | In `routers/`: master after 0.16.31 with uTP; that with hole punching; 0.16.31 with both and our package's patches |
| `rt-nothreads` | `rt-final2` without its write threads |

`both` and `utp` stand for the mode `full`, `safe` for `safe` and `tcp` for uTP switched off.

## Repeating it

    bench/rig.sh HOST setup rt-new=/path/to/static/rtorrent
    bench/rig.sh HOST run matrix run /b/results/matrix.jsonl --rounds 3 --binary rt-new
    bench/rig.sh HOST run home run /b/results/home.jsonl --cells "slow:tcp:10 slow:safe:10 slow:safe:200" --binary rt-new
    bench/rig.sh HOST run home table /b/results/home.jsonl
    bench/rig.sh HOST down

`HOST` is a Linux machine with docker that ssh reaches. The simulator needs a compiler and a libutp checkout with the
patches applied: `LIBUTP_SOURCE=<checkout> simulator/run.sh <output folder> queue|hour|loss`.
