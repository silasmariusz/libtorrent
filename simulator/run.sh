#!/usr/bin/env bash
## simulator/run.sh: many uploads over uTP behind one home uplink, on a virtual clock
##
## Usage:  LIBUTP_SOURCE=<libutp checkout> run.sh <output folder> queue|hour|loss
##   queue   what a ping through the uplink's queue waits, 1 to 1000 peers, with the shared window and without it
##   hour    the same queue over 40 minutes
##   loss    speed on a long line that loses one packet in 100,000 and in 10,000: the median of 40 patterns of loss
## The checkout needs the patches of ../libutp-patches.
##
## Copyright (c) Silas, Mariusz Grzybacz
set -euo pipefail
here="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source_folder="${LIBUTP_SOURCE:?set it to a checkout of retransmission/libutp with our patches}"
output_folder="${1:?give an output folder}"
part="${2:?queue, hour or loss}"
mkdir -p "$output_folder"
program="$output_folder/uplink"
g++ -std=c++17 -O2 -DPOSIX -I"$source_folder/include" -I"$source_folder/include/libutp" -I"$source_folder/src" \
  "$here/uplink.cc" "$source_folder"/src/utp_*.cpp -o "$program"

# shows one cell: its name, then the queue, the speed and the packets
show() {
  local name="$1"
  shift
  printf '%-30s ' "$name"
  "$program" "$@" | tail -n 1 | sed 's/ | per peer.*//; s/^[^:]*: //'
}

case "$part" in
  queue)
    for shared in 25000 0; do
      echo "shared window: $((shared / 1000)) ms (0 = off)"
      for peers in 1 10 50 200 1000; do
        show "  $peers peers" "peers=$peers" "shared=$shared"
      done
      show "  10 peers, one every 5 s" peers=10 every=5 seconds=70 "shared=$shared"
    done
    ;;
  hour)
    for shared in 25000 0; do
      echo "shared window: $((shared / 1000)) ms (0 = off)"
      "$program" peers=10 seconds=2400 step=300 "shared=$shared" | sed '$d'
    done
    ;;
  loss)
    for loss in 0.001 0.01; do
      for round_trip in 100 200; do
        printf '%s %% lost, %s ms: ' "$loss" "$round_trip"
        seq 1 40 | xargs -P 3 -I{} "$program" peers=1 rate=500 queue=2083 shared=25000 seconds=60 buffer=12 \
          "loss=$loss" "rtt=$round_trip" seed={} |
          sed -n 's/.*uTP \([0-9.]*\) MiB.*/\1/p' | sort -n |
          awk '{ speed[NR] = $1 } END { printf "median %.2f MiB/s, quartiles %.2f and %.2f\n",
            (speed[NR / 2] + speed[NR / 2 + 1]) / 2, speed[NR / 4 + 1], speed[NR * 3 / 4 + 1] }'
      done
    done
    ;;
  *)
    echo "unknown part: $part" >&2
    exit 2
    ;;
esac
