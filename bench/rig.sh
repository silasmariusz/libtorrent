#!/usr/bin/env bash
## bench/rig.sh <host> <what>: the uTP bench on a Linux machine with docker, in one container without a network
##
##   setup [NAME=]BINARY...  the container, the root folders of the other clients, the peer generator, the path
##                           emulator, the bench scripts, and one or more static rtorrent binaries
##   put [NAME=]BINARY...    only the bench scripts and these binaries, into a rig that stands
##   run path|swarm ...      one run of runner.py, its options as they are; prints one JSON line
##   run matrix|grid|home ... matrix.py, grid.py or home.py; a results file is a path in the container, /b/results/NAME
##   run nat ...             nat.py: peers behind routers of their own
##   fetch <name>            prints /b/results/<name>
##   down                    removes the container, its image and the folder on the host
##
## <host> is what ssh takes; its user must be allowed to run docker. The folder there is UTP_BENCH_DIR, else
## ~/.utp-bench. RIG names the container and its image; RIG_WORK=disk keeps the runs' files in that folder. The other clients come from lscr.io/linuxserver/{qbittorrent,transmission,deluge}.
## LIBUTP names a libutp tree for the generator; without it the pinned commit is fetched and patched. Needs go and g++
## here.
## Copyright (c) Silas, Mariusz Grzybacz
set -euo pipefail
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT="$(cd "$HERE/.." && pwd)"
LIBUTP_COMMIT=5de78d177fd39ea2358dc71064762eaeaa93a35b
usage() { sed -n '2,17p' "${BASH_SOURCE[0]}" | cut -c4- >&2 && exit 2; }
RIG="${RIG:-utp-bench}"
[[ "$RIG" =~ ^[a-z][a-z0-9-]+$ ]] || usage
WORK="${TMPDIR:-/tmp}/$RIG-bench"
# shellcheck disable=SC2016
if [ "${RIG_WORK:-}" = disk ]; then MOUNT='-v "$B/work:/work"'; else MOUNT='--tmpfs /work:size=5g'; fi
HOST="${1:-}" WHAT="${2:-}"
shift $(($# > 2 ? 2 : $#))
case "$WHAT" in setup | put | run | fetch | down) ;; *) usage ;; esac

# On the host: D is docker, B the bench folder.
# shellcheck disable=SC2016
PREFIX='D=docker
'"B='${UTP_BENCH_DIR:-}'"'
[ -n "$B" ] || B=$HOME/.utp-bench
'
on_host() {
  # shellcheck disable=SC2029
  ssh -T "$HOST" "$PREFIX$1"
}

build_generator() {
  local libutp="${LIBUTP:-$WORK/libutp}"
  if [ ! -d "$libutp" ]; then
    git init -q "$libutp"
    git -C "$libutp" fetch -q --depth 1 https://github.com/retransmission/libutp.git "$LIBUTP_COMMIT"
    git -C "$libutp" checkout -q FETCH_HEAD
    # Without the first repair the generator's four threads share one array and stop on an assertion. Without the second
    # some of a thousand connections stand still for good.
    local repairs="$ROOT/libutp-patches"
    git -C "$libutp" apply "$repairs/0002-fix-give-each-utp_writev-call-its-own-iovecs.patch" \
      "$repairs/0006-fix-report-writable-after-a-write-that-left-a-short-.patch"
  fi
  local sources=()
  mapfile -t sources < <(find "$libutp/src" -name '*.cpp' ! -name '*inet_ntop*')
  g++ -std=c++20 -O2 -g -DNDEBUG -DPOSIX -I"$libutp/include" -I"$libutp/include/libutp" -I"$libutp/src" \
    -o "$WORK/bin/swarm" "$HERE/swarm/swarm.cc" "${sources[@]}" -lpthread -static-libstdc++ -static-libgcc
}

put() {
  local given name file
  for given in "$@"; do
    file="${given#*=}" name="${given%%=*}"
    [ "$name" = "$given" ] && name="$(basename "$file")"
    strip -o "$WORK/bin/$name" "$file"
  done
  # shellcheck disable=SC2016
  tar -C "$WORK/bin" -cf - . | on_host 'mkdir -p "$B/bin" "$B/bench" "$B/results" && tar -C "$B/bin" -xf -'
  # shellcheck disable=SC2016
  tar -C "$HERE" --exclude=__pycache__ -cf - . | on_host 'tar -C "$B/bench" -xf -'
}

rm -rf "${WORK:?}/bin"
mkdir -p "$WORK/bin"
case "$WHAT" in
setup)
  [ $# -gt 0 ] || usage
  (cd "$ROOT/duel" && CGO_ENABLED=0 go build -o "$WORK/bin/duel" ./*.go)
  build_generator
  put "$@"
  # shellcheck disable=SC2016
  on_host 'set -e
for client in qbittorrent transmission deluge; do
  [ -d "$B/root/$client" ] && continue
  mkdir -p "$B/root/$client"
  $D create --name '"$RIG"'-root "lscr.io/linuxserver/$client" >/dev/null
  $D export '"$RIG"'-root | tar -x -C "$B/root/$client"
  $D rm '"$RIG"'-root >/dev/null
done
if [ -z "$($D images -q '"$RIG"'-rig:1)" ]; then
  $D run --name '"$RIG"'-image ubuntu:24.04 sh -c "apt-get update -qq && DEBIAN_FRONTEND=noninteractive apt-get install -y -qq --no-install-recommends python3 iproute2 iptables" >/dev/null
  $D commit '"$RIG"'-image '"$RIG"'-rig:1 >/dev/null
  $D rm '"$RIG"'-image >/dev/null
fi
mkdir -p "$B/work"
[ -n "$($D ps -q -f name='"$RIG"'-rig)" ] || $D run -d --name '"$RIG"'-rig --privileged --network none --ulimit nofile=65536:65536 --init '"$MOUNT"' -v "$B:/b" '"$RIG"'-rig:1 sleep infinity >/dev/null
$D exec '"$RIG"'-rig ls /b/bin'
  ;;
put) put "$@" ;;
run)
  case "${1:-}" in
  path | swarm) script=runner.py ;;
  matrix | grid | home) script=$1.py && shift ;;
  nat) script=nat.py && shift ;;
  *) usage ;;
  esac
  # shellcheck disable=SC2016
  on_host '$D exec '"$RIG"'-rig python3 -I /b/bench/'"$script $(printf '%q ' "$@")"
  ;;
fetch)
  [[ "${1:-}" =~ ^[A-Za-z0-9._-]+$ ]] || usage
  # shellcheck disable=SC2016
  on_host 'cat "$B/results/'"$1"'"'
  ;;
down)
  # shellcheck disable=SC2016
  on_host '$D rm -f '"$RIG"'-rig '"$RIG"'-root '"$RIG"'-image >/dev/null 2>&1
$D rmi '"$RIG"'-rig:1 >/dev/null 2>&1
case "$B" in */.'"$RIG"'*) rm -rf "$B" ;; esac
ls -d "$B" 2>/dev/null || echo "removed"'
  ;;
esac
