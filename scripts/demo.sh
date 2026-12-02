#!/usr/bin/env bash
# Fault-tolerance walkthrough on a real cluster of separate processes:
# 1 master + 4 datanodes on localhost. Crashes are real (kill -9), corruption
# is real (bytes flipped on disk).
#
#   ./scripts/demo.sh            # run the whole story
#   KEEP=1 ./scripts/demo.sh     # leave the cluster running afterwards
set -euo pipefail

cd "$(dirname "$0")/.."
ROOT=$(pwd)
WORK=${WORK:-$ROOT/demo}
BIN=$ROOT/bin/dfs
export DFS_MASTER=http://127.0.0.1:9000

step() { printf '\n\033[1;36m==> %s\033[0m\n' "$*"; }
run()  { printf '\033[2m$ %s\033[0m\n' "$*"; "$@"; }

declare -A PIDS
cleanup() {
  if [[ -z "${KEEP:-}" ]]; then
    for p in "${PIDS[@]}"; do kill "$p" 2>/dev/null || true; done
  else
    echo "cluster left running; logs in $WORK/logs (kill: pkill -f 'bin/dfs (master|datanode)')"
  fi
}
trap cleanup EXIT

start_master() {
  "$BIN" master -listen 127.0.0.1:9000 -data "$WORK/master" -heartbeat-timeout 3s \
    >>"$WORK/logs/master.log" 2>&1 &
  PIDS[master]=$!
  disown
}
start_node() {
  local i=$1
  "$BIN" datanode -id "dn$i" -listen "127.0.0.1:910$i" -data "$WORK/dn$i" \
    -heartbeat 500ms -scrub-interval 2s >>"$WORK/logs/dn$i.log" 2>&1 &
  PIDS[dn$i]=$!
  disown
}
wait_healthy() {
  for _ in $(seq 1 60); do
    if "$BIN" status 2>/dev/null | grep -q '^cluster: *HEALTHY'; then return 0; fi
    sleep 0.5
  done
  echo "cluster did not become healthy"; "$BIN" status; exit 1
}

step "Building"
run go build -o "$BIN" ./cmd/dfs

rm -rf "$WORK"; mkdir -p "$WORK/logs"
step "Starting 1 master and 4 datanodes (each a separate process)"
start_master
sleep 0.3
for i in 1 2 3 4; do start_node "$i"; done
sleep 4 # master safe mode = heartbeat timeout
wait_healthy
run "$BIN" status

step "Uploading a 40 MiB file: 10 chunks x 3 replicas, written through a replication pipeline"
head -c $((40 << 20)) /dev/urandom >"$WORK/original.bin"
run "$BIN" put "$WORK/original.bin" datasets/original.bin
run "$BIN" stat datasets/original.bin

step "CRASH: kill -9 dn1 (no goodbye, no flush)"
run kill -9 "${PIDS[dn1]}"
unset 'PIDS[dn1]'
echo "Reading immediately, before the master has even noticed the crash:"
run "$BIN" get -v datasets/original.bin "$WORK/read-during-crash.bin"
run cmp "$WORK/original.bin" "$WORK/read-during-crash.bin" && echo "byte-for-byte identical"

step "The master misses dn1's heartbeats, declares it dead and re-replicates its chunks"
sleep 4
wait_healthy
run "$BIN" status
run "$BIN" stat datasets/original.bin

step "CORRUPTION: flip one byte inside a chunk on dn2's disk"
CHUNK=$(find "$WORK/dn2/chunks" -name '*.chunk' | head -1)
echo "corrupting $CHUNK"
printf '\xff' | dd of="$CHUNK" bs=1 seek=1000 conv=notrunc status=none
echo "Every chunk read is CRC-32C checked; if the client picks the corrupt copy it skips and reports it:"
run "$BIN" get -v datasets/original.bin "$WORK/read-after-corruption.bin"
run cmp "$WORK/original.bin" "$WORK/read-after-corruption.bin" && echo "byte-for-byte identical"
sleep 3
wait_healthy
echo "dn2 quarantined the bad copy:"
run ls "$WORK/dn2/corrupt"

step "MASTER CRASH: kill -9 the master, restart it from its write-ahead log"
run kill -9 "${PIDS[master]}"
start_master
sleep 4.5
wait_healthy
run "$BIN" ls
run "$BIN" get datasets/original.bin "$WORK/read-after-master-restart.bin"
run cmp "$WORK/original.bin" "$WORK/read-after-master-restart.bin" && echo "byte-for-byte identical"

step "dn1 comes back with stale copies; the master trims the surplus back to 3"
start_node 1
sleep 3
wait_healthy
run "$BIN" status

step "Delete: chunks are garbage collected from every node"
run "$BIN" rm datasets/original.bin
sleep 2
echo "chunk files left on disk: $(find "$WORK"/dn*/chunks -name '*.chunk' | wc -l)"

step "Done. Logs: $WORK/logs"
