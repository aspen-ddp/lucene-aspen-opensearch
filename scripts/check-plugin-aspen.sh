#!/usr/bin/env bash
# Runs the plugin against a real Aspen system: bootstraps a one-host Aspen system from an Aspen checkout, creates a
# pool for shard indexes, installs the plugin zip into a copy of a local OpenSearch distribution, starts a node
# connected to Aspen, creates an index.aspen.enabled index, indexes and searches a document, deletes the index and
# checks that the cluster manager deleted its Aspen indexes (aspen_deletions and the cleaner's log line), and checks
# that the plugin's security policy denied nothing and that Netty's native libraries loaded.
# Everything lives in a scratch directory under $TMPDIR (or /tmp), removed on exit; both processes are stopped on exit.
# Usage: scripts/check-plugin-aspen.sh <opensearch-checkout> <aspen-checkout>
#   Run "sbt pluginZip" here first, and "sbt compile" in the Aspen checkout (its ./aspen launcher runs the classes)
set -euo pipefail

if [ $# -ne 2 ]; then
  echo "usage: $0 <opensearch-checkout> <aspen-checkout>" >&2
  exit 2
fi
here="$(cd "$(dirname "$0")/.." && pwd)"
os="$(cd "$1" && pwd)"
aspen_cli="$(cd "$2" && pwd)/aspen"
[ -x "$aspen_cli" ] || { echo "no $aspen_cli launcher" >&2; exit 2; }
version="$(sed -n 's/^[[:space:]]*version[[:space:]]*:=[[:space:]]*"\([^"]*\)".*/\1/p' "$here/build.sbt" | head -1)"
[ -n "$version" ] || { echo "no version := \"...\" found in $here/build.sbt" >&2; exit 2; }
zip="$here/target/lucene-aspen-opensearch-$version.zip"
[ -f "$zip" ] || { echo "no $zip: run sbt pluginZip first" >&2; exit 2; }
dist="$(ls -d "$os"/distribution/archives/linux-tar/build/install/opensearch-* 2>/dev/null | head -1 || true)"
if [ -z "$dist" ]; then
  dist="$(ls -d "$os"/build/distribution/local/opensearch-* | head -1)"
fi

# Fixed ports, apart from check-plugin-loads.sh's and Aspen's defaults (4750-4752), checked free first: an Aspen host
# or a node already on them is someone else's, and is neither stopped nor reused
port=19210
transport=19310
aspen_data=47750   # UDP (QUIC)
aspen_http=47751
aspen_transfer=47752
for p in "$port" "$transport" "$aspen_http" "$aspen_transfer"; do
  if (exec 3<>"/dev/tcp/127.0.0.1/$p") 2>/dev/null; then
    echo "FAIL: TCP port $p is already in use: stop what listens on it and rerun" >&2
    exit 1
  fi
done
if command -v ss > /dev/null && ss -lunH | awk '{print $4}' | grep -q ":$aspen_data\$"; then
  echo "FAIL: UDP port $aspen_data is already in use: stop what listens on it and rerun" >&2
  exit 1
fi

scratch="$(mktemp -d)"
aspen_pid=""
os_pid=""
stop() { # pid: TERM, then KILL after 30 s (a node stops slowly while shards wait on Aspen)
  kill "$1" 2>/dev/null || return 0
  for _ in $(seq 1 30); do kill -0 "$1" 2>/dev/null || return 0; sleep 1; done
  kill -9 "$1" 2>/dev/null || true
}
cleanup() {
  if [ -n "$os_pid" ]; then stop "$os_pid"; fi
  # The host was started in its own session: its process group holds the launcher and its JVM. Aspen is crash-only
  if [ -n "$aspen_pid" ]; then kill -9 -- "-$aspen_pid" 2>/dev/null || true; fi
  rm -rf "$scratch"
}
trap cleanup EXIT

fail() {
  echo "FAIL: $*"
  echo "--- node log (tail)"; tail -40 "$scratch/os/logs/check-plugin-aspen.log" 2>/dev/null || tail -40 "$scratch/os.out"
  echo "--- Aspen host (tail)"; tail -20 "$scratch/aspen-host.out" 2>/dev/null || true
  exit 1
}

# --- The Aspen system: one host, the bootstrap pool replicated 3 ways (2 to read, 3 to write), and a pool for shards
cd "$scratch"
"$aspen_cli" bootstrap "$scratch/aspen-host" aspen-host 127.0.0.1 replication 2 3 3 \
  --data-port "$aspen_data" --http-port "$aspen_http" --store-transfer-port "$aspen_transfer" \
  --output-client-config "$scratch/aspen-client.yaml" > "$scratch/aspen-bootstrap.out" 2>&1 \
  || { cat "$scratch/aspen-bootstrap.out"; fail "aspen bootstrap"; }
setsid "$aspen_cli" host "$scratch/aspen-host" > "$scratch/aspen-host.out" 2>&1 &
aspen_pid=$!
up=0
for _ in $(seq 1 60); do
  if curl -s --max-time 2 -o /dev/null "127.0.0.1:$aspen_http/bootstrap"; then up=1; break; fi
  kill -0 "$aspen_pid" 2>/dev/null || break
  sleep 1
done
[ "$up" -eq 1 ] || fail "the Aspen host did not come up"
"$aspen_cli" create-pool "$scratch/aspen-client.yaml" shards replication 3 2 3 bootstrap > "$scratch/pool.out" 2>&1 \
  || { cat "$scratch/pool.out"; fail "aspen create-pool"; }
pool="$(sed -n 's/.*New Pool Created: \([0-9a-f-]*\).*/\1/p' "$scratch/pool.out" | head -1)"
[ -n "$pool" ] || { cat "$scratch/pool.out"; fail "no pool id in create-pool's output"; }
echo "Aspen system up; shard pool $pool"

# --- The node: the client config in its config directory (OpenSearch lets plugins read it), both allocators the pool
cp -r "$dist" "$scratch/os"
home="$scratch/os"
"$home/bin/opensearch-plugin" install --batch "file://$zip" > /dev/null
cp "$scratch/aspen-client.yaml" "$home/config/aspen-client.yaml"
"$home/bin/opensearch" -Ediscovery.type=single-node -Ehttp.port=$port -Etransport.port=$transport \
  -Ecluster.name=check-plugin-aspen -Enode.name=check-node \
  -Easpen.client.config=aspen-client.yaml \
  -Easpen.index.metadata_allocator="pool:$pool" -Easpen.index.content_allocator="pool:$pool" \
  > "$scratch/os.out" 2>&1 &
os_pid=$!
h="127.0.0.1:$port"
up=0
for _ in $(seq 1 120); do
  kill -0 "$os_pid" 2>/dev/null || break
  if curl -s --max-time 5 "$h/_cluster/health" | grep -q "\"cluster_name\":\"check-plugin-aspen\""; then up=1; break; fi
  sleep 1
done
[ "$up" -eq 1 ] || fail "node did not come up"

json=(-H 'Content-Type: application/json')
curl -s --max-time 120 -XPUT "$h/aspen-check" "${json[@]}" \
  -d '{"settings":{"index.aspen.enabled":true,"number_of_shards":2,"number_of_replicas":0}}' > "$scratch/create.out"
grep -q '"acknowledged":true' "$scratch/create.out" || { cat "$scratch/create.out"; fail "index creation"; }
curl -s --max-time 100 "$h/_cluster/health/aspen-check?wait_for_status=green&timeout=90s" | grep -q '"status":"green"' \
  || fail "the index did not go green"
curl -s "$h/aspen-check/_settings?filter_path=**.store.type" | grep -q '"type":"aspen"' || fail "store type is not aspen"
uuid="$(curl -s "$h/aspen-check/_settings?filter_path=**.index.uuid" | sed -n 's/.*"uuid":"\([^"]*\)".*/\1/p')"
# Every later check matches on it: an empty one would pass them vacuously
[ -n "$uuid" ] || fail "no index UUID in the index's settings"
curl -s --max-time 60 -XPUT "$h/aspen-check/_doc/1?refresh=true" "${json[@]}" -d '{"msg":"hello aspen"}' \
  | grep -q '"result":"created"' || fail "indexing"
curl -s --max-time 60 "$h/aspen-check/_search?q=msg:aspen" | grep -q '"total":{"value":1,' || fail "search"
# The shard's Lucene index and translog are in Aspen: nothing but OpenSearch's _state under the shard paths
if find "$home/data" -path "*/indices/$uuid/*" \( -name index -o -name translog \) | grep -q .; then
  fail "a local index or translog directory exists under the shard path"
fi
echo "Indexed and searched a document in index $uuid"

# Native libraries, while the node runs: Netty extracts each to its temp directory and loads it from there
maps="$(grep -o '[^ /]*\.so' "/proc/$(pgrep -f "$home/jdk/bin/java" | head -1)/maps" 2>/dev/null | sort -u || true)"
echo "$maps" | grep -q "netty_quiche" || fail "Netty's QUIC native library (quiche) is not loaded"
for lib in netty_transport_native_epoll zstd-jni; do
  if echo "$maps" | grep -q "$lib"; then echo "native library loaded: $lib"; else echo "native library NOT loaded: $lib"; fi
done

log="$home/logs/check-plugin-aspen.log"
curl -s --max-time 60 -XDELETE "$h/aspen-check" | grep -q '"acknowledged":true' || fail "index deletion"
# The cluster manager records the index in aspen_deletions (shown by the cluster state API), deletes the shards' Aspen
# indexes, logs so, then removes the entry. A deletion can finish between two polls, so seeing the cleaner's log line
# first also counts as the entry having been there
# Whether aspen_deletions lists the index (no pipe into grep -q: under pipefail, curl's SIGPIPE would fail a match)
pending() { [[ "$(curl -s "$h/_cluster/state/metadata?filter_path=metadata.aspen_deletions")" == *"\"$uuid\""* ]]; }
deleted_line="deleted the Aspen indexes of index \[$uuid\]"
seen=0
for _ in $(seq 1 150); do
  if pending; then seen=1; break; fi
  if grep -q "$deleted_line" "$log"; then seen=2; break; fi
  sleep 0.2
done
case "$seen" in
  1) echo "aspen_deletions lists index $uuid" ;;
  2) echo "aspen_deletions entry of index $uuid not observed: its deletion finished between two polls" ;;
  *) fail "the deleted index never appeared in aspen_deletions" ;;
esac
gone=0
for _ in $(seq 1 60); do
  if ! pending; then gone=1; break; fi
  sleep 1
done
[ "$gone" -eq 1 ] || fail "the deleted index's aspen_deletions entry did not go"
grep -q "$deleted_line" "$log" || fail "no \"deleted the Aspen indexes of index [$uuid]\" in the node log"
echo "The cluster manager deleted the Aspen indexes of index $uuid"

if grep -q "Denied\|SecurityException" "$log" "$scratch/os.out"; then
  grep -h "Denied\|SecurityException" "$log" "$scratch/os.out" | head -20
  fail "the security policy denied something the plugin did"
fi
if grep -q "Cannot connect to the Aspen system" "$log"; then fail "the node could not connect to Aspen"; fi
echo "OK: the plugin ran against a real Aspen system"
