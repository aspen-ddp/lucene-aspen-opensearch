#!/usr/bin/env bash
# Runs the plugin against a real Aspen system: bootstraps a one-host Aspen system from an Aspen checkout, creates a
# pool for shard indexes, installs the plugin zip into two copies of a local OpenSearch distribution, starts two nodes
# connected to Aspen (a warm cluster manager and a hot data node), creates an index.aspen.enabled index with one
# replica, indexes documents and searches them on the primaries and on the replicas (which read the primaries' Aspen
# indexes in place), checks that the hot node mirrors each shard copy it holds under the shard's folder and the warm
# node mirrors nothing, snapshots the index into a file system repository and restores it under a new name (searched
# on its primaries and replicas, then deleted), deletes the index and checks that the cluster manager
# deleted its Aspen indexes (aspen_deletions and the cleaner's log line), and checks that the plugin's security policy
# denied nothing and that Netty's native libraries loaded.
# Everything lives in a scratch directory under $TMPDIR (or /tmp), removed on exit; every process is stopped on exit.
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
# The most recently built distribution: localDistro's, or the linux tar's install, whose server jar is newer (the other
# may be left over from an older build of the fork)
dist="$(ls -t "$os"/build/distribution/local/opensearch-*/lib/opensearch-[0-9]*.jar \
  "$os"/distribution/archives/linux-tar/build/install/opensearch-*/lib/opensearch-[0-9]*.jar 2>/dev/null \
  | head -1 | sed 's:/lib/[^/]*$::' || true)"
[ -n "$dist" ] || { echo "no local distribution in $os: run ./gradlew localDistro there" >&2; exit 2; }

# Fixed ports, apart from check-plugin-loads.sh's and Aspen's defaults (4750-4752), checked free first: an Aspen host
# or a node already on them is someone else's, and is neither stopped nor reused
port=19210         # the cluster manager node (also a data node)
transport=19310
port2=19211        # the second node, data only
transport2=19311
aspen_data=47750   # UDP (QUIC)
aspen_http=47751
aspen_transfer=47752
for p in "$port" "$transport" "$port2" "$transport2" "$aspen_http" "$aspen_transfer"; do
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
os2_pid=""
stop() { # pid: TERM, then KILL after 30 s (a node stops slowly while shards wait on Aspen)
  kill "$1" 2>/dev/null || return 0
  for _ in $(seq 1 30); do kill -0 "$1" 2>/dev/null || return 0; sleep 1; done
  kill -9 "$1" 2>/dev/null || true
}
cleanup() {
  # Both nodes at once; wait for that stop only (a bare wait would also wait for the Aspen host, killed below)
  local stopping=""
  if [ -n "$os2_pid" ]; then stop "$os2_pid" & stopping=$!; fi
  if [ -n "$os_pid" ]; then stop "$os_pid"; fi
  if [ -n "$stopping" ]; then wait "$stopping" || true; fi
  # The host was started in its own session: its process group holds the launcher and its JVM. Aspen is crash-only
  if [ -n "$aspen_pid" ]; then kill -9 -- "-$aspen_pid" 2>/dev/null || true; fi
  rm -rf "$scratch"
}
trap cleanup EXIT

fail() {
  echo "FAIL: $*"
  echo "--- node log (tail)"; tail -40 "$scratch/os/logs/check-plugin-aspen.log" 2>/dev/null || tail -40 "$scratch/os.out"
  echo "--- second node log (tail)"
  tail -20 "$scratch/os2/logs/check-plugin-aspen.log" 2>/dev/null || tail -20 "$scratch/os2.out" 2>/dev/null || true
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

# --- The nodes: each its own copy of the distribution, with the client config in its config directory (OpenSearch lets
# plugins read it) and both allocators the pool. The first is the cluster manager; both hold shards. path.repo is one
# shared directory, for the snapshot below
cp -r "$dist" "$scratch/os"
"$scratch/os/bin/opensearch-plugin" install --batch "file://$zip" > /dev/null
cp "$scratch/aspen-client.yaml" "$scratch/os/config/aspen-client.yaml"
cp -r "$scratch/os" "$scratch/os2"
mkdir -p "$scratch/repo"
start_node() { # home name http-port transport-port extra-settings...
  local node_home="$1" name="$2" http="$3" tp="$4"
  shift 4
  "$node_home/bin/opensearch" -Ehttp.port="$http" -Etransport.port="$tp" \
    -Ecluster.name=check-plugin-aspen -Enode.name="$name" \
    -Ediscovery.seed_hosts="127.0.0.1:$transport,127.0.0.1:$transport2" \
    -Ecluster.initial_cluster_manager_nodes=check-node -Epath.repo="$scratch/repo" \
    -Easpen.client.config=aspen-client.yaml \
    -Easpen.index.metadata_allocator="pool:$pool" -Easpen.index.content_allocator="pool:$pool" "$@"
}
home="$scratch/os"
start_node "$home" check-node "$port" "$transport" > "$scratch/os.out" 2>&1 &
os_pid=$!
# The data node has its own block cache with a disk tier under its data path (aspen.cache.*), and is a hot node: it
# mirrors each shard copy it holds (aspen.node.tier). The first node is warm, the default
start_node "$scratch/os2" check-node-2 "$port2" "$transport2" -Enode.roles=data -Easpen.cache.memory_size=32mb \
  -Easpen.cache.disk_size=64mb -Easpen.node.tier=hot > "$scratch/os2.out" 2>&1 &
os2_pid=$!
h="127.0.0.1:$port"
up=0
for _ in $(seq 1 120); do
  kill -0 "$os_pid" 2>/dev/null || break
  kill -0 "$os2_pid" 2>/dev/null || break
  if curl -s --max-time 5 "$h/_cluster/health" | grep -q '"number_of_nodes":2,'; then up=1; break; fi
  sleep 1
done
[ "$up" -eq 1 ] || fail "the two nodes did not form a cluster"
echo "Two nodes up"

json=(-H 'Content-Type: application/json')
curl -s --max-time 120 -XPUT "$h/aspen-check" "${json[@]}" \
  -d '{"settings":{"index.aspen.enabled":true,"number_of_shards":2,"number_of_replicas":1}}' > "$scratch/create.out"
grep -q '"acknowledged":true' "$scratch/create.out" || { cat "$scratch/create.out"; fail "index creation"; }
curl -s --max-time 100 "$h/_cluster/health/aspen-check?wait_for_status=green&timeout=90s" | grep -q '"status":"green"' \
  || fail "the index did not go green (a primary and a replica of each shard, on the two nodes)"
curl -s "$h/aspen-check/_settings?filter_path=**.store.type" | grep -q '"type":"aspen"' || fail "store type is not aspen"
curl -s "$h/aspen-check/_settings?filter_path=**.replication.type" | grep -q '"type":"SHARED_STORE"' \
  || fail "replication type is not SHARED_STORE"
uuid="$(curl -s "$h/aspen-check/_settings?filter_path=**.index.uuid" | sed -n 's/.*"uuid":"\([^"]*\)".*/\1/p')"
# Every later check matches on it: an empty one would pass them vacuously
[ -n "$uuid" ] || fail "no index UUID in the index's settings"
curl -s --max-time 60 -XPUT "$h/aspen-check/_doc/1?refresh=true" "${json[@]}" -d '{"msg":"hello aspen"}' \
  | grep -q '"result":"created"' || fail "indexing"
curl -s --max-time 60 "$h/aspen-check/_search?q=msg:aspen&preference=_primary" | grep -q '"total":{"value":1,' \
  || fail "search"
# More documents, one bulk request refreshed on the primaries; replicas see them at their next poll of Aspen (the
# refresh interval, 1 s)
docs=20
bulk=""
for i in $(seq 2 $((docs + 1))); do bulk+='{"index":{"_id":"'"$i"'"}}'$'\n''{"msg":"bulk aspen '"$i"'"}'$'\n'; done
curl -s --max-time 60 -XPOST "$h/aspen-check/_bulk?refresh=true" -H 'Content-Type: application/x-ndjson' \
  --data-binary "$bulk" | grep -q '"errors":false' || fail "bulk indexing"
expected=$((docs + 1))
count() { # preference [index]: the hit count of a match-all search on those copies
  curl -s --max-time 30 "$h/${2:-aspen-check}/_search?size=0&preference=$1" | sed -n 's/.*"total":{"value":\([0-9]*\),.*/\1/p'
}
on_primary="$(count _primary)"
[ "$on_primary" = "$expected" ] || fail "the primaries found $on_primary documents, not $expected"
on_replica=""
polls=0
for _ in $(seq 1 50); do
  on_replica="$(count _replica)"
  [ "$on_replica" = "$expected" ] && break
  polls=$((polls + 1))
  sleep 0.2
done
[ "$on_replica" = "$expected" ] || fail "the replicas found $on_replica documents, not the primaries' $expected"
echo "The replicas caught up after $polls polls of 0.2 s"
# Each shard's replica is on the other node than its primary (the same-shard rule)
curl -s "$h/_cat/shards/aspen-check?h=shard,prirep,state,node" | sort > "$scratch/shards.out"
grep -c STARTED "$scratch/shards.out" | grep -qx 4 || { cat "$scratch/shards.out"; fail "not four started copies"; }
echo "Primaries and replicas both found $expected documents:"
sed 's/^/  /' "$scratch/shards.out"
# The shard's Lucene index and translog are in Aspen: nothing but OpenSearch's _state under the shard paths, on
# either node
if find "$home/data" "$scratch/os2/data" -path "*/indices/$uuid/*" \( -name index -o -name translog \) | grep -q .; then
  fail "a local index or translog directory exists under a shard path"
fi
echo "Indexed and searched documents in index $uuid"

# The hot node mirrors each of its two shard copies under the shard's folder (<shard path>/aspen-mirror/<index
# registry UUID>/), downloading in the background: written under path.data, with no policy grant. Downloaded files are
# named by file id; mirror.lock, manifest and temporary files do not count. The warm node mirrors nothing
mirror_files() { # shard folder: the downloaded files of its mirror
  find "$1/aspen-mirror" -mindepth 2 -type f ! -name mirror.lock ! -name manifest ! -name '*.tmp' 2>/dev/null || true
}
mirrored=0
for _ in $(seq 1 150); do
  mirrored=0
  for s in 0 1; do
    if [ -n "$(mirror_files "$scratch/os2/data/nodes/0/indices/$uuid/$s")" ]; then mirrored=$((mirrored + 1)); fi
  done
  [ "$mirrored" -eq 2 ] && break
  sleep 0.2
done
[ "$mirrored" -eq 2 ] || fail "the hot node mirrors $mirrored of its 2 shard copies (no files under aspen-mirror)"
[ -z "$(find "$home/data" -name 'aspen-mirror*' 2>/dev/null)" ] || fail "the warm node has a mirror folder"
echo "The hot node mirrors both shards: $(mirror_files "$scratch/os2/data/nodes/0/indices/$uuid/0" | wc -l) and" \
  "$(mirror_files "$scratch/os2/data/nodes/0/indices/$uuid/1" | wc -l) local files; the warm node none"

# The data node's disk tier gets block files from its shard copies' reads: allowed under path.data with no policy
# grant. Disk writes are asynchronous, so poll
curl -s --max-time 30 "$h/aspen-check/_search?q=msg:aspen&preference=_replica" > /dev/null
curl -s --max-time 30 "$h/aspen-check/_search?q=msg:aspen&preference=_primary" > /dev/null
tier="$scratch/os2/data/nodes/0/aspen-cache"
cached=0
for _ in $(seq 1 50); do
  if [ -d "$tier/blocks" ] && find "$tier/blocks" -type f | grep -q .; then cached=1; break; fi
  sleep 0.2
done
[ "$cached" -eq 1 ] || fail "the data node's disk tier ($tier) holds no block files"
[ ! -e "$home/data/nodes/0/aspen-cache" ] || fail "the node without cache settings has a disk tier"
echo "The data node's disk tier holds $(find "$tier/blocks" -type f | wc -l) block files"

# A snapshot reads the primaries' commits from Aspen through OpenSearch's own snapshot code
curl -s --max-time 30 -XPUT "$h/_snapshot/check-repo" "${json[@]}" \
  -d '{"type":"fs","settings":{"location":"'"$scratch/repo"'"}}' | grep -q '"acknowledged":true' \
  || fail "registering the snapshot repository"
curl -s --max-time 120 -XPUT "$h/_snapshot/check-repo/snap-1?wait_for_completion=true" "${json[@]}" \
  -d '{"indices":"aspen-check"}' > "$scratch/snapshot.out"
grep -q '"state":"SUCCESS"' "$scratch/snapshot.out" || { cat "$scratch/snapshot.out"; fail "snapshot"; }
grep -q '"failed":0' "$scratch/snapshot.out" || { cat "$scratch/snapshot.out"; fail "snapshot had failed shards"; }
echo "Snapshot of index $uuid succeeded"

# Restoring it under a new name gives a new Aspen index per shard, written by OpenSearch's snapshot recovery through
# the store's AspenDirectory, then served copy-free by a primary and a replica like any Aspen index
curl -s --max-time 120 -XPOST "$h/_snapshot/check-repo/snap-1/_restore?wait_for_completion=true" "${json[@]}" \
  -d '{"indices":"aspen-check","rename_pattern":"aspen-check","rename_replacement":"aspen-restored"}' \
  > "$scratch/restore.out"
grep -q '"failed":0' "$scratch/restore.out" || { cat "$scratch/restore.out"; fail "restore"; }
curl -s --max-time 100 "$h/_cluster/health/aspen-restored?wait_for_status=green&timeout=90s" | grep -q '"status":"green"' \
  || fail "the restored index did not go green"
curl -s "$h/aspen-restored/_settings?filter_path=**.store.type" | grep -q '"type":"aspen"' \
  || fail "the restored index's store type is not aspen"
curl -s "$h/aspen-restored/_settings?filter_path=**.replication.type" | grep -q '"type":"SHARED_STORE"' \
  || fail "the restored index's replication type is not SHARED_STORE"
ruuid="$(curl -s "$h/aspen-restored/_settings?filter_path=**.index.uuid" | sed -n 's/.*"uuid":"\([^"]*\)".*/\1/p')"
[ -n "$ruuid" ] || fail "no index UUID in the restored index's settings"
restored_primary="$(count _primary aspen-restored)"
[ "$restored_primary" = "$expected" ] || fail "the restored primaries found $restored_primary documents, not $expected"
restored_replica=""
for _ in $(seq 1 50); do
  restored_replica="$(count _replica aspen-restored)"
  [ "$restored_replica" = "$expected" ] && break
  sleep 0.2
done
[ "$restored_replica" = "$expected" ] \
  || fail "the restored replicas found $restored_replica documents, not $expected"
curl -s --max-time 60 "$h/aspen-restored/_search?q=msg:hello&preference=_replica" | grep -q '"total":{"value":1,' \
  || fail "a term search on the restored replicas"
if find "$home/data" "$scratch/os2/data" -path "*/indices/$ruuid/*" \( -name index -o -name translog \) | grep -q .; then
  fail "a local index or translog directory exists under a restored shard path"
fi
curl -s --max-time 60 -XPUT "$h/aspen-restored/_doc/new?refresh=true" "${json[@]}" -d '{"msg":"after restore"}' \
  | grep -q '"result":"created"' || fail "indexing into the restored index"
echo "Restored index $ruuid from the snapshot: $expected documents on its primaries and replicas, and writeable"
curl -s --max-time 60 -XDELETE "$h/aspen-restored" | grep -q '"acknowledged":true' || fail "restored index deletion"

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
restored_deleted=0
for _ in $(seq 1 60); do
  if grep -q "deleted the Aspen indexes of index \[$ruuid\]" "$log"; then restored_deleted=1; break; fi
  sleep 1
done
[ "$restored_deleted" -eq 1 ] || fail "the cluster manager did not delete the restored index's Aspen indexes"
echo "The cluster manager deleted the Aspen indexes of the restored index $ruuid"

logs=("$log" "$scratch/os.out" "$scratch/os2/logs/check-plugin-aspen.log" "$scratch/os2.out")
if grep -q "Denied\|SecurityException" "${logs[@]}"; then
  grep -h "Denied\|SecurityException" "${logs[@]}" | head -20
  fail "the security policy denied something the plugin did"
fi
if grep -q "Cannot connect to the Aspen system" "${logs[@]}"; then fail "a node could not connect to Aspen"; fi
echo "OK: the plugin ran against a real Aspen system"
