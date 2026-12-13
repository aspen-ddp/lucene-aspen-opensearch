#!/usr/bin/env bash
# Installs the plugin zip into a copy of a local OpenSearch distribution, starts a node and checks that the plugin
# loads: OpenSearch's "loaded plugin" line, this plugin's linkage check line, and no jar hell.
# Usage: scripts/check-plugin-loads.sh <opensearch-checkout>     (run "sbt pluginZip" first)
set -euo pipefail

if [ $# -ne 1 ]; then
  echo "usage: $0 <opensearch-checkout>" >&2
  exit 2
fi
here="$(cd "$(dirname "$0")/.." && pwd)"
os="$(cd "$1" && pwd)"
version="$(sed -n 's/^ *version *:= *"\(.*\)",$/\1/p' "$here/build.sbt" | head -1)"
zip="$here/target/lucene-aspen-opensearch-$version.zip"
[ -f "$zip" ] || { echo "no $zip: run sbt pluginZip first" >&2; exit 2; }
dist="$(ls -d "$os"/distribution/archives/linux-tar/build/install/opensearch-* 2>/dev/null | head -1 || true)"
if [ -z "$dist" ]; then
  dist="$(ls -d "$os"/build/distribution/local/opensearch-* | head -1)"
fi

scratch="$(mktemp -d)"
pid=""
cleanup() {
  if [ -n "$pid" ]; then kill "$pid" 2>/dev/null || true; wait "$pid" 2>/dev/null || true; fi
  rm -rf "$scratch"
}
trap cleanup EXIT

cp -r "$dist" "$scratch/os"
home="$scratch/os"
"$home/bin/opensearch-plugin" install --batch "file://$zip"

port=19200
"$home/bin/opensearch" -Ediscovery.type=single-node -Ehttp.port=$port -Etransport.port=19300 \
  -Ecluster.name=check-plugin-loads -Enode.name=check-node > "$scratch/stdout.log" 2>&1 &
pid=$!

ok=0
for _ in $(seq 1 120); do
  if ! kill -0 "$pid" 2>/dev/null; then break; fi
  if curl -s "localhost:$port/_cluster/health" | grep -q "\"cluster_name\":\"check-plugin-loads\""; then ok=1; break; fi
  sleep 1
done

fail=0
if [ "$ok" -ne 1 ]; then echo "FAIL: node did not come up"; fail=1; fi
cat "$home"/logs/*.log "$scratch/stdout.log" > "$scratch/all.log" 2>/dev/null || true
if grep -qi "jar hell" "$scratch/all.log"; then echo "FAIL: jar hell"; grep -i -A3 "jar hell" "$scratch/all.log" | head -20; fail=1; fi
grep -q "loaded plugin \[lucene-aspen-opensearch\]" "$scratch/all.log" || { echo "FAIL: no 'loaded plugin' line"; fail=1; }
grep -q "lucene-aspen-opensearch linkage check" "$scratch/all.log" || { echo "FAIL: no linkage check line"; fail=1; }

if [ "$fail" -ne 0 ]; then
  tail -40 "$scratch/all.log"
  exit 1
fi
grep -h "loaded plugin \[lucene-aspen-opensearch\]\|linkage check" "$scratch/all.log"
echo "OK: plugin loads"
