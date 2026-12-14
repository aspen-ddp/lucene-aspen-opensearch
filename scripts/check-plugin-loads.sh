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
# The first `version := "..."` in build.sbt, whatever follows it on the line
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

# Fixed ports, checked free first: a node already on them (another run's, or anything else) would answer the health
# check below, or make this node fail to bind
port=19200
transport=19300
for p in "$port" "$transport"; do
  if (exec 3<>"/dev/tcp/127.0.0.1/$p") 2>/dev/null; then
    echo "FAIL: port $p is already in use: stop what listens on it and rerun" >&2
    exit 1
  fi
done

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

"$home/bin/opensearch" -Ediscovery.type=single-node -Ehttp.port=$port -Etransport.port=$transport \
  -Ecluster.name=check-plugin-loads -Enode.name=check-node > "$scratch/stdout.log" 2>&1 &
pid=$!

ok=0
for _ in $(seq 1 120); do
  if ! kill -0 "$pid" 2>/dev/null; then break; fi
  # The ports were free and this node, while alive, holds them; the cluster name is a second check that it answers
  if curl -s --max-time 5 "127.0.0.1:$port/_cluster/health" | grep -q "\"cluster_name\":\"check-plugin-loads\""; then
    ok=1
    break
  fi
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
