# lucene-aspen-opensearch

An OpenSearch plugin that stores each shard's Lucene index and translog in [Aspen](https://github.com/aspen-ddp/aspen),
a distributed transactional object store, through the lucene-aspen library. Shards keep no Lucene or translog files on
local disk, and acknowledged writes survive the loss of every node.

**Status:** the translog and the store plugin are implemented and tested: an `index.aspen.enabled` index gets an
Aspen index per shard, restarted nodes recover their shards from Aspen, and the cluster manager deletes the Aspen
indexes of deleted indices. Replicas read the primary's index in place, copying nothing, a replica is promoted when
its primary's node fails, and shards relocate as a copy-free hand-off. [The design document](docs/Design.md) describes what is built, its settings,
operational requirements and known limitations, and marks what is planned; [Todo.txt](Todo.txt) lists the remaining
work in priority order.

## Building

The plugin targets a fork of OpenSearch, `aspen-ddp/OpenSearch` (branch `lucene-on-aspen`, 3.11.0-SNAPSHOT, Lucene
10.6.1), and builds against locally published jars:

1. `sbt publishLocal` in `../aspen`, then in `../lucene-aspen`
2. `./gradlew publishToMavenLocal localDistro` in `../OpenSearch`, with `JAVA_HOME` a JDK 21
3. Here: `sbt test` runs the tests against an in-memory Aspen system; `sbt pluginZip` builds
   `target/lucene-aspen-opensearch-<version>.zip`

`scripts/check-plugin-loads.sh ../OpenSearch` checks the zip loads into the fork's distribution, and
`scripts/check-plugin-aspen.sh ../OpenSearch ../aspen` runs it against a real one-host Aspen system. See `CLAUDE.md`
and `docs/Design.md` for details.
