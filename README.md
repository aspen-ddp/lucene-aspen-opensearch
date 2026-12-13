# lucene-aspen-opensearch

An OpenSearch plugin that stores each shard's Lucene index and translog in [Aspen](https://github.com/aspen-ddp/aspen),
a distributed transactional object store, through the lucene-aspen library. Shards keep nothing on local disk: replicas
read the primary's index in place instead of copying it, acknowledged writes survive the loss of every node, and any
node can take over a shard by opening it.

**Status:** designed, not built. [The design document](docs/Design.md) explains the approach and what is planned;
[Todo.txt](Todo.txt) lists the work in priority order.

## Building

Not set up yet. It will need lucene-aspen published locally (`sbt publishLocal` in `../lucene-aspen`, which in turn
needs Aspen published locally) and OpenSearch 3.10.1.
