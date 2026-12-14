# lucene-aspen-opensearch

An OpenSearch plugin that stores each shard's Lucene index and translog in [Aspen](https://github.com/aspen-ddp/aspen),
a distributed transactional object store, through the lucene-aspen library. Shards keep no Lucene or translog files on
local disk, and acknowledged writes survive the loss of every node.

**Status:** the translog, the store plugin, copy-free replicas, replica promotion and relocation are implemented and
tested. An `index.aspen.enabled` index gets an Aspen index per shard; restarted nodes recover their shards from Aspen;
replicas read the primary's index in place, copying nothing; a replica is promoted when its primary's node fails; shards
move between nodes without copying data; and the cluster manager deletes the Aspen indexes of deleted indices. Failover
still waits for the failed primary's lease to lapse (30 s by default). [The design document](docs/Design.md) describes
what is built, its settings, operational requirements and known limitations, and marks what is planned;
[Todo.txt](Todo.txt) lists the remaining work in priority order.

## How this differs from OpenSearch's replication model

**This is a departure from how OpenSearch stores and replicates shards.** In stock OpenSearch every copy of a shard
(the primary and each replica) is a full copy of its data on a node's local disk, kept in step by document replication
(each replica re-indexes every operation) or segment replication (each replica copies the primary's new segment
files). Replicas are what makes the data survive a lost node. With this plugin, an `index.aspen.enabled` index uses
**copy-free shards**: each shard's data exists once, in Aspen, which keeps it durable and redundant on its own. A
replica holds no data of its own; it opens the primary's data in Aspen and reads it in place. Settings and APIs are
OpenSearch's own, but several of them mean something different:

| | Stock OpenSearch | Copy-free shards (this plugin) |
|---|---|---|
| Copies of the data | One full copy per shard copy, on each node's local disk | One copy per shard, in Aspen; nothing on local disk |
| `number_of_replicas` | Extra copies of the data: more durability, more search capacity | Extra search-serving copies that read the one copy in place and stand by to take over; they add no durability |
| When a write is acknowledged | After the primary and every in-sync replica have it (under segment replication, replicas write it to their translog without indexing it) | When the primary has it; replicas are off the write path. With `index.translog.durability: request`, an acknowledged write is in Aspen's durable log |
| How a replica catches up | Re-indexes each operation, or copies each refresh's new segment files | Polls Aspen at the index's refresh interval (1 s by default) and opens the primary's latest refresh; nothing is copied |
| When a `refresh=true` or `wait_for` write is visible on replicas | When acknowledged (document replication); at the replica's next segment copy (segment replication) | On the primary when acknowledged; on replicas at their next poll, up to one refresh interval later (with `index.refresh_interval: -1` nothing polls, and replicas show the same point until an explicit `_refresh`). Realtime get, multi get and term vectors go to the primary, so they always see it |
| Losing the primary's node | A replica is promoted at once; data is safe if a replica had it | A replica is promoted at once, without copying data or waiting for the failed primary's lease in Aspen; with request durability (the default) every acknowledged write is kept. With no replica, the primary is allocated on another node at once, as every node can open the data in Aspen (`index.shared_store.allocate_lost_primary: false` waits for the node instead). Such a primary follows every allocation decider and is never force-allocated: with `cluster.routing.allocation.enable` at `none` or `new_primaries` it stays red until allocation is enabled again, so restart with `primaries` |
| Losing a replica's node | The replica is rebuilt elsewhere by copying the whole shard (after `index.unassigned.node_left.delayed_timeout`, a minute by default) | Nothing to rebuild: a new replica is placed at once and opens the data in Aspen. The node-left delay does not apply, and an explicit `index.unassigned.node_left.delayed_timeout` is ignored |
| Moving a shard (reroute, allocation filters, rebalancing) | Copies the whole shard to the new node | Hands the serving role over without copying data; writes pause briefly at the handoff and are retried, not failed. Aspen places the data itself. Draining a node with an exclude filter moves no data |
| Disk watermarks | Count each shard's size against the node holding it | Aspen shards take no local disk and are not charged to any node; a node past its watermarks (from other indices) still takes no new shards. Index stats still report each shard's full size |
| Backups | Replicas protect against node loss; snapshots protect against everything else | Replicas are not backups. Aspen's own redundancy protects against node and disk loss; OpenSearch snapshots are taken and restored as before (checked against a real Aspen system) |

What an operator does differently: size replicas for search load and failover, not durability, and protect data with
Aspen's redundancy and OpenSearch snapshots.

Unchanged: shard allocation filtering and awareness, the rule that a primary and its replica never share a node,
snapshots, and the cluster health colours, which keep their definitions but mean less for the data: yellow means a
replica is unassigned, which costs search capacity and failover time, not durability; red means a shard has no
primary and serves nothing, but its data in Aspen is intact.

The mode is OpenSearch's `index.replication.type: SHARED_STORE`, selected automatically for `index.aspen.enabled`
indices; setting another replication type on them is refused. An index template may leave the replication type out
(the plugin adds it); a template that sets `SHARED_STORE` must also set `index.store.type: aspen`, or it is refused. Indices created with `index.aspen.enabled` before
copy-free replicas existed must be reindexed. [The design document](docs/Design.md), "A different replication
model", explains each difference and the known limitations.

## Building

The plugin targets a fork of OpenSearch, `aspen-ddp/OpenSearch` (branch `lucene-on-aspen`, 3.11.0-SNAPSHOT, Lucene
10.6.1), and builds against locally published jars:

1. `sbt publishLocal` in `../aspen`, then in `../lucene-aspen`
2. `./gradlew publishToMavenLocal localDistro` in `../OpenSearch`, with `JAVA_HOME` a JDK 21
3. Here: `sbt test` runs the tests against an in-memory Aspen system; `sbt pluginZip` builds
   `target/lucene-aspen-opensearch-<version>.zip`

`scripts/check-plugin-loads.sh ../OpenSearch` checks the zip loads into the fork's distribution, and
`scripts/check-plugin-aspen.sh ../OpenSearch ../aspen` runs it on two nodes, with a replica, against a real
one-host Aspen system. See `CLAUDE.md` and `docs/Design.md` for details.
