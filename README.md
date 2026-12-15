# lucene-aspen-opensearch

An OpenSearch plugin that stores each shard's Lucene index and translog in [Aspen](https://github.com/aspen-ddp/aspen),
a distributed transactional object store, through the [lucene-aspen](../lucene-aspen) library. Each shard's data
exists once, in Aspen. Every copy of the shard (the primary, its replicas, a relocation target) opens that one index
in place. Nodes keep no translog files and nothing a shard needs on local disk (hot nodes keep a local copy of their
shards' Lucene files, as a cache), and acknowledged writes survive the loss of every OpenSearch node.

**Status:** implemented and tested on an in-process cluster over an in-memory Aspen system, and run against a real
Aspen system:
- the translog;
- the store plugin;
- copy-free replicas, promotion and relocation;
- writer failover in seconds;
- a lost primary allocated on any node;
- node-level caches and warming;
- hot and warm tiers.

It runs on a fork of OpenSearch whose changes are written as general extension points, meant to be proposed upstream.
[The design document](docs/Design.md) describes what is built, its settings, operational requirements and known
limitations. [Todo.txt](Todo.txt) lists the remaining work.

## Why this exists

In stock OpenSearch a shard's data lives on the local disks of the nodes that serve it. Durability comes from
replicas: each is a full copy on another node, kept in step by re-indexing every operation (document replication)
or by copying every refresh's new segment files (segment replication). So most of what a cluster does besides
indexing and searching is moving bytes between nodes:
- a lost replica is rebuilt by copying the whole shard;
- a relocation copies the whole shard to its target;
- draining a node or rebalancing copies every shard it moves;
- adding search capacity means adding full copies.

Remote-backed storage makes the remote store the source of truth, but each node still keeps local copies of the
segments it serves, and replicas still copy them.

lucene-aspen takes another approach. Lucene files are immutable once written, so a `Directory` needs only appends,
byte-range reads and atomic metadata changes. Aspen provides all three, transactionally and redundantly, across its
own hosts. An `AspenDirectory` is a Lucene directory in Aspen with these properties:
- **one fenced writer, on any host.** A writer that lost `write.lock` can change nothing;
- **any number of readers on any hosts.** They see each commit, or each refresh of the writer through near-real-time
  checkpoints, without the writer committing;
- **a durable, fenced operation log, `AspenLog`.** The next writer replays it after a crash.

That is enough to make an OpenSearch shard a *serving role* rather than a pile of local files. Every node can open
any shard's index, so recovering, promoting, relocating or adding a copy is a matter of opening it, not copying it.
Compute and storage scale separately: OpenSearch nodes for indexing and search, Aspen hosts and pools for capacity
and durability.

## What it offers an OpenSearch deployment

- **Durability without replicas.** With `index.translog.durability: request` (the default), each acknowledged write
  is a fenced append to the shard's `AspenLog`. The data is as durable as the Aspen pools it is stored in, which are
  replicated or erasure coded. Losing every OpenSearch node loses no acknowledged write.
- **Replicas are for search capacity and failover.** A replica opens the primary's index read-only and serves
  searches from it. It holds no data, receives no operations and copies no files. Replicas are off the write path: a
  write is acknowledged by the primary alone, so a slow replica never slows writes.
- **Failover in seconds, with no data copied.** A promoted replica takes `write.lock` on the index it already has
  open and replays the shared translog since the last flush. It does not wait for the failed primary's lease. A
  shard with no replica gets a new primary on any other node at once, where stock OpenSearch would wait for the lost
  node to return.
- **Moves without copying.** A relocation hands the writer role from source to target. Writes pause briefly at the
  hand-off and are retried, not failed. Rebalancing and draining a node with an exclude filter move no data: Aspen
  places the data itself.
- **No local disk for shard data, on warm nodes.** Aspen shards on warm nodes (the default) are not charged against
  disk watermarks. A warm node's disk holds only each shard's small `_state` and, optionally, a bounded block cache.
- **Hot and warm tiers.** A hot node keeps a full local copy of each Aspen shard it hosts, read like local disk, while
  Aspen stays the source of truth. Indices move between tiers with OpenSearch's own allocation filters (or ISM's
  `allocation` action), as copy-free relocations; the hot copy downloads in the background while it serves.
- **Snapshots work as before.** OpenSearch's own snapshot code reads a shard's commits from Aspen, and a restore
  writes new Aspen indices.

### Modes

The choices that shape cost and behaviour, all with OpenSearch's own settings or the plugin's node settings:

| Choice | Options | What it changes |
|---|---|---|
| Translog durability (`index.translog.durability`) | `request` (default): each sync waits for a fenced `AspenLog` batch, shared by concurrent writes (group commit). `async`: periodic syncs | `request` keeps every acknowledged write through any crash and fences a partitioned old primary at its next write. `async` trades the writes acknowledged since the last sync for lower write latency, as in stock OpenSearch |
| Replicas (`number_of_replicas`) | 0 or more | Adds search capacity and a standby already open on the index. Durability is the same at 0 or more. With 0, a lost primary is still allocated on another node at once (`index.shared_store.allocate_lost_primary`, default `true`) |
| Read caching (`aspen.cache.memory_size`, `aspen.cache.disk_size`) | An off-heap block cache per node (256 MiB by default), with an optional disk tier under the node's data path | Every read of a block not in the cache is an Aspen range read. The disk tier keeps a bounded working set on local disk, across restarts: the counterpart of OpenSearch's warm tier. Primaries and replicas warm the segments each refresh adds before searches see them (`aspen.prewarm.*`) |
| Node tier (`aspen.node.tier`, `aspen.mirror.serve_first`, `aspen.mirror.wait_timeout`) | `warm` (default): every read of a shard goes through the block cache. `hot`: each shard copy also keeps a full local copy, a cache that recovery never needs | A hot copy serves at once, reading from Aspen what is not yet local, while its copy downloads; reads move to local files as they arrive. Disk-based allocation counts a hot copy's local bytes, and downloads stop at the high disk watermark. Give nodes the attribute your allocation filters use as well. With `aspen.mirror.serve_first: false` a new hot copy waits for its local copy, within limits (below) |
| Refresh interval (`index.refresh_interval`) | 1 s by default | The primary publishes each refresh to Aspen. Replicas poll at this interval and open the newest point, so it bounds both replica lag and each replica's polling load on Aspen |

**Serve-first off is a preference, not a guarantee.** `aspen.mirror.serve_first: false` does not mean "a hot copy
never serves until it is fully local":
- **A bounded wait.** A new replica or relocation target on a hot node waits for its local copy at most
  `aspen.mirror.wait_timeout` (20 minutes by default, about 120 GB at 100 MB/s), capped at one minute under
  `indices.recovery.recovery_activity_timeout` (30 minutes by default), past which OpenSearch fails an idle recovery.
  Raise both for a longer wait. Unbounded, a shard larger than the free disk, a download held back at the disk
  watermark or a slow Aspen system would leave a relocation or a new replica stuck for good.
- **Serve, not fail, at the limit.** Past the wait, or once the high disk watermark holds the download back, the copy
  serves anyway, reading the rest from Aspen as a warm copy does, and logs a warning naming the shard and how much is
  still remote. Failing the recovery would be retried, meet the same download and disk, and leave the shard
  unassigned (a new replica leaves the index yellow). Remote reads are always correct. Likewise, while the watermark
  holds a serving hot replica's downloads back, it shows each refresh at once, reading remotely, rather than staying
  on an old point.
- **Never on promotion or a primary's recovery.** A promoted replica, a primary recovering after a restart and a lost
  primary allocated elsewhere never wait: until they finish the shard takes no writes (a promotion) or serves nothing (a
  primary's recovery), so a wait would turn a failover of seconds into an outage. Only new replicas and relocation
  targets wait, while the existing copy keeps serving.

With serve-first off, a waiting recovery also holds a recovery slot on its node (and, for a relocation, on the
source), throttling other recoveries there, and hot replicas show each refresh only once its new files are local.

## Drawbacks compared with stock OpenSearch

- **Reads can go over the network.** A search that touches blocks not in the node's cache waits for Aspen reads.
  Indices much larger than the cache, or queries over cold parts of them, are slower than on local disk. The disk tier
  and warming soften this but do not remove it; hot nodes avoid it once their local copies are complete.
- **A tier move downloads the whole shard per hot copy.** Each copy on a hot node downloads its own full copy from
  Aspen, and needs local disk for it.
- **Each durable write costs an Aspen transaction.** Group commit amortises it under concurrent load, but a single
  client writing one document at a time waits for a full Aspen transaction (1RTT in the
  error free case) on each write.
- **Replicas lag by up to one refresh interval.** A `refresh=true` or `wait_for` write is visible on the primary when
  acknowledged, and on replicas at their next poll. Realtime get, multi get and term vectors go to the primary.
  Replication lag statistics and backpressure don't exist yet.
- **Polling load.** Each replica shard reads Aspen once per refresh interval, whether anything changed or not.
- **Failover replays the translog since the last flush.** Its time grows with what was indexed since then
  (`index.translog.flush_threshold_size`).
- **Replicas are not backups.** There is one copy of the data, so anything written to the primary, including a
  mistake, is on every replica at once. Protect data with Aspen's redundancy and OpenSearch snapshots.
- **Another system to run.** An Aspen system, reachable from every node that may host Aspen shards or be elected
  cluster manager, with host clocks kept in sync (leases assume clocks agree within 25 s).
- **A fork of OpenSearch.** The plugin needs the fork's extension points (below) and runs only on a distribution
  built from its `lucene-on-aspen` branch, until those changes are upstream. Every node of the cluster runs the
  plugin.
- **Gaps.** Shrink, split and clone are refused for Aspen indices. Upgrading to this version needs a full-cluster
  restart. [Design.md](docs/Design.md) lists the remaining known limitations.

## How it works

Four layers, each consumed by the one above it:

1. **Aspen.** Transactional objects in storage pools that replicate or erasure-code them, on Aspen's own hosts.
2. **lucene-aspen.** A general Lucene library that knows nothing of OpenSearch:
   - `AspenDirectory` (files as chunked Aspen objects, plus the off-heap block cache, and a mirror mode that keeps a
     local copy);
   - the `write.lock` fence, with leases;
   - `AspenNrtPublisher` and `AspenNrtReaderManager` for refresh-level readers on other hosts;
   - `AspenLog`;
   - `Prewarm`.
3. **The OpenSearch fork** (`aspen-ddp/OpenSearch`, branch `lucene-on-aspen`). General extension points, each
   behaving exactly as before for indices that don't use them:
   - a pluggable translog provider;
   - directory factories that declare their data remote and their store shared;
   - a replication type, `SHARED_STORE`, under which replicas receive neither operations nor segment copies;
   - copy-free peer recovery;
   - promotion and relocation on a shared index;
   - allocation rules that know no node holds the data;
   - a local size for stores whose data is remote.
4. **This plugin.** It joins the layers:
   - the store plugin: an `AspenDirectory` per shard, Aspen index `opensearch/<index UUID>/<shard>`, over one Aspen
     client per node;
   - the translog provider: an `AspenTranslogManager` over the shard's `AspenLog`;
   - the engines: `AspenPrimaryEngine`, an `InternalEngine` that publishes each refresh, and `AspenReplicaEngine`,
     read-only, over `AspenNrtReaderManager`;
   - a cluster-manager service that deletes Aspen indices with their OpenSearch index;
   - on hot nodes, a local mirror of each shard under its shard folder.

Setting `index.aspen.enabled: true` on a new index selects all of it: the `aspen` store type, the
`SHARED_STORE` replication type and the plugin's engines.

The life of a shard:

- **Write.** The primary indexes into its `IndexWriter` as `InternalEngine` always does. The translog append is a
  fenced `AspenLog` append, so under `request` durability it is acknowledged once durable in Aspen. Flushes are
  ordinary Lucene commits into the `AspenDirectory`, which trim the log.
- **Refresh.** The primary refreshes as usual, then publishes the writer's point to Aspen as a near-real-time
  checkpoint (one fenced transaction, no commit), carrying the primary term and sequence-number checkpoints.
- **Replicas.** At each refresh interval a replica checks for a newer checkpoint, opens it in place and warms its new
  segments before showing it.
- **Fencing.** The shard directory's lock token is the primary term. A copy that becomes primary takes `write.lock`
  at once if its term is higher than the holder's. From then on the old primary cannot commit, publish or append:
  it fails at its next write.
- **Promotion and relocation.** A promoted replica, or a relocation target at hand-off, takes `write.lock` on the
  directory it already has open, replays the translog above the last commit and becomes the primary.
- **Restart.** A restarted node reports its shards as remote data, and reopens and replays them from Aspen.

### Reading the design document

[docs/Design.md](docs/Design.md) is the detailed reference, kept current with the code. Its sections, in order:

- **Route B: copy-free shards.** Why this design was chosen over using Aspen as a blob store behind remote-backed
  storage, and a table mapping each OpenSearch mechanism onto its lucene-aspen counterpart.
- **A different replication model.** This README's table below, explained in full for operators.
- **OpenSearch fork.** Each extension point added to OpenSearch, and why.
- **The translog.** `AspenTranslogManager`, durability, recovery and trimming.
- **The store plugin.** Settings, the node's Aspen client, shard-to-index mapping, restarts, deletion, packaging,
  operational requirements.
- **Caches and warming.** The block cache, its disk tier and warming.
- **Copy-free replicas, promotion and relocation.** The engines, fencing by primary term, polling, failure modes.
- **Hot and warm tiers.** Hot nodes' local mirrors, serve-first and its off switch, the disk floor, local size.
- **Constraints, Key trade-offs, Open work.**

lucene-aspen's own [design document](../lucene-aspen/docs/Design.md) explains the directory, its reader modes,
leases and `AspenLog`. The dated specs in `docs/superpowers/specs/` record how each part was decided.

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
| Copies of the data | One full copy per shard copy, on each node's local disk | One copy per shard, in Aspen; nothing on a warm node's local disk, and a cache of it on a hot node's |
| `number_of_replicas` | Extra copies of the data: more durability, more search capacity | Extra search-serving copies that read the one copy in place and stand by to take over; they add no durability |
| When a write is acknowledged | After the primary and every in-sync replica have it (under segment replication, replicas write it to their translog without indexing it) | When the primary has it; replicas are off the write path. With `index.translog.durability: request`, an acknowledged write is in Aspen's durable log |
| How a replica catches up | Re-indexes each operation, or copies each refresh's new segment files | Polls Aspen at the index's refresh interval (1 s by default) and opens the primary's latest refresh; nothing is copied |
| When a `refresh=true` or `wait_for` write is visible on replicas | When acknowledged (document replication); at the replica's next segment copy (segment replication) | On the primary when acknowledged; on replicas at their next poll, up to one refresh interval later (with `index.refresh_interval: -1` nothing polls, and replicas show the same point until an explicit `_refresh`). Realtime get, multi get and term vectors go to the primary, so they always see it |
| Losing the primary's node | A replica is promoted at once; data is safe if a replica had it | A replica is promoted at once, without copying data or waiting for the failed primary's lease in Aspen; with request durability (the default) every acknowledged write is kept. With no replica, the primary is allocated on another node at once, as every node can open the data in Aspen (`index.shared_store.allocate_lost_primary: false` waits for the node instead). Such a primary follows every allocation decider and is never force-allocated: with `cluster.routing.allocation.enable` at `none` or `new_primaries` it stays red until allocation is enabled again, so restart with `primaries` |
| Losing a replica's node | The replica is rebuilt elsewhere by copying the whole shard (after `index.unassigned.node_left.delayed_timeout`, a minute by default) | Nothing to rebuild: a new replica is placed at once and opens the data in Aspen. The node-left delay does not apply, and an explicit `index.unassigned.node_left.delayed_timeout` is ignored |
| Moving a shard (reroute, allocation filters, rebalancing) | Copies the whole shard to the new node | Hands the serving role over without copying data; writes pause briefly at the handoff and are retried, not failed. Aspen places the data itself. Draining a node with an exclude filter moves no data |
| Disk watermarks | Count each shard's size against the node holding it | Aspen shards on warm nodes take no local disk and are not charged to any node; on hot nodes they are charged their local copy's bytes, and stop downloading at the high watermark. A node past its watermarks still takes no new shards. Index stats still report each shard's full size |
| Backups | Replicas protect against node loss; snapshots protect against everything else | Replicas are not backups. Aspen's own redundancy protects against node and disk loss; OpenSearch snapshots are taken and restored as before (checked against a real Aspen system) |

What an operator does differently: size replicas for search load and failover, not durability, and protect data with
Aspen's redundancy and OpenSearch snapshots.

Unchanged: shard allocation filtering and awareness, the rule that a primary and its replica never share a node,
snapshots, and the cluster health colours, which keep their definitions but mean less for the data: yellow means a
replica is unassigned, which costs search capacity and failover time, not durability; red means a shard has no
primary and serves nothing, but its data in Aspen is intact.

The mode is OpenSearch's `index.replication.type: SHARED_STORE`, selected automatically for `index.aspen.enabled`
indices; setting another replication type on them is refused. An index template may leave the replication type out
(the plugin adds it); a template that sets `SHARED_STORE` must also set `index.store.type: aspen`, or it is refused.
Indices created with `index.aspen.enabled` before copy-free replicas existed must be reindexed.
[The design document](docs/Design.md), "A different replication
model", explains each difference and the known limitations.

## Building

The plugin targets a fork of OpenSearch, `aspen-ddp/OpenSearch` (branch `lucene-on-aspen`, 3.11.0-SNAPSHOT, Lucene
10.6.1), and builds against locally published jars:

1. `sbt publishLocal` in `../aspen`, then in `../lucene-aspen`
2. `./gradlew publishToMavenLocal localDistro` in `../OpenSearch`, with `JAVA_HOME` a JDK 21
3. Here: `sbt test` runs the tests against an in-memory Aspen system; `sbt pluginZip` builds
   `target/lucene-aspen-opensearch-<version>.zip`

`scripts/check-plugin-loads.sh ../OpenSearch` checks the zip loads into the fork's distribution, and
`scripts/check-plugin-aspen.sh ../OpenSearch ../aspen` runs it on two nodes (one hot), with a replica, against a real
one-host Aspen system. See `CLAUDE.md` and `docs/Design.md` for details.
