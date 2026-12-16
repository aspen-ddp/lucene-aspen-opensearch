# lucene-aspen-opensearch

An OpenSearch plugin that stores each shard's Lucene index and translog in [Aspen](https://github.com/aspen-ddp/aspen),
a distributed transactional object store, through the [lucene-aspen](../lucene-aspen) library. Each shard's data
exists once, in Aspen, which erasure codes or replicates it across its own disks, hosts and sites. OpenSearch nodes
are the compute that indexes and searches it: every copy of a shard (the primary, its replicas, a relocation target)
opens that one index in place. A node's local disk holds, at most, a cache. Acknowledged writes survive the loss of
every OpenSearch node.

**Status:** implemented and tested on an in-process cluster over an in-memory Aspen system, and run against a real
Aspen system:
- the translog;
- the store plugin;
- copy-free replicas, promotion and relocation;
- writer failover in seconds;
- a lost primary allocated on any node;
- node-level caches and warming;
- hot and warm tiers.

It runs on a [fork of OpenSearch](https://github.com/aspen-ddp/OpenSearch/tree/lucene-on-aspen) whose
changes are written as general extension points, meant to be proposed upstream;
[the fork's design guide](docs/OpenSearchForkDesign.md) explains each of them, and why, for reviewers.
[The design document for this plugin](docs/Design.md) describes what is built, its settings, operational 
requirements and known limitations. Below, anything not built yet says so.

## Why this exists

### How OpenSearch deployments are protected today

In stock OpenSearch a shard's data lives on the local disks of the nodes that serve it. A production deployment
builds its protection against data loss, and its scale and availability, out of full copies on those disks:

- **Replicas, for durability and availability.** Each replica is a full copy of its shard on another node, kept in
  step by re-indexing every operation (document replication) or by copying each refresh's new segment files (segment
  replication). One or two replicas are usual in production: two or three full copies of everything.
- **Allocation awareness, for zones and racks.** To survive the loss of an availability zone, copies are spread by
  `cluster.routing.allocation.awareness.attributes`, which takes a full copy per zone: across three zones, two
  replicas.
- **RAID, or not, under the copies.** A node's disks are either striped (RAID 0, or several data paths) for speed,
  so one failed drive loses the node's shards and every one of them is rebuilt by copying from other nodes, or mirrored
  (RAID 1 or 10), which doubles the raw capacity again: two replicas on RAID 10 store each byte six times.
- **A quorum of cluster managers.** Three dedicated cluster-manager nodes, usually one per zone, so the cluster state
  survives a failure without splitting.
- **Headroom on every disk.** Disk-based allocation stops placing shards on a node at the low watermark (85% by
  default) and moves shards off it at the high watermark (90%). At the flood stage (95%) it blocks writes to every
  index with a shard on the node, until the block is cleared. A full disk is an outage, so every node keeps room for
  the shards it may have to take in.
- **Snapshots, for everything else.** Replicas share every mistake, so backups go to a snapshot repository, usually
  an object store.

So most of what a cluster does besides indexing and searching is moving bytes between nodes:
- a lost replica is rebuilt by copying the whole shard;
- a relocation copies the whole shard to its target;
- draining a node or rebalancing copies every shard it moves;
- adding search capacity means adding full copies.

Each node's hardware is sized, and protected, for the copies it holds.

Remote-backed storage (segment replication over a remote segment and translog store, usually S3) makes the object
store the source of truth, so acknowledged writes survive the loss of every node. But it is chosen when the cluster is
bootstrapped, each node still keeps local copies of the segments it serves, and replicas still copy them. And object
stores take whole objects: a segment file is uploaded once it is complete, and the translog as a series of files.

### What Aspen changes

[Aspen](https://github.com/aspen-ddp/aspen) is a distributed transactional object store. Its storage pools replicate
or erasure-code their objects across Aspen's own hosts, and the data stores that hold a pool's objects migrate between
drives, machines and data centers while the system runs. lucene-aspen builds a Lucene `Directory` on it, an
`AspenDirectory`, with these properties:
- **one fenced writer, on any host.** A writer that lost `write.lock` can change nothing;
- **any number of readers on any hosts.** They see each commit, or each refresh of the writer through near-real-time
  checkpoints, without the writer committing;
- **a durable, fenced operation log, `AspenLog`.** The next writer replays it after a crash.

That is enough to make an OpenSearch shard a *serving role* rather than a pile of local files. Durability, redundancy
and placement become properties of the storage layer, set once for its pools, instead of something each OpenSearch
node provides with its own disks and copies of the data. Recovering, promoting, relocating or adding a copy of a shard
is a matter of opening it, not copying it. Compute and storage scale separately: OpenSearch nodes for indexing and
search, Aspen hosts and pools for capacity and durability.

## What it offers an OpenSearch deployment

### Less disk for the same failure tolerance

Each Aspen pool either replicates its objects or erasure codes them (Reed-Solomon): an object is cut into `k` data
slices plus parity slices, `width` in all, and any `k` of them restore it. Durability no longer comes from full copies,
so the raw capacity needed to tolerate the same failures falls sharply. For 1 TB of index:

| Layout | Raw capacity | Survives the loss of |
|---|---|---|
| Stock, two replicas, striped disks | 3 TB, plus watermark headroom on every node | any 2 nodes |
| Stock, two replicas, RAID 10 | 6 TB, plus headroom | any 2 nodes, and one drive per mirror |
| Aspen pool, erasure coded, width 6, `k` 4 | 1.5 TB | any 2 of its 6 stores |
| Aspen pool, erasure coded, width 16, `k` 10 | 1.6 TB | any 6 of its 16 stores |

(The Aspen rows count an object written to all of its stores; Aspen's [IDA guide](../aspen/docs/IDA.md) explains how
write thresholds trade write availability against the margin of a freshly written object, which Aspen repairs on its
own.) Replicas add none of this cost: they add search capacity and a standby, and on warm nodes take no disk at all.
Hot nodes add a local cache of their shards, by choice (below).

**Erasure coding with random access.** Erasure-coded storage is usually write-once: an object is encoded whole, so it
cannot be appended to or partly rewritten, which is why object stores take segment files whole and a translog as a
series of files. Aspen's `RandomAccessReedSolomon` pools lay each object across its slices in small rows, so an
erasure-coded object can be appended to, read by byte range and partly overwritten, each store receiving only the
bytes of its slice that change. lucene-aspen relies on it (its content pool must be `RandomAccessReedSolomon` or
replicated): Lucene files are appended to Aspen as they are written, a search reads only the blocks it needs, and each
translog sync is a small append to an erasure-coded log. Metadata and content can live in different pools, so a
shard's small, hot metadata can be replicated while its bulk content is erasure coded.

### No RAID on OpenSearch nodes

Redundancy is Aspen's, so an OpenSearch node needs no RAID, and no copies of its own:
- **A warm node holds nothing a shard needs.** Its disk holds each shard's small `_state` and, optionally, a bounded
  block cache. A failed drive costs the node its serving role and its cache, never data: OpenSearch removes a node
  whose data path fails, and every shard it served is opened again on other nodes at once, without copying (a lost
  primary too, where stock OpenSearch with no replica would wait for the node).
- **A hot node's local copy is a cache.** It is never read by recovery and never needed. After a drive failure the
  node can be restarted as a warm node (`aspen.node.tier: warm`) on whatever disk it has left, serving its shards
  remotely through the block cache until the drive is replaced; restarted as hot, it downloads its shards' local
  copies again in the background, serving all along. (Switching a running hot node to remote reads on a local disk
  error, without a restart, is not built.)
- **Aspen's own drives need no RAID either.** Aspen spreads each pool's slices across drives and hosts, and rebuilds
  a lost store elsewhere while the system runs.

### Full local copies are an option, not a requirement

In stock OpenSearch every copy of a shard is a full local copy, even under remote-backed storage. Here a local copy is
a performance choice, made per node:

| Mode | How | Local disk per shard | Reads |
|---|---|---|---|
| Remote only | A warm node (the default) with no disk cache | none | from Aspen, through an off-heap block cache in memory (`aspen.cache.memory_size`) |
| Remote plus a cache | A warm node with a disk tier (`aspen.cache.disk_size`) | a bounded share of the node's cache | the working set from local disk, the rest from Aspen; the cache survives restarts |
| Remote, then local | A hot node (`aspen.node.tier: hot`) | the shard's full size | serves at once, reading from Aspen what is not yet local while a full copy downloads, then from local files as they arrive |
| Local first | A hot node with `aspen.mirror.serve_first: false` | the shard's full size | a new replica or relocation target waits for its local copy, within limits, before it serves |

Every mode reads the same index, so indices move between modes by OpenSearch's own allocation filters (or ISM's
`allocation` action), as copy-free relocations. New segments are warmed into the cache before searches see them.

### Running out of local disk degrades performance; it does not fail

Aspen shards never fill a node's disk. A warm node's shards take no local disk beyond its bounded cache, and are not
charged against the disk watermarks. A hot node's copies stop downloading at the cluster's high disk watermark, and
the files they could not download are read from Aspen: searches get slower, but nothing fails, and replicas keep
showing new writes. Once space frees up, the copies become local on their own. A node past its low watermark still
takes no new shards, and if something else fills the disk, OpenSearch's flood-stage block still applies to the node's
indices.

### One writer per shard, enforced by the storage

Stock OpenSearch prevents a split cluster by cluster-manager quorums, and fences a stale primary through its
replicas, which reject operations from an old primary term. Data safety still rests on every in-sync copy agreeing,
and on resynchronising copies after a failover.

Here there is one copy and the storage fences it. A shard's `write.lock` token is its primary term: a copy that
becomes primary takes the lock at once if its term is higher, and from then on the old primary cannot commit, publish
a refresh or append to the translog. It fails at its next write, however long it was partitioned or paused. Two
writers can never both change a shard, and there are no diverging copies to reconcile after a failover. A cluster
manager quorum is still needed for OpenSearch's cluster state, and an isolated node may serve stale searches until it
learns it lost its shards, as in stock OpenSearch; but a split never forks the data.

### Durability, failover and moves without copying

- **Durability without replicas.** With `index.translog.durability: request` (the default), each acknowledged write
  is a fenced append to the shard's `AspenLog`, as durable as the Aspen pools it is stored in. Losing every
  OpenSearch node loses no acknowledged write.
- **Replicas are for search capacity and failover.** A replica opens the primary's index read-only and serves
  searches from it. It holds no data, receives no operations and copies no files. Replicas are off the write path: a
  write is acknowledged by the primary alone, so a slow replica never slows writes.
- **Failover in seconds, with no data copied.** A promoted replica takes `write.lock` on the index it already has
  open and replays the shared translog since the last flush. A shard with no replica gets a new primary on any other
  node at once, where stock OpenSearch would wait for the lost node to return.
- **Moves without copying.** A relocation hands the writer role from source to target. Writes pause briefly at the
  hand-off and are retried, not failed. Rebalancing and draining a node with an exclude filter move no data: Aspen
  places the data itself.
- **Snapshots work as before.** OpenSearch's own snapshot code reads a shard's commits from Aspen, and a restore
  writes new Aspen indices.

### Data placed by geography

Aspen places each pool's data stores on hosts, racks and sites of the operator's choosing, and moves them while the
system runs. An erasure-coded pool whose stores span three availability zones keeps every shard readable through the
loss of a zone at about 1.5 times the data's size (width 9, `k` 6, three stores per zone), where allocation awareness
needs a full copy per zone. Any OpenSearch node in any zone can open any shard, so losing a zone loses serving
capacity, not data. The cost is latency: reads and writes reach stores in other zones.

Not built yet: lucene-aspen could place an erasure-coded copy of each index in each zone, so that searches read from
their own zone, fast and without cross-zone traffic, while writes stay fenced to one writer.

### Flexible hardware

- **Grow without re-architecting.** Start with one OpenSearch node and one Aspen host on a single machine, spread to
  a rack, then across sites. Aspen migrates a pool's stores to new drives, hosts and data centers while it runs, and
  OpenSearch nodes join and leave without copying shards.
- **Scale each side on its own.** Add OpenSearch nodes for indexing and query load, Aspen hosts and drives for
  capacity and durability. Pools can sit on different media: fast metadata, bulk content on dense disks.
- **No separate storage cluster required.** An Aspen host is an ordinary process serving the drives given to it.
  OpenSearch nodes can run Aspen hosts on their own drives, so a cluster can be its own storage, with no external
  system. Place each pool's stores so that losing one machine (both its OpenSearch node and its Aspen host) loses no
  more of a pool than it tolerates.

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
- **A fork of OpenSearch.** The plugin needs [the fork's](https://github.com/aspen-ddp/OpenSearch/tree/lucene-on-aspen)
  extension points (below, explained in [the fork's design guide](docs/OpenSearchForkDesign.md)) and runs only on a distribution
  built from its `lucene-on-aspen` branch, until those changes are upstream. Every node of the cluster runs the plugin.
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

   [docs/OpenSearchForkDesign.md](docs/OpenSearchForkDesign.md) walks through each change for reviewers: the problem it solves, why it is
   built that way, and its trade-offs, with links to the fork's commits.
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
- **OpenSearch fork.** Each extension point added to OpenSearch, and why. The long form, for reviewers of the fork,
  is [docs/OpenSearchForkDesign.md](docs/OpenSearchForkDesign.md).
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
