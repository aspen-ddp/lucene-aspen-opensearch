# lucene-aspen-opensearch Design

This document describes lucene-aspen-opensearch: an OpenSearch plugin that stores each shard's Lucene index and
translog in Aspen through lucene-aspen. It is kept up to date with the code (see `CLAUDE.md`); parts designed but not
yet built are marked **planned**. The dated specs in `docs/superpowers/specs/` record how each part was decided;
where they and this document differ, this document and the code are current.

**Status:** the translog is implemented: the fork's translog provider, `AspenEnginePlugin`, `AspenTranslogProvider`
and `AspenTranslogManager`, tested at the engine level on an in-memory Aspen system, crash and takeover included. It
was specified in `docs/superpowers/specs/2026-12-13-translog-provider-design.md`, revising
`2026-12-12-opensearch-translog-design.md`. The store plugin is implemented, as specified in
`docs/superpowers/specs/2026-12-13-store-plugin-design.md`: the `aspen` store type, the node's Aspen client, an
`AspenDirectory` per shard, restarts and index deletion, tested on an in-process cluster over an in-memory Aspen
system and run against a real one (`scripts/check-plugin-aspen.sh`). Copy-free replicas, promotion and relocation are
implemented, as specified in `docs/superpowers/specs/2026-12-14-copy-free-replicas-design.md` (see "Copy-free replicas,
promotion and relocation"), tested on the in-process cluster and run with a replica against a real Aspen system. They
make this a different replication model from OpenSearch's own, described for operators in "A different replication
model". Writer failover takes seconds, not the lease: takeovers are ordered by primary term (see "Promotion").
Caches and warming are implemented, as specified in `docs/superpowers/specs/2026-12-14-caches-and-prewarming-design.md`
(see "Caches and warming"): node settings for the block cache and its disk tier, and primaries warming new segments as
replicas do. Hot and warm tiers are implemented, as specified in `docs/superpowers/specs/2026-12-14-hot-tier-design.md`
(see "Hot and warm tiers"): a hot node keeps a local mirror of each Aspen shard it hosts, serving before it is complete
unless `aspen.mirror.serve_first` is off, and an index changes tier by a copy-free relocation; run against a real Aspen
system with a hot node.

## What it is

lucene-aspen is a library: an `AspenDirectory` that stores a Lucene index in Aspen, a distributed transactional object
store, with one fenced writer per index on any host, readers on any hosts that see each commit or each refresh of the
writer, and `AspenLog`, a durable, fenced operation log per index. It knows nothing of OpenSearch. This project is
where OpenSearch meets it: everything that depends on OpenSearch lives here, and lucene-aspen is consumed as a library
(published locally with `sbt publishLocal`). Changes lucene-aspen needs for this project are made there, as any user
of it would ask for them, when an item here needs them.

## Route B: copy-free shards

There were two ways to use Aspen under OpenSearch:

- **Route A:** Aspen as the blob repository behind OpenSearch's remote-backed storage. It fits OpenSearch as it is,
  and gets a durable translog from OpenSearch's own remote translog, but nodes keep their local copies and it uses
  little of lucene-aspen: it gains only Aspen's durability, placement and operations.
- **Route B (chosen):** an `AspenDirectory` per shard, supplied by a store plugin, with replicas reading the primary's
  index in place instead of copying it, and no local copies that anything depends on (a hot node's mirror is a cache:
  "Hot and warm tiers"). Any node can take over a shard by opening its index. It needs a translog in Aspen (OpenSearch's
  remote translog comes only with its remote segment store) and a replica mode OpenSearch does not have.

How lucene-aspen's parts map onto OpenSearch's:

| OpenSearch | Route B |
|---|---|
| local translog, or remote translog in an object store | `AspenTranslogManager` over an `AspenLog` |
| shard files on the node's disk, copied to replicas | one `AspenDirectory` per shard (the store plugin), on an Aspen index replicas open in place instead of copying it |
| document replication (replicas re-index each operation) or segment replication (replicas copy each refresh's new files) | the `SHARED_STORE` replication type: replicas receive no operations and copy no files; they open each published refresh in place through `AspenNrtReaderManager`, polling at the refresh interval (1 s by default), without the primary committing that often |
| hot tier (local disk) | hot nodes (`aspen.node.tier: hot`): lucene-aspen's mirror mode, a full local copy of each shard read through `MMapDirectory`, downloaded in the background while the copy serves, Aspen staying the source of truth (see "Hot and warm tiers") |
| warm tier (remote data, cached on disk) | warm nodes (the default): lucene-aspen's remote mode, block reads from Aspen through the node's block cache, off-heap, with an optional disk tier (`aspen.cache.*`, see "Caches and warming") |
| moving an index between tiers (allocation filters, ISM's `allocation` action) | the same allocation filters, as a copy-free relocation; the hot target then downloads its local copy |
| remote store fence (conditional writes) | lucene-aspen's `write.lock` fence, which every writer transaction and log append checks |
| replica promotion in seconds | a replica promoted with no data copy: it takes `write.lock` on the index it already reads, at once because its primary term is higher than the old primary's, and replays the shared translog |
| relocation: the target copies the shard, then takes over | a copy-free hand-off: the source releases `write.lock`, the target takes it and replays the little the translog holds past the source's flush |

## A different replication model

Copy-free shards are a departure from how OpenSearch stores and replicates shards, and operators who know its document
and segment replication should not assume their rules carry over. In stock OpenSearch each copy of a shard, primary or
replica, is a full copy of its data on its node's disk; replicas are how the data survives a lost node; and every
recovery and move copies data or operations between nodes. Here a shard's data exists once, in Aspen, and
every copy of the shard (the primary, each replica, a relocation target) opens that one index. The settings and APIs
are OpenSearch's own, but this changes what several of them mean. The README's "How this differs from OpenSearch's
replication model" is the operators' summary; this section gives each difference, why Aspen allows it, and what stays
as in OpenSearch. The mode is OpenSearch's replication type `SHARED_STORE` (fork section), which the plugin selects for
every `index.aspen.enabled` index and requires of it (indices created before it must be reindexed).

- **One copy of the data.** Each shard is one Aspen index (`opensearch/<index UUID>/<shard>`), stored redundantly by
  Aspen across its own hosts, under its allocators' replication; a node keeps only the shard's small `_state` on its
  disk (and, on a hot node, a local copy that is only a cache). Durability, and protection from disk and host loss, is
  Aspen's job, not the replicas'. So losing every OpenSearch node loses no acknowledged write (with
  `Durability.REQUEST`), and a red shard (no copy serving) means the data is unreachable through OpenSearch until a copy
  is allocated, not that it is lost.
- **`number_of_replicas` adds readers, not copies.** A replica opens the primary's index read-only
  (`AspenReplicaEngine`) and serves searches from it, and stands by to take over. It adds search capacity and faster
  failover (a replica is already open on the index), and no durability: with replicas or without, there is one copy.
  Aspen allows this because any number of readers on any hosts can read an index while its one fenced writer changes
  it, each holding the files it reads under its own lease.
- **Writes are acknowledged by the primary alone.** Replicas receive no operations: bulk is not replicated under
  `Durability.REQUEST`, and validates only the primary term under `ASYNC` (fork section, "Replicas off the write
  path"). Under `REQUEST` an acknowledged write is a fenced `AspenLog` append, durable in Aspen, so a replica would add
  nothing. A slow or failing replica therefore never slows or fails writes, and the global checkpoint is the primary's
  own.
- **Replicas catch up by polling.** The primary publishes each refresh to Aspen (`AspenNrtPublisher`); a replica checks
  for a new one at each refresh interval and opens it, copying nothing (see "Polling and lag"). A write with
  `refresh=true` or `wait_for` is visible on the primary when acknowledged and on replicas at their next poll, up to one
  refresh interval later, as under segment replication; realtime get, multi get and term vectors go to the primary, so
  they see every acknowledged write. There is no replication lag statistic or backpressure yet: a replica that cannot
  reach Aspen keeps serving its last point.
- **Losing the primary's node.** The cluster manager promotes a replica, which takes the index's `write.lock` on the
  directory it already has open and replays the shared translog above the last commit (see "Promotion"): no data is
  copied, and with request durability (`index.translog.durability: request`, the default) every acknowledged write is
  kept. The promoted replica's primary term is higher than the old primary's, so it takes the lock at once, without
  waiting for the crashed primary's lease (30 s by default); a primary that is alive but partitioned is fenced and its
  next write fails (with request durability; with `async`, writes it acknowledged since its last sync may be lost, as
  for any async crash). With no replica, the primary is allocated at once on another eligible node (fork section,
  "Primary allocation for shared stores"): the shard is red only from the node's loss to the new primary's recovery,
  where stock OpenSearch keeps it red until the node returns. The new primary's term is raised, so it too takes
  `write.lock` at once and replays the translog, and nothing acknowledged is lost. An index with
  `index.shared_store.allocate_lost_primary: false` waits for its node instead, as in stock OpenSearch.
- **Losing a replica's node.** Nothing is rebuilt: there is no data to copy. A new replica is placed at once on any
  eligible node and opens the index. OpenSearch's delay for a node that left
  (`index.unassigned.node_left.delayed_timeout`), which lets a restarting node reuse its local copy, does not apply, and
  an explicit value is ignored for these indices (fork section, "Replica allocation for shared stores").
- **Moving a shard hands over the serving role.** A relocation (reroute `move`, an allocation filter, rebalancing,
  awareness) starts the target as a replica of the same index, then hands the writer role over: the source releases
  `write.lock`, the target takes it (see "Relocation"). No data is copied: Aspen places the data itself, on its own
  hosts, and draining a node with `cluster.routing.allocation.exclude.*` moves none. Writes pause from the source's
  flush (operations blocked) to the hand-off and are retried, not failed, so the pause grows with what is unflushed,
  not with the shard's size; a small shard moved in about 2 s in `AspenRelocationSuite`.
- **No local disk, on warm nodes.** Aspen shards on warm nodes (the default) report no local size to the cluster
  info, so disk-based allocation charges no node for holding or receiving them (see "Allocation"); the node-level
  watermarks still apply, since other indices use the node's disk. A hot node keeps a local copy of each Aspen shard it
  hosts, a cache, and reports its bytes, so disk-based allocation counts them (see "Hot and warm tiers"). Index and
  shard stats still report each shard's full size: its index's size in Aspen, before Aspen's own replication.
- **Replicas are not backups.** They read the same data, so a deleted index, a bad mapping change or anything else
  written to the primary is on every replica at once, as with any replication, and there is no second copy to fall
  back on for Aspen's own failures. Protect data with Aspen's redundancy (its pools' replication) and OpenSearch
  snapshots, taken and restored by OpenSearch's own snapshot code: a snapshot reads the primary's commits from Aspen,
  and a restore writes a new Aspen index per shard through the store's `AspenDirectory`, then serves it copy-free
  like any other (`scripts/check-plugin-aspen.sh` takes one into a file system repository, restores it under a new
  name, and checks every document on the restored primaries and replicas, and that it takes writes).

What stays as in OpenSearch: shard allocation and its filters (`index.routing.allocation.*`,
`cluster.routing.allocation.*`), allocation awareness, the same-shard rule (a primary and its replicas on different
nodes, so a replica is a standby on another node), snapshots, and the cluster health colours. The colours keep their
definitions, with these meanings: green, every copy assigned; yellow, a replica unassigned, which costs search
capacity and failover time, not durability; red, a primary unassigned, so the shard serves nothing, though its data in
Aspen is intact.

## OpenSearch fork

The plugin targets a fork of OpenSearch (`aspen-ddp/OpenSearch`, checked out at `../OpenSearch`), not a stock release.
Route B needs seams OpenSearch keeps from plugins: on stock OpenSearch the translog would need reflection and a fake
local translog file, and copy-free replicas could not be built cleanly at all. Changes to OpenSearch are made on its
branch `lucene-on-aspen`, kept rebasable on upstream main, and designed as general extension points that follow
OpenSearch's own architecture and contribution standards, so they can be proposed upstream as they are (`Todo.txt`
item 1). The plugin builds against the branch's 3.11.0-SNAPSHOT jars, published to the local Maven repository.
[OpenSearchForkDesign.md](OpenSearchForkDesign.md) is the reviewers' guide to these changes: why each was needed, the
reasoning behind its less obvious choices and its trade-offs, with links to the fork's commits. Keep it current with
this section.

- **Translog provider (implemented):** `EnginePlugin.getTranslogProvider(IndexSettings)` returns a provider that creates
  a shard's `TranslogManager` (handed a persisted-sequence-number consumer), reads its last synced global checkpoint,
  and starts a new history; for an engine that opens no translog manager of its own (`ReadOnlyEngine`, and the
  `NoOpEngine` of a closed index) it also reads the translog's stats and trims it. Every place OpenSearch read or
  created local translog files goes through it; OpenSearch's own behaviour is the default provider
  (`LocalTranslogProvider`, which keeps the code those places ran). Plugin providers are allowed for
  document-replication and `SHARED_STORE` indices only, and refused (`EngineConfigFactory`) with the remote translog,
  segment replication (or a remote-store node), pluggable data formats, an ingestion source, or a plugin's custom
  `TranslogDeletionPolicyFactory`, which a plugin provider would ignore. `Store.trimUnsafeCommits(Path)` stays,
  deprecated, beside the new `trimUnsafeCommits(long)`, so the public API stays compatible (`:server:japicmp`).
- **Remote data location (implemented):** `IndexStorePlugin.DirectoryFactory.isDataRemote(IndexSettings)` (default
  false) declares that the directories a factory creates keep the shard's data off the node's local disk;
  `Store.isDataRemote()` asks the store's factory (`IndexModule` wraps the store type's factory to wrap its
  directories, and the wrapper delegates `isDataRemote`). `IndexShard` then persists the shard's `ShardStateMetadata`
  with `IndexDataLocation.REMOTE`, as it already did for searchable snapshot indices, and at node startup the gateway
  (`TransportNodesGatewayStartedShardHelper`) reports such a copy without opening a local Lucene index, which a shard
  in Aspen does not have. Factories that do not override it, OpenSearch's own included, behave as before.
- **Shared store type (implemented):** `IndexStorePlugin.DirectoryFactory.isStoreShared(IndexSettings)` (default false)
  declares that every copy of a shard opened through the factory is the same index; a shared store implies remote data.
  `Store.isStoreShared()` asks the factory (the `IndexModule` wrapper delegates it). A new replication type,
  `ReplicationType.SHARED_STORE` (`IndexSettings.isSharedStore()`, `Metadata.isSharedStoreEnabled`), means replicas open
  that index read-only and receive neither operations nor segment copies. Type and store are validated both ways when
  `IndexModule` resolves the store type: `SHARED_STORE` on a store that is not shared, a shared store under another
  type, and `SHARED_STORE` with the remote store (index setting or remote-store node), the remote translog, pluggable
  data formats or an ingestion source are refused, and a shared factory that does not declare its data remote is a
  plugin bug (`IllegalStateException`). The cluster default `cluster.indices.replication.strategy` refuses
  `SHARED_STORE`, since it depends on the store type; remote store migration, which forces `SEGMENT` on new indices,
  leaves a requested `SHARED_STORE` to fail on the remote store instead. `IndicesService` refuses a `SHARED_STORE` index
  whose plugins supply no engine factory (`InternalEngineFactory` would open an `IndexWriter` on the primary's index).
  A replica, and a relocation target until `FINALIZE`, is wired with `EngineConfig.isReadOnlyReplica()`, as under
  segment replication; `Engine.isReadOnlyReplica()` reports a read-only engine (true for `NRTReplicationEngine`), and
  `EngineBackedIndexerFactory` closes and refuses an engine that is not one for such a config. Everywhere else
  `SHARED_STORE` is not segment replication (`isSegRepEnabledOrRemoteNode` and allocation, search-only scaling and
  migration checks are false for it), it gets no merged-segment warmer, and indices of other types behave as before.
- **Replicas off the write path (implemented):** keyed on `IndexSettings.isSharedStore()`, following OpenSearch's model
  for remote-store indices with fencing. `TransportReplicationAction` builds a `ReplicationModeAwareProxy` for a shared
  store whatever the nodes' attributes; the default mode is `NO_REPLICATION` (global checkpoint and lease syncs, flush,
  resync, close and block verification never reach replicas), bulk is `NO_REPLICATION` under `Durability.REQUEST` (an
  operation is acknowledged only after its fenced append) and `PRIMARY_TERM_VALIDATION` under `ASYNC`, and refresh stays
  `FULL_REPLICATION`, as a refresh is how a replica's read-only engine opens the primary's latest published point. A
  primary relocation target gets the action's mode like any replica. `ReplicationTracker` counts only the primary as
  replicated, the relocation target included among the copies that are not: the global checkpoint is the primary's
  own, a copy is marked in-sync at once without waiting on its local checkpoint, and only the primary's peer-recovery
  retention lease is current (the assertions that every tracked copy is replicated and holds a lease are relaxed). A
  primary activating creates its own missing lease, as a remote-store primary does, since leases are not synced to
  replicas. A replica's primary term bump neither resets its engine nor rolls a translog. Realtime get, multi get and
  term vectors route to the primary; search idle is off, as replicas see new data only by refreshing on the refresh
  interval; an operation stale against Lucene is skipped rather than added, as a promoted replica replays the shared
  translog from a local checkpoint that may be behind its index.
- **Copy-free recovery (implemented):** `RecoverySourceHandlerFactory` picks `SharedStorePeerRecoverySourceHandler` for
  replica recovery and primary relocation alike: it waits for the target to be in the routing table, has it open its
  engine, initiates tracking (in-sync at once) and finalizes, with no phase 1 files, no phase 2 operations, no
  retention lease for the target and nothing to trim, then asks a replica to refresh, or passes the same forced sync to
  `IndexShard.relocated` as the hand-off. On the target there is no local recovery or index check (`CheckIndex` takes
  `write.lock`), no remote segment download or translog check, and the start request carries an empty store metadata
  snapshot, so nothing takes `write.lock`; `RecoveryTarget` refuses any file or operation request
  (`IllegalStateException`) rather than delete or rewrite the primary's files, and its finalize neither syncs, rolls,
  trims nor flushes the translog. The forced sync refreshes the read-only engine instead of starting a replication
  round, then for a relocation target resets to a writeable engine; segment replication checkpoints are ignored.
- **Promotion and relocation (implemented):** a promoted replica goes through `resetEngineToGlobalCheckpoint`, which for
  a shared store neither syncs nor flushes the current engine, reads the global checkpoint from the shared translog
  through the translog provider, and replays the whole translog above the last commit; the new engine's `IndexWriter`
  takes `write.lock` before anything writes to the index. Where other indices get an interim `ReadOnlyEngine` on the
  newest commit for the reset, a shared-store copy whose engine is a read-only replica's (a promoted replica, or a
  relocation target becoming writeable) keeps that engine serving searches, and polling, until the new engine is created
  and has replayed the translog, then swaps it in and closes it: the newest commit may be far behind the point the
  replica showed, and creating the engine may wait for an old primary's lock (at once at a higher term, for its lease at
  an equal one). Meanwhile index commits and catalog snapshots (a snapshot, `snapshotStoreMetadata`) are acquired from
  the new engine, whose deletion policy holds them, ignoring `flushFirst` (the engine refuses flushes until its replay
  is done), as the interim engine of other resets delegates them; before the new engine exists (while it waits for
  `write.lock`) they are refused with `AlreadyClosedException`, as the interim engine refuses them, since the replica
  engine's commits are pinned by nothing. The new engine is created outside the shard's engine mutex, as its creation
  may wait for an old primary's lock (up to `lockWait` at an equal term), and closing the shard takes that mutex (on the
  cluster applier thread, among others): a close during the creation does not wait for it, and the reset closes the
  engine as soon as its creation returns, releasing `write.lock`. Once created, the shard keeps the new engine as
  pending until the swap, and closing the shard closes it too: the replay fails at its next operation, which the closed
  shard refuses (failing the new engine), and the close returns once the new engine is closed and `write.lock` released.
  If the reset fails, the new engine is closed and the shard fails, as before. Outside a reset, a shared-store replica
  hands out no index commits or catalog snapshots (`AlreadyClosedException`): nothing takes them from it (it lists no
  files, recovery copies none, snapshots run on primaries), and nothing would pin the commits of the index it reads. In
  `IndexShard.relocated`, after operations are blocked and before the target is asked to become writeable, a
  shared-store primary flushes and swaps its engine for a `ReadOnlyEngine` on its newest commit, releasing `write.lock`,
  so the target takes it without waiting. If the hand-off fails after the release, the source reopens a writeable engine
  while operations are still blocked, and fails the shard if it cannot (the target took the lock); the reopen goes
  through the same reset, its `ReadOnlyEngine` serving meanwhile, so a close does not wait for its lock wait either. The
  target activates with the old primary's context: its own entry becomes the one replicated copy, its local checkpoint
  there is raised to the global checkpoint it knows of, it creates the lease of its own allocation, and that lease
  counts as current while the routing table still names the old primary.
- **No local disk for remote data (implemented):** `StoreStats` gains a local size (`getLocalSizeInBytes()`), the part
  of the store kept on the node's disk: when `Store.isDataRemote()`, what its factory reports (0 by default; see "Local
  size of remote data" below), otherwise the full size. It crosses the wire from 3.11.0 (an older node's stats read back
  with the full size) and is not in the REST output, so index stats keep the full size. `InternalClusterInfoService`
  records the local size as the shard's size, so `DiskThresholdDecider` charges a node nothing for holding or receiving
  such a shard; node-level watermarks, read from the file system, are unchanged. Searchable snapshot shards (whose
  factory declares remote data) keep reporting their full size, as their disk use is weighed by
  `WarmDiskThresholdDecider` against the node's file cache.
- **Local size of remote data (implemented):** `IndexStorePlugin.DirectoryFactory.localSizeInBytes(IndexSettings,
  Directory)` (`@ExperimentalApi`, default 0) lets a factory whose data is remote report how much of a store is on the
  node's disk anyway: a local copy or a cache of it. `Store.stats` asks it, through the `IndexModule` wrapper (which
  delegates it, as it does `isDataRemote`), only for a store with remote data that is not a searchable snapshot, and
  reports the answer as the local size, which the cluster info records and `DiskThresholdDecider` weighs; the full
  size stays the index's size. Without it a store with remote data reported 0 whatever it kept on the node, so a hot
  node's mirrors would have been invisible to disk-based allocation. The directory it receives is the store's, which
  may be wrapped (OpenSearch's `StoreDirectory` and size caching, a plugin's wrappers): an implementation unwraps it
  (`FilterDirectory.unwrap`), as `AspenDirectoryFactory` does. It runs at each stats request, so it must be cheap and
  must not throw. Every other factory reports as before. Tested in `StoreTests` and `IndexModuleTests`.
- **Engine stats for plugin engines (implemented):** `Engine.getSegmentInfo(SegmentInfos, boolean)`, which every
  engine's `segments` uses, is `protected final`, and `CompletionStatsCache` (its constructor and `get`) is public, both
  `@ExperimentalApi`, so an engine from an `EngineFactory` outside OpenSearch's engine package (`AspenReplicaEngine`)
  reports segments and completion stats with OpenSearch's own code. Behaviour is unchanged.
- **Replica allocation for shared stores (implemented):** OpenSearch's replica allocator places a replica on the node
  whose local files best match the primary's, and when a node leaves it delays its replicas
  (`index.unassigned.node_left.delayed_timeout`, a minute by default) so the node can rejoin and reuse its copy; the
  delay ends early only for a node whose listed files match. A shared-store copy keeps no files on any node, so a
  restarted node never matched and its replica waited out the full delay. For `SHARED_STORE` indices,
  `UnassignedInfo.getNodeLeftDelayedTimeout` is zero whatever the settings (a replica whose node leaves is never marked
  delayed, and no delayed-allocation reroute is scheduled for it), and `ReplicaShardAllocator` is not responsible for
  their replicas (a new `isResponsibleFor(shard, allocation)`, also used by the batch allocator and its timeout path)
  and never cancels their recoveries for a better match, so it lists no stores for them and leaves them to the shards
  allocator, which places them on any eligible node at once. The store listing behind it
  (`TransportNodesListShardStoreMetadataHelper`) answers an empty listing for a shared-store shard without opening the
  shard's local path, where reading the store used to create an empty `index` directory. Other indices behave as
  before.
- **Primary allocation for shared stores (implemented):** with no active copy, OpenSearch's primary allocator places an
  `EXISTING_STORE` primary only on a node that reports an in-sync copy (its local shard state), and otherwise leaves
  the shard red (`NO_VALID_SHARD_COPY`) until such a node returns. A shared-store copy holds nothing on its node, so a
  new index setting, `index.shared_store.allocate_lost_primary` (boolean, default `true`, dynamic, ignored for other
  replication types), lets such a primary go anywhere: while it is on, `PrimaryShardAllocator.isResponsibleFor(shard,
  allocation)` is false for an `EXISTING_STORE` primary of a `SHARED_STORE` index (also in batch mode, which then
  fetches nothing for it), and the shards allocator places it on any eligible node at once, as a new primary.
  OpenSearch's own handling does the rest: initializing a primary from unassigned raises its term, and a new allocation
  id outside the in-sync set resets the set to that id, keeping the history UUID. Nothing reads the node's local shard
  state to place it, and nothing force-allocates it: it follows every decider, as a new primary does (see "Lost
  primaries" for what that means for `cluster.routing.allocation.enable` and filters). Snapshot-restore and new
  primaries and the allocation commands are unchanged. Upstream's
  remote-store auto-restore (`maybeAutoRestoreFromRemoteStore`) solves the same problem differently, keeping the
  primary allocator responsible, preferring a node with a local copy, waiting out the node-left delay and converting the
  shard only once no copy is found, and opt-in; none of that helps when no node holds data, and a shared store is
  always fenced, so this change declines responsibility instead (as for shared-store replicas) and is on by default
  (the fork commit records the reasoning).

## The translog (implemented)

Specified in `docs/superpowers/specs/2026-12-13-translog-provider-design.md`. In short:

- The engines come from `AspenEngineFactory`: `AspenPrimaryEngine` (an `InternalEngine` that publishes each refresh) on
  a primary, `AspenReplicaEngine` on a read-only replica. `AspenEnginePlugin` returns an `AspenTranslogProvider` when the final
  index setting enabling Aspen is set; the provider creates an `AspenTranslogManager` for the shard's `AspenDirectory`,
  reads the global checkpoint through a read-only view of the log (no `write.lock` needed), and starts a new history by
  taking `write.lock` briefly, writing a global-checkpoint record and trimming everything before it. The plugin
  refuses resize for these indices (replicas are accepted, see below; their engine is
  `AspenReplicaEngine`).
- `AspenEnginePlugin` and its setting. `index.aspen.enabled` (boolean, default false, `IndexScope` and `Final`: an index
  never switches storage) is registered by `getSettings`; `getTranslogProvider` returns an `AspenTranslogProvider` when
  it is true, and `getEngineFactory` returns an `AspenEngineFactory` for such indices (any other index keeps the
  default). The setting does not refuse replicas: `index.number_of_replicas` above 0 and `index.auto_expand_replicas`
  pass its validator. OpenSearch refuses a `SHARED_STORE` index when no plugin supplies an engine factory; the factory
  returns an
  `AspenPrimaryEngine` (an `InternalEngine` publishing each refresh, see "Copy-free replicas and promotion") for a
  primary and an `AspenReplicaEngine` (reading the primary's index in place) for a read-only replica
  (`EngineConfig.isReadOnlyReplica`), and refuses an Aspen index whose replication type is not `SHARED_STORE`
  (`index.aspen.enabled requires index.replication.type = SHARED_STORE; indices created before copy-free replicas must
  be reindexed`). The shrink, split and clone refusal is in `onIndexModule`:
  `index.resize.source.uuid` is
  added to the target's settings after the request's settings are validated, so no validator sees it, but
  `MetadataCreateIndexService` creates a temporary `IndexService` from the final settings before it publishes the index
  and `IndicesService` calls `onIndexModule` for it, so the resize request fails with `an index.aspen.enabled index
  cannot be the target of shrink, split or clone yet`. Combining it with remote translog, segment replication, pluggable
  data formats, an ingestion source or a custom translog deletion policy is refused by OpenSearch's
  `EngineConfigFactory`, not by the plugin.
- `AspenTranslogProvider`'s shard-level calls. It finds the `AspenDirectory` under the store's wrappers (any other store
  fails, naming `index.aspen.enabled`). `readLastSyncedGlobalCheckpoint` reads the tail of the read-only view segment by
  segment, from the last segment in which a record starts back towards the start, stopping at the first that holds a
  global-checkpoint record; a missing log, another history or no such record fails `TranslogCorruptedException` (source
  `aspen log translog of <index>`). `createNewHistory` sets the directory's lock token to its `primaryTerm` argument and
  takes `write.lock` through the directory: a lock last taken at a higher term fails `LockSuperseded` at once, a lower
  term takes it at once, and at an equal term a crashed writer's lease is waited out for up to the directory's
  `lockWait`, failing `LockObtainFailedException` only if it has not expired by then. `newTranslogManager` creates an
  `AspenTranslogManager` with the provider's `LogOptions` and read window (16 MiB by default).
- `AspenTranslogProvider` for read-only and closed shards. Closing an index opens a `NoOpEngine` on each shard, which
  reads the translog's stats in its constructor and later trims it; other `ReadOnlyEngine`s read the stats too. Both
  hold `write.lock`. `readTranslogStats` scans the read-only view (a missing log or another history fails
  `TranslogCorruptedException`) and counts as the manager does (`OpIndex.stats`; ages count from the scan).
  `trimUnreferencedTranslog` checks the history through the read-only view first, so a mismatch fails rather than
  starting a new history, then binds an `AspenLog` under the engine's `write.lock` (a new instance per call: the
  previous one is idle and dropped), scans it, and trims before the first op above the safe commit's local checkpoint
  (for a closed index, every op), or to the end. If no global-checkpoint record follows the target, it first appends
  one with the last synced value, so `readLastSyncedGlobalCheckpoint` still finds one. Tested in
  `AspenTranslogTrimSuite` with OpenSearch's own `NoOpEngine` on the directory an engine closed, which then reopens.
- `AspenTranslogManager` implements OpenSearch's `TranslogManager` over one `AspenLog` named `translog`, whose history
  id is the translog UUID. It keeps no local files: it adds operations without waiting (`AspenLog.enqueue`), syncs by
  waiting for durability, marks sequence numbers persisted, replays and snapshots by sequence number from an
  in-memory index of the retained log, writes trim markers and a global-checkpoint record per sync as records of its
  own, and trims by OpenSearch's deletion policy (`AspenLog.trimBefore`). `Translog.Location` is the log position
  (generation = segment, location = offset); rolling a generation only syncs and trims. Both durability modes keep
  OpenSearch's semantics.
- *Records, format version 1.* Each log record is byte 0 the format version (1), byte 1 the type, then a body written
  with OpenSearch's stream output: an op (type 1, `Translog.writeOperations` of the one op), a trim marker (type 2:
  below-term, above-seqNo, and the position it applies before), a global checkpoint (type 3: the checkpoint and the
  primary term) or a chunk of an oversized op (type 4, below). An unknown version or type, a body cut short or followed
  by trailing bytes, or an op record holding other than one operation fails reading.
- `AspenTranslogManager` in detail:
  - *Binding.* The `AspenLog` is created with the manager, which touches nothing in Aspen; the log binds, and an
    in-memory index of its retained operations (`OpIndex`: position, sequence number, term and size of each op, and
    the trim markers) is loaded by one scan, on the first call that needs them, once the engine's `IndexWriter` holds
    `write.lock`. The initial last synced global checkpoint comes from the read-only view, so the deletion policy's
    calls while the writer opens never bind the log.
  - *Adding.* `add` encodes the op and joins the next batch with `AspenLog.enqueue`, returning its location at once.
    `add(List)`, the engine's batched add, checks every op's term before adding any (as `Translog.add(List)`), then
    takes the engine's read lock and the state lock once for the whole batch, so its ops are contiguous in the log;
    each is otherwise added exactly as by `add`.
  - *Oversized operations.* An op is never refused for its size: `InternalEngine` adds it to the translog only after
    giving it a sequence number and writing it to Lucene, so a refusal would leave a sequence-number gap that holds
    the local and global checkpoints back, and no plugin hook can refuse a document before Lucene sees it. An op whose
    record would exceed `maxRecordBytes` (16 MiB by default) is split into chunk records (type byte 4: index, count,
    bytes; the chunks' bytes concatenated are the op's ordinary record), each at most `maxRecordBytes`. They are
    enqueued under the manager's state lock, so nothing lands between them, one `enqueue` call each: one call's
    records commit atomically, in one batch, but one call may hold at most `maxRecordBytes`, so the chunks can commit
    in separate batches. The op counts as one everywhere (stats, `OpIndex`, snapshots): its location is its first
    chunk's position, its size that of all its chunks, and its sequence number is persisted, and a sync covering it
    returns, only once its last chunk is durable. Reads, snapshots and the scan that loads `OpIndex` put the chunks
    back together (`ChunkAssembler`). A writer that breaks between the batches of one op leaves a set cut short, at
    the end of its records: its op was never synced nor persisted, and reading drops it, whether the log ends there
    or a later writer appended after it. Any other chunk out of place is `TranslogCorruptedException`. Trimming never
    cuts inside a set (the log's end can fall between its batches; the target moves back to the op's first chunk),
    and the provider's tail walk decodes only global-checkpoint records, skipping the others by their type byte, so a
    segment whose first record is a chunk in mid-set is read as any other; a record of another format version or an
    unknown type still fails it, as `TranslogCorruptedException`. A snapshot checks the chunks of a set
    before the next op it wants but does not put them together.
  - *Syncing.* A sync enqueues a global-checkpoint record (the engine's global checkpoint and primary term) after the
    ops it covers and waits until it is durable: batches commit in order, so the ops are too. When a record becomes
    durable, the sequence numbers of the ops up to it are passed, in log order, to the engine's
    persisted-sequence-number consumer, before the sync returns; a global-checkpoint record raises the last synced
    global checkpoint (it never goes backwards, as a trim's re-appended copy can land after a newer record).
    `ensureTranslogSynced` writes nothing and returns `false` when a durable global-checkpoint record
    already follows the locations, and joins a record already in flight when one follows them. `syncTranslog` writes
    one only when an op was added since the last durable one or the global checkpoint moved, which is also when
    `isTranslogSyncNeeded` is true (as `TranslogWriter.syncNeeded`). So with `Durability.ASYNC` an op is usually
    durable in Aspen at once, but counts as unsynced until the next sync. Waits are bounded by four times the
    directory's `ioTimeout`, as the log's own blocking calls are. `drainSync` waits for the syncs in progress and pauses
    none after it: a relocation source drains syncs, then flushes (which syncs) before the hand-off, on the same thread,
    so pausing them would hang it, and once the source releases `write.lock` the fence stops its appends anyway (a
    local translog's drain does nothing either). Both
    `syncTranslog` and `ensureTranslogSynced` tell the event listener (`onAfterTranslogSync`, whose engine side trims
    the translog) after the sync, holding no sync permit: its failure reaches the caller without failing the engine,
    as in `InternalTranslogManager`, while a failed sync goes to `onFailure`.
  - *Failure.* A failed batch breaks the log; a sync that times out is treated alike. The cause becomes the tragic
    exception (`getTragicExceptionIfClosed`), thrown as is by the call that met it, and every later call throws
    `AlreadyClosedException` with it as the cause, so the engine fails the shard. `ensureTranslogSynced` is the
    exception, as `IndexShard` takes `AlreadyClosedException` there for "everything was synced as the engine closed" and
    acknowledges the write. A write can ask for its sync after the log broke under another call, or after the engine
    closed the translog, and `close` syncs nothing here. So on a translog that has ended it decides by the write: it
    waits for a batch still in flight, then returns `false` if the write is durable and fails with an `IOException` if
    not (after a timeout the batch may still commit, as with any failed write). A failed sync is also reported to
    the engine's translog event listener. A failure while reporting durable records (the persisted-sequence-number
    consumer throwing) is tragic too, as those records would never be reported. A read that times out waiting for an
    op to become durable is tragic as well, for the same reason as a sync.
  - *Reads.* `readOperation` reads from a window of the most recently added records (by bytes), else from the log
    from its position (putting a chunked op back together), waiting first if the op is not yet durable; a position
    before the start or a non-op record is `null`, as is one that a trim racing the read passed (the read fails, and
    the position is then before the start), so a realtime get falls back to Lucene.
  - *Snapshots.* `recoverFromTranslog`, `restoreLocalHistoryFromTranslog` and `newChangesSnapshot` share one snapshot.
    Under the state lock it takes from `OpIndex` the winning op of each sequence number in range, as `Translog`'s
    snapshots resolve them: ops a trim marker covers are dropped, then the op of the highest primary term wins, and
    on a tie the later one in the log (one pass back from the log's end with the markers sorted once,
    O((ops + markers) log markers)). It then reads the log lazily from the first winner, with no lock held, once
    the last winner is durable, yielding only winners in log order. `totalOperations` is the number of winners and
    `skippedOperations` the ops in range that lost. With `requiredFullRange`, a missing sequence number fails
    `MissingHistoryOperationsException` (an `IllegalStateException`) naming the first one, when the snapshot is
    created rather than at its end as in `Translog`. While open, a snapshot registers its first position with the
    manager, for retention to respect; `close` deregisters it. Recovery keeps `InternalTranslogManager`'s
    pending-recovery flag, failure handling and `onAfterTranslogRecovery`; `ensureCanFlush` throws while recovery is
    pending, and `skipTranslogRecovery` clears it.
  - *Trim markers.* `trimOperationsFromTranslog(belowTerm, aboveSeqNo)` refuses a term above the current one, as
    `Translog.trimOperations` does, then appends a `TrimRecord` and waits until it is durable. The marker drops ops of
    a term below `belowTerm` and a sequence number above `aboveSeqNo` positioned before its `appliesBefore`. A
    record's own position is known only once it is enqueued, so `appliesBefore` is the position just after the last
    op added (after a load, the log's end): every op before the marker sorts before it, and every op after does not.
    Winners are resolved among retained ops only: should a higher-term copy come before a stale lower-term copy in the
    log, a trim can take the first and leave the second, which then wins its sequence number, one at or below the
    value retention keeps the ops above (every op before a trim's target is; see *Retention*). As with `Translog`,
    which drops whole generations alike, that is harmless: recovery and peers read only above the safe commit's local
    checkpoint.
  - *Stats.* Exact, from `OpIndex`: total ops and bytes, and uncommitted ones, those with a sequence number above the
    deletion policy's safe-commit local checkpoint. The earliest age is that of the oldest retained op, counted from
    when this manager added or loaded it. `shouldPeriodicallyFlush` follows `InternalTranslogManager`: the bytes above
    the last commit's local checkpoint reach the threshold, and a new commit would cover more (the processed
    checkpoint is past the last commit's) or all of them. `getTranslogGeneration` is the segment of the last write.
  - *Retention.* `trimUnreferencedReaders` (after each flush's commit and each sync, from the engine) and
    `trimUnreferencedTranslogFiles` (after recovery; failures go to the event listener as in
    `InternalTranslogManager`) trim the log before the first op, in log order, above `min(safe commit's local
    checkpoint, setMinSeqNoToKeep's value - 1)`, or to the log's end if there is none. `setMinSeqNoToKeep` keeps the
    ops from its value on and never goes backwards, as in `RemoteFsTranslog` (the 12-13 spec says "above the value";
    OpenSearch's callers pass the first sequence number still needed). The target is lowered to the first position of
    any open snapshot. If it passes the last durable global-checkpoint record, the trim first waits for a record after
    the target to be durable: one already in flight (a sync's, or another trim's copy), else the newest value known
    (the last synced one, or a newer one of a sync record in flight) re-appended at the current term. A trim can
    commit in Aspen before a batch in flight, so without this a crash could leave no durable record, and the
    provider's tail read would fail. Trim markers are never re-appended: a marker covers only ops before itself, so
    once the log is trimmed past it no retained op matches it. `OpIndex` and the read window drop what goes before
    `AspenLog.trimBefore` runs, so a snapshot opened meanwhile never reads it; a trim whose target has not moved since
    the last one writes nothing. A failed or timed-out trim does not break the log (it keeps the records), but it is
    not swallowed either: from `trimUnreferencedTranslogFiles` and `rollTranslogGeneration` it goes to the event
    listener's `onFailure`, which fails the engine, as in `InternalTranslogManager`; from `trimUnreferencedReaders` it
    is thrown to the engine: a flush that called it fails, and after a sync it is the event listener's failure, thrown
    to the sync's caller. The re-append's failure breaks the log, as a sync's does. Retention by size and age is not
    applied (see the 12-13 spec, "Retention").
  - *Rolling.* `rollTranslogGeneration` syncs (without telling the event listener) and trims, as
    `Translog.rollGeneration` syncs: the flush that calls it before committing then commits with a fresh last synced
    global checkpoint, so the commit is the safe one at once and the trim after it frees what it covers.
    `shouldRollTranslogGeneration` is always false.
  - *Locks.* A fair semaphore gates syncs (`drainSync` takes every permit, and gives them back at once); a completion
    lock serializes durable records' processing, and the persisted-sequence-number consumer is called under it; a state
    lock guards the manager's fields, never held across a call into OpenSearch. They are taken in that order. `add`
    holds the engine's read lock, as `Translog.add` does.
- The log is fenced by the shard's `write.lock`, which the engine's `IndexWriter` holds; a primary that was taken over
  can append nothing, and its successor replays every operation it acknowledged. `AspenEngineCrashSuite` checks this
  on two directories over one index: an engine indexing from many threads stops renewing its lease without closing,
  and once the lease expires an engine on the other directory recovers. With `Durability.REQUEST` every acknowledged
  op survives, though no sync follows the indexing and each batch lingers past the takeover (an ack that did not wait
  for durability would be fenced and missing); with `Durability.ASYNC` every synced op survives, and the unsynced ops
  lost, if any, are the last ones in log order. The old engine's next append fails `WriterFenced`, its translog's
  tragic exception, which fails the engine so it cannot flush; the new engine sees none of it.
- No work-arounds: no reflection and no local translog files, through the fork's translog provider.

## The store plugin (implemented)

An `IndexStorePlugin` whose directory factory returns an `AspenDirectory` per shard, enabled by the same index setting
as the engine; one `AspenClient` per node from node settings; a fixed mapping from shard (index UUID, shard number) to
Aspen index, created at the shard's first allocation and deleted with the OpenSearch index by the cluster manager.
Restarts reopen the index and replay the translog instead of copying files, and relocation hands the serving role over
without copying (see "Copy-free replicas, promotion and relocation"). See
`docs/superpowers/specs/2026-12-13-store-plugin-design.md`.

- **Store type (implemented).** `AspenEnginePlugin` is also the `IndexStorePlugin`, with one directory factory,
  `AspenDirectoryFactory`, under `index.store.type: aspen`. An `IndexSettingProvider` adds `index.store.type: aspen` to
  a new index with `index.aspen.enabled: true` and no store type; `onIndexModule` refuses the two settings
  disagreeing, either way (`AspenStoreSettings`). OpenSearch puts the request's and templates' settings over the
  providers', so an explicit empty or `null` `index.store.type` would override the provider's value and give an Aspen
  index OpenSearch's default file system store: the provider refuses it (it sees the request's and templates' settings
  before they are merged), and so does `onIndexModule`. An unset store type passes `onIndexModule`: index template
  validation (legacy, component and composable templates) builds a temporary index from the template's settings alone,
  without the providers, so a template may enable Aspen without naming the store type, and the provider fills it in
  when an index is created from it.
  Copy-free replicas: the provider also adds `index.replication.type: SHARED_STORE` to a new Aspen
  index that names no replication type, and refuses an explicit other one (`index.aspen.enabled requires
  index.replication.type = SHARED_STORE (or unset), not <type>`); `onIndexModule` refuses an enabled index with another
  type (the reindex message above: an index created before copy-free replicas) and `SHARED_STORE` without
  `index.aspen.enabled`. `AspenDirectoryFactory.isStoreShared` is true, which OpenSearch's `IndexModule` requires for
  `SHARED_STORE` (and the reverse). The fork's `MetadataCreateIndexService.updateReplicationStrategy` keeps a
  `SHARED_STORE` the provider added, so the cluster default `cluster.indices.replication.strategy` does not replace it.
  Templates: a template that omits the replication type works, the provider adding `SHARED_STORE` when an index is
  created from it. A template that sets `index.replication.type: SHARED_STORE` without `index.store.type: aspen` is
  refused: template validation builds its temporary index without the plugin's provider, so the store type is
  OpenSearch's default, which is not shared, and `IndexModule` refuses `SHARED_STORE` on it.
- **Node settings (implemented).** All node-scoped, not dynamic (`AspenNodeSettings`):
  - `aspen.client.config`: path of an Aspen client config file, as Aspen's command-line client takes, under the
    node's config directory: relative paths resolve against it, and a path outside it (absolute, or escaping it with
    `..`) fails node startup with an `IllegalArgumentException` naming the setting, as OpenSearch lets a plugin read
    files only there (Runtime permissions below). Empty (the default): the node has no Aspen client.
  - `aspen.index.metadata_allocator`, `aspen.index.content_allocator`: the allocators new shard indexes are created
    on, as `pool:<uuid>` or `group:<uuid>`. Required when `aspen.client.config` is set: a missing or malformed value
    fails node startup, naming the setting (an unreachable Aspen system does not: see below).
  - `aspen.index.chunk_size`: new shard indexes' chunk size, default `8mb` (`IndexConfig`'s default).
  - `aspen.cache.memory_size`, `aspen.cache.disk_size`, `aspen.prewarm.max_bytes`, `aspen.prewarm.timeout`: the block
    cache and warming (see "Caches and warming").
  - `aspen.node.tier`, `aspen.mirror.serve_first`, `aspen.mirror.wait_timeout`: the node's tier and its mirrors (see
    "Hot and warm tiers").

  Operational requirement: every node that may host Aspen shards, or be elected cluster manager, needs these settings,
  with the same values (see Operational requirements below).
- **One client per node (implemented).** `createComponents` validates the node settings (a malformed allocator or
  chunk size fails node startup: that is configuration) and, if `aspen.client.config` is set, starts connecting in the
  background, never blocking startup. The connection is one shared, memoized attempt (`AspenNodeConnection`) to open
  the client as Aspen's command-line client does (`ClientSession.open` then `ClientSession.createAspenClient`, which
  fetches the bootstrap config, then `NetworkPlugin.startIoThread(client)`, which gives the network the client its
  pool and host lookups use: without it nothing but the bootstrap pool can be reached, which only the run against a
  real Aspen system showed). An Aspen system that is unreachable while the cluster starts therefore keeps only
  Aspen shards down, not the nodes (cluster managers included) nor other indices: a failed attempt is logged at warn
  with its cause, and replaced by a new attempt on the next demand, no sooner than 5 s after the failure. If anything
  fails once the client exists (`startIoThread` included), the attempt releases the client and its QUIC network before
  failing, so retries leak nothing. A shard waits up to 2 s for an attempt in progress (see Shard to Aspen index: it
  waits on the cluster applier thread), then fails with an `IOException` saying the node cannot reach the Aspen system
  of `aspen.client.config` and the last cause (or that there was no connection within the wait); the attempt goes on in
  the background, and OpenSearch's allocation retries try the shard again. The connected client is held in an
  `AspenNode` with the shard index configuration, the directory options and the plugin's pool of daemon threads (a
  cached pool, as lucene-aspen's blocking calls must not starve the context their callbacks need), which runs the
  attempts and is the directories' `ExecutionContext`; a failure none of its callbacks handled is logged through
  log4j at warn, not printed to stderr. `AspenEnginePlugin.aspenNode()` is the accessor off the applier thread (index
  deletion, on the `generic` pool), waiting up to 30 s for an attempt in progress; the directory factory uses the same
  connection with the applier's 2 s. Crash-only: `Plugin.close` releases the client and its network if they
  connected, best-effort, and nothing depends on it. `newAspenNode` is the overridable factory method tests replace to
  use an in-memory Aspen system's client.
- **Shard to Aspen index (implemented).** Each shard's Aspen index is named `opensearch/<index UUID>/<shard number>`
  in lucene-aspen's registry namespace; an index UUID is never reused, so names never collide across an index's
  lifetime or across clusters sharing an Aspen system. `newDirectory` opens the index, creates it on `NoSuchIndex`,
  opens again if the create loses a race (`IndexNameInUse`), and returns `AspenDirectory.open(index, options)`. It
  never wipes: whether a shard is new or restarting is OpenSearch's recovery's call (`StoreRecovery` cleans an existing
  index on an `EMPTY_STORE` recovery). It runs on the cluster applier thread, and a node that takes longer than
  `cluster.follower_lag.timeout` (90 s) to apply a cluster state is removed from the cluster, so it is bounded well
  below that (`AspenDirectoryFactory`'s constants, which the plugin's `aspenApplierConnectWait` and `aspenOpenTimeout`
  return and tests override): at most 2 s waiting for the node's connection to Aspen (`ConnectWait`), and at most 10 s
  for opening or creating the index and opening its directory together (`OpenTimeout`; each Aspen step is also bounded
  by `ioTimeout`, 60 s by default, far longer). Past the latter it fails the shard with an `IOException` naming the
  timeout; the open goes on in the background, and a directory it opens after all is closed, releasing its lease.
  `AspenDirectory.open`, which blocks until the directory's lease is in place, runs on daemon threads of its own
  (`aspen-directory-open`), off the node's `ExecutionContext`, whose threads that lease's work may need.
  Failures are `IOException`s; on a node without `aspen.client.config` it fails the shard with an
  `IllegalStateException` naming the setting. OpenSearch retries a failed shard up to `index.allocation.max_retries`
  (5) times, each retry following the previous failure at once, so an Aspen outage longer than those attempts leaves
  the shards unassigned until an operator runs `POST _cluster/reroute?retry_failed=true` once Aspen is back.
  `newFSDirectory` is unsupported for this store type.
- **Directory options (implemented).** lucene-aspen's defaults, with `holder` the node id (`NodeEnvironment.nodeId()`),
  so leases name the node, the node's block cache and warming limits (see "Caches and warming"), and
  `lockWait = leaseExpiry + leaseRenewInterval` (35 s). It matters only at an equal
  primary term (see "Promotion"): a higher term takes `write.lock` at once. After a crash, the node's old lease holds
  `write.lock` until it expires, but a restarted node's shards are reallocated at a raised term and take it at once. An
  equal-term takeover (an aborted relocation hand-off whose target died holding the lock) waits the lease out in
  `obtainLock`, within `lockWait`, instead of failing allocations until OpenSearch's retries
  (`index.allocation.max_retries`) run out.
- **Remote data (implemented).** `AspenDirectoryFactory.isDataRemote` is true, through the fork's extension point
  (above), so the shard's state is persisted as `REMOTE` and a restarted node does not look for a local Lucene index.
- **Restarts (implemented, tested).** A node keeps only each shard's `_state` (the `REMOTE` shard state and the
  retention leases) on its disk, and on a hot node a mirror that recovery never reads; never a translog file, and
  nothing it needs: by default a stopped or crashed node's primaries are allocated on other nodes at once (see "Lost
  primaries" below), so a node coming back finds them gone and its old local shard directories are cleaned up, the Aspen
  indexes untouched. A full-cluster restart is no different by default: once a cluster manager has recovered the cluster
  state, the shards allocator places every Aspen primary on whichever data nodes have joined (throttled by
  `cluster.routing.allocation.node_initial_primaries_recoveries`), with new allocation ids at raised terms, and
  rebalances them, copy-free, as the other nodes join; shards do not go back to the nodes that held them. What follows
  is the path with `index.shared_store.allocate_lost_primary: false`, as in stock OpenSearch. When the node restarts,
  the gateway reports its copy (allocation id, in sync) without opening anything local, the primary allocator gives the
  shard back to it, and the `EXISTING_STORE` recovery opens the same Aspen index (`opensearch/<uuid>/<shard>`): the last
  Lucene commit from the `AspenDirectory`, then the operations above it replayed from the Aspen translog. After a clean
  stop `write.lock` is free at once (`AspenDirectory.close` releases its fence and deletes the lease). After a crash the
  dead process's lease still holds it until `leaseExpiry` after its last renewal; the restarted node's recovery runs at
  a primary term the reallocation raised, so it takes the lock at once, without waiting for the lease (only an
  equal-term takeover waits it out, within `lockWait`, see Directory options), and the shard comes back with no failed
  allocation and no `_cluster/reroute?retry_failed` (`AspenRestartSuite` checks that no copy of the index ever shows a
  failed allocation in the cluster manager's routing table across the crash and restart). No cluster-applier-thread path
  takes `write.lock` on an Aspen store: checked by an assertion on the thread name in every `obtainLock` of the restart
  tests (through the store's directory and the translog provider's), which never fired; every `write.lock` was taken on
  a `generic` thread (recoveries). Only `newDirectory`, which opens the Aspen index without a lock, runs on the applier
  thread.
- **Lost primaries (implemented, tested).** With no replica, a primary whose node is lost is allocated on another
  eligible node at once (the fork's `index.shared_store.allocate_lost_primary`, on by default; fork section). Its
  `EXISTING_STORE` recovery is a restart's, on another node: it opens the Aspen index, takes `write.lock` at the raised
  term without waiting for the lost node's lease, and replays the translog. `AspenLostPrimarySuite` crashes a node
  holding shards of a zero-replica index and checks the index goes green on the other nodes with every acknowledged
  document, no `write.lock` wait (a few milliseconds; green came about 0.3 s after the crash on an idle machine) and no
  failed allocation, and takes writes; that the crashed node rejoins
  without a second primary and with the Aspen indexes intact; that with the setting off the shard stays red until it is
  turned on; and that a closed index's shard is reallocated and the index opens with every document.
  `AspenRestartSuite` and `AspenDeletionSuite` turn the setting off, as they test a node coming back or a shard left
  unassigned.

  Such a primary is placed as a new primary is, under every allocation decider and never force-allocated: where the
  gateway allocator would force a primary back onto the node holding its copy when the deciders refuse it, these stay
  unassigned. So while `cluster.routing.allocation.enable` (or the index's `index.routing.allocation.enable`) is `none`
  or `new_primaries`, while allocation filters exclude every live node, or while every node is past the low disk
  watermark (which exempts only new, empty primaries), a lost Aspen primary stays red, even once its node returns, and
  is placed as soon as the deciders allow (`SharedStorePrimaryAllocationTests` in the fork pins the `enable` case). For
  restarts, use `cluster.routing.allocation.enable: primaries`, not `none` or `new_primaries`, or turn the setting off
  for the stock behaviour.

  OpenSearch's explicit allocation commands act on the Aspen index as they act on a local copy. An `EMPTY_STORE`
  recovery (a new shard, or `allocate_empty_primary`) discards the Aspen data: `Store.createEmpty` writes an empty
  commit over the Aspen index and the translog provider starts a new, empty history, so the shard's documents are
  gone, as a local copy's would be. `allocate_stale_primary` recovers the Aspen index as it is (`EXISTING_STORE`, with
  a new history UUID), translog replay included; as every copy of a shard is the one Aspen index, the "stale" copy is
  in fact the latest, and nothing in Aspen is lost.
- **Relocation (implemented).** No allocation decider of the plugin's: Aspen shards move as any shard does (a reroute
  `move`, an allocation filter draining a node, the balancer), as a copy-free hand-off; see "Relocation" under
  "Copy-free replicas, promotion and relocation". (Until copy-free replicas, an `AspenRelocationDecider` refused it.)
- **Deleting Aspen indexes (implemented).** Driven only by the elected cluster manager, from cluster state, so it
  survives crashes and cluster-manager failover; a node dropping a shard (relocation, a node leaving) deletes nothing.
  Every node registers an `AspenIndexCleaner` (`ClusterStateListener`, in `createComponents`, whether or not the node
  has a client), which acts only while its node is the elected cluster manager:
  - Index tombstones carry no shard count, so the plugin keeps a `Metadata.Custom`, `AspenDeletions` (type
    `aspen_deletions`): the deleted Aspen indices awaiting deletion of their Aspen indexes, as index UUID to shard
    count. It is registered through `getNamedWriteables` (the custom and its `NamedDiff`) and `getNamedXContent`, its
    context is `API_AND_GATEWAY` (persisted with the global metadata across full cluster restarts, and returned by
    the cluster state API under `metadata.aspen_deletions`, so operators can see the deletions pending; not in
    snapshots), and its minimal supported
    version is 3.0.0 (every node of a cluster on the fork is at least 3.0). The fields of its x-content are
    `{"pending": {"<uuid>": <shards>, ...}}`.
  - When an applied cluster state deletes `index.aspen.enabled` indices (`ClusterChangedEvent.indicesDeleted`, with
    the shard count from the previous state's `IndexMetadata`; indices deleted while the previous state was not yet
    recovered have none and are skipped), the cleaner submits one `ClusterStateUpdateTask` adding them (skipping any
    whose UUID is an index of the state it runs on). If it fails with `NotClusterManagerException`, or any failure
    once the node is no longer cluster manager, the cleaner gives up, logging at info that it leaves them to the next
    cluster manager: that is the known gap (Open work), as the next one applied the deletion as a follower. Any other
    failure is resubmitted after a backoff (1 s doubling to 30 s, logged at warn), never at once: on a step-down the
    master service fails tasks at once while the applied state still shows the node as cluster manager, which would
    otherwise make a tight loop.
  - A pending entry whose UUID is an index of the cluster state again (a dangling index imported, which keeps its
    UUID) is dropped from `AspenDeletions` (logged at warn), any deletion of it running on this node stops at its next
    step, and its Aspen indexes are kept, as a live index's shards use them.
  - For each other pending entry not already being deleted on this node (an in-memory map, cleared when the node stops
    being cluster manager), on the `generic` pool (never the applier thread, as `aspenNode()` may wait up to 30 s for
    Aspen), it deletes `opensearch/<uuid>/<n>` for every shard number with `AspenIndex.delete`. `NoSuchIndex` counts
    as done; a done shard is not tried again. The delete is unforced, retried every second while `IndexInUse` (a
    shard still closing holds its lease, as does a crashed node's lease until it expires), until `leaseExpiry + 5 s`
    have passed since this node first saw the entry (`AspenIndexCleaner.ForceMargin`), then forced: OpenSearch has
    deleted the index, so fencing a straggler that has not noticed is correct (logged at info). Any other failure,
    an unreachable Aspen system included, is retried with backoff from 1 s doubling to 30 s, indefinitely, logged at
    warn. When every shard is done it logs `deleted the Aspen indexes of index [<uuid>]` at info and submits a task
    removing the entry, and forgets the entry once that state is applied. Both tasks are idempotent: adding a pending UUID or removing an absent one leaves the state unchanged.
  - A newly elected cluster manager processes every entry already pending (after a failover or a full restart),
    starting its own force clock, as leases may still be live; shards already deleted fail `NoSuchIndex` at once. A
    deletion started under an earlier term of the node as cluster manager stops at its next step and submits nothing.
  - A cluster manager without `aspen.client.config` warns once per entry, naming the setting, and tries again on the
    next cluster state change. Operational requirement (as above): every cluster-manager-eligible node needs the
    client settings.

  `AspenDeletionSuite` (short leases: 3 s expiry) deletes an index and finds every shard's Aspen index gone and the
  entry removed; does the same with one shard unassigned (its node stopped); stops the elected cluster manager while a
  crashed node's lease keeps a deletion pending (five nodes, so a majority remains), and the new cluster manager
  completes it; deletes past a straggler's renewing lease with a forced delete, about `leaseExpiry + 5 s` (8.1 s)
  after the deletion; and deletes a non-Aspen index together with an Aspen one, adding only the Aspen one's entry.
  `AspenIndexCleanerSuite`, over a `ClusterService` that only records the tasks submitted to it, checks that
  `NotClusterManagerException`, or a failure once the node is not cluster manager, ends the add task, that another
  failure resubmits it after about a second and not at once, and that an entry whose index is in the state again is
  dropped without its Aspen indexes being touched.
- **End-to-end tests (implemented).** `TestCluster` runs a few OpenSearch nodes
  (`MockNode`s) in the test JVM over one in-memory Aspen system, which `TestAspenPlugin`'s `newAspenNode` finds through
  a test-only node setting (`aspen.test.system`, an id in the `TestAspenSystems` registry); the node's
  `aspen.client.config` is a dummy, as only its being set matters. OpenSearch's `InternalTestCluster` is not used: it
  needs OpenSearch's randomized runner (see `EngineFixture`). The runner's jar, and Lucene's test framework, which needs
  it, are left off the test classpath: with the runner's jar present, OpenSearch's `Randomness` takes its randomness
  from the runner's context and fails on every node thread, as none runs under the runner. `AspenClusterSuite` checks
  that an `index.aspen.enabled` index gets the `aspen` store type, an Aspen index per shard and no local Lucene files,
  that its documents are found by search and get, and that other indices are unaffected. `AspenRestartSuite` restarts
  a node holding a shard (not the cluster manager, so three nodes keep a cluster manager) cleanly and after a simulated
  crash, with 3 s leases: `TestAspenPlugin` wraps each directory in a `FilterDirectory` registered under the node, and
  `TestAspenSystems.crash` stops its lease renewal and makes it fail writes (so closing the node cannot commit, as a
  dead process would not) and release nothing on close, leaving the fence held. Each restart gets every document back
  (after the crash, unflushed ones from the translog), on the same node, without a reroute.
- **Test timing under load.** `sbt test` runs every suite at once in one JVM, and each suite's in-memory Aspen system
  runs on a single thread (the suite's serial execution context), so with the machine loaded every Aspen operation
  slows: a primary's refresh of 20 documents (Lucene's flush of the segment into Aspen, then the publish) takes about
  0.3 s alone and has taken 4.5 s in the full run, as it does with a CPU burner beside a suite run alone. The scheduled
  refresh itself still starts within the refresh interval, and replicas still show it within about a second of the
  primary. Tests therefore bound only what the design promises: replicas within two refresh intervals of the
  primary's refresh, measured from it, while the primary's own refresh gets a wide limit
  (`AspenOpenSearchSuite.PrimaryRefreshLimit`); a successful `obtainLock` within `lockWait` plus one attempt
  (`obtainLockLimit`); and leases no shorter than 3 s, as renewals have stalled for 1.5 s (10 s in
  `AspenPrimaryEngineSuite`, whose engines' leases have lapsed at 3 s). A primary moved under continuous indexing gets
  90 s to settle, and the writes meeting its hand-off 90 s each, as it has taken 35 s in the full run.
- **Runtime permissions (implemented).** OpenSearch 3.x runs on JDK 21 or later and no longer uses Java's security
  manager (deprecated for removal, and gone from JDK 24); in its place the distribution starts with OpenSearch's Java
  agent (`-javaagent:agent/opensearch-agent.jar` in `jvm.options`,
  `libs/agent-sm` in the fork), which enforces each plugin's `plugin-security.policy` on socket connects
  (`SocketChannel` and `Socket`, not UDP `DatagramChannel`s), file operations (`Files`, `FileChannel`,
  `FileSystemProvider`) and `System.exit`/`Runtime.halt`; the agent checks no other kind of permission. Running the
  plugin against an Aspen system (`scripts/check-plugin-aspen.sh`) found one denial, and the policy grants exactly it:
  - `java.net.SocketPermission "*", "connect,resolve"`: the client's HTTP fetch of the bootstrap config from an Aspen
    host (`Denied access to: 127.0.0.1:<http-port>`). Any host, as Aspen's hosts are whatever the client config and
    the bootstrap config name. Aspen's data traffic is QUIC over UDP, which the agent does not check.
  - Reading the client config file needs no grant while it is under the node's config directory, which OpenSearch lets
    every plugin read (`path.conf`, `read,readlink`). Whether the agent would deny reading one elsewhere was not
    tested: the plugin refuses an `aspen.client.config` outside the config directory at node startup instead (Node
    settings above).
  - Writing the client config file is **not granted**. Aspen's client rewrites the file when the bootstrap config's
    host list differs from the cached one; under OpenSearch that write is denied (`Denied WRITE access to file:
    .../config/atomic-...`, checked by listing a dead host in the file), and Aspen prints only a warning (`could not
    update cached bootstrap hosts`) and keeps running on the fetched list. The cost: after Aspen's hosts change, the
    file's `bootstrap-hosts` is not refreshed, so operators keep at least one live host in it. Granting write to the
    config directory would let the plugin rewrite any of the node's configuration.
- **Native libraries (checked).** In the run against a real Aspen system, Netty's QUIC library (quiche, without which
  Aspen's client cannot start: `QUIC is not available on this platform`), Netty's epoll transport and zstd-jni (from
  OpenSearch's `lib/`) were all loaded in the node's process (`/proc/<pid>/maps`). Netty extracts its libraries from
  the plugin jar's `META-INF/native/` into OpenSearch's temp directory, which OpenSearch lets plugins write, and needs
  no grant. The assembly first discarded `META-INF/native/` with the rest of `META-INF/`, which only that run showed;
  `build.sbt` now keeps it.
- **A real Aspen system (implemented).** `scripts/check-plugin-aspen.sh <opensearch-checkout> <aspen-checkout>`
  bootstraps a one-host Aspen system with the Aspen checkout's `aspen` launcher (ports 47750 UDP, 47751 and 47752 TCP,
  away from Aspen's defaults), creates a replicated pool for shard indexes, installs the plugin zip into two copies of
  the fork's local distribution and starts two nodes, a warm cluster manager (ports 19210 and 19310) and a hot data node
  (19211 and 19311, `aspen.node.tier: hot`), each with `aspen.client.config` (the bootstrap's client config, copied into
  the node's config directory) and both allocators set to the pool. It then creates an `index.aspen.enabled` index (two
  shards, one replica), waits for green, checks the `aspen` store type and the `SHARED_STORE` replication type, indexes
  and searches documents, and requires a search with `preference=_replica` to find as many as one with
  `preference=_primary` within 10 s of a `refresh=true` bulk request (the replicas catch up by polling Aspen; a run took
  about half a second). It checks that no local `index` or `translog` directory exists under either node's shard paths,
  that the hot node has downloaded mirror files under both of its shard folders (`aspen-mirror`, within 30 s) and the
  warm node has no mirror folder, takes a snapshot of the index into a file system repository (`path.repo`) and requires
  it to succeed with no failed shard, restores it under a new name and requires the restored index green, `aspen` and
  `SHARED_STORE`, with every document found on its primaries and its replicas, no local `index` or `translog` directory,
  and a write accepted, then deletes it (and later requires the cleaner's log line for it too). It checks that quiche is
  loaded (and reports epoll and zstd-jni), deletes the original index, waits for its `aspen_deletions` entry to appear
  in the cluster state API (or for the cleaner's `deleted the Aspen indexes of index [<uuid>]` log line, should the
  deletion finish between two polls) and then to go, and requires that log line; it fails if the index's UUID could not
  be read, as every check matching on it would then pass vacuously. It fails on any `Denied` or `SecurityException` in
  either node's logs. It refuses to start if any of its ports is in use (an Aspen host or node there is someone else's),
  keeps everything in a temporary directory, and stops every process on exit. Like `check-plugin-loads.sh`, it uses
  whichever local distribution of the fork was built last (`localDistro`'s, or the linux tar's install), judged by its
  server jar, so a stale one left by an older build is not picked. Run it after `sbt pluginZip` and after any change to
  the client path, the policy or dependencies.
- **Operational requirements.**
  - Every node of the cluster runs the plugin, whether or not it hosts Aspen shards: the `aspen_deletions` custom is
    part of the cluster state on the wire, and a node without the plugin cannot read it.
  - Every node that may host Aspen shards, or be elected cluster manager, has `aspen.client.config` and the allocator
    settings, with the same values, and every node uses the same lease options and Aspen settings: the deletion's force
    deadline is the cluster manager's own `leaseExpiry` plus a margin, which is safe only if no node's leases are
    longer.
  - The client config file lives under the node's config directory (anything else fails node startup) and holds at
    least one live Aspen host (Runtime permissions above).
  - After an Aspen outage longer than a shard's `index.allocation.max_retries` allocation attempts, its shards stay
    unassigned until `POST _cluster/reroute?retry_failed=true` (Shard to Aspen index above).
  - Direct memory covers `aspen.cache.memory_size` (256 MiB by default) besides Netty's buffers, and data nodes with
    `aspen.cache.disk_size` set have that much disk free under their first data path (see "Caches and warming").
  - Hot nodes (`aspen.node.tier: hot`) need local disk for the full size of the Aspen shards they host, below the
    high disk watermark: past it their mirrors stop downloading and serve the rest remotely (see "Hot and warm
    tiers"). Hot and warm nodes also carry the node attribute the operator's allocation filters use.
- **Known limitations.**
  - `RemoveCorruptedShardDataCommand` (`opensearch-shard remove-corrupted-data`) rewrites the shard's state file
    with the default `IndexDataLocation.LOCAL`, as it does for searchable snapshot indices (existing OpenSearch
    behaviour). Run on an Aspen shard, it makes the gateway look for a local Lucene index, find none and reject the
    copy. It has nothing to repair on an Aspen shard anyway.
  - Opening a shard's directory runs on the cluster applier thread (`newDirectory`): each shard may wait up to 2 s for
    a connection attempt in progress, then up to 10 s for the open or create, so an Aspen system that is slow or
    unreachable holds up cluster state application on that node by up to 12 s per shard the cluster state starts there
    (Open work). Within 5 s of a failed connection attempt, it fails at once instead.
  - Aspen's client logs to stdout, not through log4j, and OpenSearch captures a plugin's stdout as `[stdout]` lines at
    INFO in the node's log: noisy, and coloured with ANSI escape codes.
  - Nothing keeps Aspen shards off nodes without `aspen.client.config`: one placed there fails, and allocation retries
    elsewhere until `index.allocation.max_retries` runs out (an allocation decider could refuse such nodes; not
    planned yet, as the operational requirement above covers it).

## Caches and warming (implemented)

OpenSearch serves hot data from local disk and caches remote data on disk (its warm tier). Here every shard on a warm
node (the default) reads in lucene-aspen's remote mode, through a block cache with an optional disk tier: the
counterpart of the warm tier (hot nodes are in "Hot and warm tiers"). Every copy warms the segments a refresh adds
before searches see them. See
`docs/superpowers/specs/2026-12-14-caches-and-prewarming-design.md`.

- **Node settings (implemented).** Node-scoped, not dynamic (`AspenNodeSettings`):
  - `aspen.cache.memory_size` (default `256mb`, `BlockCache.DefaultMaxBytes`; must be positive): the cache's
    off-heap memory tier.
  - `aspen.cache.disk_size` (default `0b`: no disk tier): the bound of the disk tier.
  - `aspen.prewarm.max_bytes` (default `64mb`) and `aspen.prewarm.timeout` (default `5s`): lucene-aspen's
    `PrewarmOptions` limits per warm, on primaries and replicas; either at zero disables warming. The warmed
    extensions are lucene-aspen's default list.

  On a node without `aspen.client.config` they have no effect, and a warning at startup names those set.
- **One cache per node (implemented).** With neither cache setting set, shards use lucene-aspen's JVM-wide
  `BlockCache.shared`, as before (several nodes in one JVM, as test clusters run, share it). With either set,
  `AspenNodeCache.build` gives the node its own `BlockCache`, built once in `createComponents` on a node with
  `aspen.client.config`, before the connection starts: not per connection attempt, as a retry would find the disk
  tier's lock held by the failed attempt's cache. Every `AspenNode` the connection builds puts it and the prewarm
  options into its `DirectoryOptions` (`AspenEnginePlugin.nodeDirectoryOptions`). `Plugin.close` closes it
  best-effort; crash-only, nothing depends on it (the OS drops a dead process's disk tier lock, and the tier's next
  open rescans its folder).
- **The disk tier (implemented).** Under `<first node data path>/aspen-cache` (`nodes/0/aspen-cache` under
  `path.data`), beside OpenSearch's own file cache folder (`cache`), one per node, and only on nodes with the data role
  (others read no blocks; the setting is logged as ignored there). No `plugin-security.policy` grant is needed:
  OpenSearch's policy lets all code read and write under `path.data` (`OpenSearchPolicy`'s data path permission),
  which `scripts/check-plugin-aspen.sh` confirms by running its data node with a disk tier. OpenSearch's start-up
  checks for stray shard data and `opensearch-node repurpose` look only at the node path's `indices` (and the latter
  `cache`) folders, so they ignore `aspen-cache`; a node repurposed away from the data role keeps the folder until an
  operator removes it, which is safe whenever the node is down (it is a cache).
- **Start-up checks (implemented).** `aspen.cache.memory_size` larger than the JVM's direct memory limit
  (`JvmInfo`'s, which OpenSearch's JVM ergonomics set to half the heap unless configured) fails node startup naming
  the setting: the off-heap cache counts against it, and Netty shares it. Over half of it is logged at warn; a limit
  reported as 0 (unknown) skips the check. A disk tier that cannot be opened (`DiskCacheInUse`, an I/O failure) fails
  startup too, naming `aspen.cache.disk_size` and the path.
- **Warming on replicas (implemented).** `AspenNrtReaderManager` warms every reader it opens, the first one whole,
  within the directory's `prewarm` limits (see "The replica engine").
- **Warming on primaries (implemented).** `AspenPrimaryEngine` adds a refresh listener on its INTERNAL reference
  manager, after the publishing listener, so a refresh is published to replicas before it warms. It warms only within
  a refresh of the EXTERNAL manager (searches' readers; a listener there marks the thread): `InternalEngine`'s external
  manager refreshes the internal one, then swaps its reader in, so the warm completes before searches see the reader.
  Internal refreshes of their own (a flush, a realtime get or `_update`, the end of translog recovery, a shard's close)
  do not warm: no search sees their reader, and the next external refresh warms what they brought, as it compares
  with the last reader warmed, not the previous internal one. Each warm calls `Prewarm.warm` on the unwrapped readers
  (`FilterDirectoryReader.unwrap`: OpenSearch's wrappers have `FilterLeafReader` leaves, and `Prewarm` recognises only
  `SegmentReader`s). The engine keeps a reference to the last reader warmed until a newer one replaces it or the
  engine closes or fails; a refresh whose publish threw before the warm listener ran is covered by the next warm. The
  previous reader a warm compares with needs no reference of its own: it is the external manager's current reader,
  which the external refresh running the warm holds until it returns, even if the engine fails meanwhile.
- **The first warm (implemented).** The first warm after the engine opens (a restart, a promotion or relocation)
  covers the whole index within the limits, as a replica's first reader does, and runs in the background
  (`aspen-first-warm` daemon threads), holding its own reference to the reader: the fork's shared-store engine swap
  refreshes (`reset_engine`) inside a promotion's or relocation hand-off's pause, which must not wait for a whole-index
  warm. Searches may meet cold segments until it finishes; on a promoted replica or a relocation target most blocks
  are already in the node's cache, from serving as a replica. Refreshes while translog recovery is pending do not
  warm. With warming disabled no listener is registered. A warm's failures are logged by `Prewarm`; one that reaches
  the listener from a warm run in the refresh (`AlreadyClosedException` from a closing directory) releases the reader
  and fails the refresh, and one from the background warm is logged at debug. An interrupted warm in the refresh is
  skipped, keeping the thread's interrupt: its new segments stay cold, and the engine stays open.
- **Cost.** A refresh of searches' readers that brings new segments waits for their warm, up to
  `aspen.prewarm.timeout`; its new segments are small, so a warm normally costs a few Aspen round trips, and the full
  timeout is reached only when Aspen itself is slow. Flushes, realtime gets and recoveries never wait for a warm. In
  remote mode the warmer opens each warmed file once more than the segment reader (lucene-aspen's cost of warming).

## Copy-free replicas, promotion and relocation (implemented)

Every copy of a shard is the one Aspen index. Aspen indices use the fork's `SHARED_STORE` replication type (see
"OpenSearch fork"): the primary is the index's one writer (`write.lock`) and publishes each refresh with
`AspenNrtPublisher`; a replica opens the same index read-only through `AspenNrtReaderManager`, receives no operations
and copies no files. A promoted replica takes `write.lock` on the directory it already has open, replays the shared
translog above the last commit and becomes the primary; a relocation hands the writer role from source to target the
same way, without waiting. Specified in docs/superpowers/specs/2026-12-14-copy-free-replicas-design.md; failover without
waiting for the old primary's lease is specified in docs/superpowers/specs/2026-12-14-writer-failover-design.md. "A
different replication model" gives the operators' account of what this changes.

- **The primary publishes each refresh (implemented).** `AspenPrimaryEngine` extends `InternalEngine` (as the fork's
  `IngestionEngine` does) and adds a refresh listener to the internal reader manager (`getReferenceManager(INTERNAL)`).
  At the first refresh once the engine's translog recovery is done (`TranslogManager.ensureCanFlush` no longer throws)
  it builds an `AspenNrtPublisher` on the raw `IndexWriter` (`documentIndexWriter.getAccumulatingIndexWriter()`) and
  the shard's `AspenDirectory` (found under the store's wrappers as the translog provider finds it), which publishes
  the writer's point. Not before: a new primary's writer holds only the last commit and the part of the translog
  replayed so far, possibly far behind the point the previous writer published, and as lucene-aspen orders checkpoints
  by writer epoch, replicas would show it in place of that point (the publisher's constructor published at once, so a
  promoted primary's replicas went back to its last commit, often empty, until its replay ended:
  `AspenPrimaryEngineSuite` checks a new engine publishes nothing before its replay is done). The listener captures
  the processed local checkpoint in `beforeRefresh` (the
  listeners run inside the manager's refresh, before `lastRefreshedCheckpoint` moves, as `InternalEngine`'s own
  `LastRefreshedCheckpointListener` reasons) and publishes in `afterRefresh` when the reader changed, or when the last
  publish failed. Every operation up to the captured checkpoint is in the published point; later ones may be too.
  Each checkpoint's user data is the writer's last commit's (history and translog UUIDs among them) overlaid with
  `CheckpointUserData.encode`: `local_checkpoint` and `max_seq_no` both set to the captured checkpoint (a reader knows
  of nothing above it for certain) and `aspen.primary_term`, the term at the publish
  (`EngineConfig.getPrimaryTermSupplier`). `CheckpointUserData.decode` reads it back, and a commit's user data too
  (no term: `None`). A publish failing `WriterFenced` (another writer took `write.lock`) fails the engine and fails the
  refresh; any other publish failure is logged at warn and the refresh succeeds, the next one publishing again. The
  publisher is closed first in `close()` (the fork's relocation hand-off swaps the engine by closing it) and in
  `failEngine`, since `InternalEngine.closeNoLock` is final; a publish failing once the engine is closing or closed is
  logged at debug and ignored. Nothing depends on that close: the publisher's holds are in the writer and vanish
  with it.
- **The new primary fences the old one before reading its commit (implemented).** `InternalEngine`'s constructor reads
  the last commit (its unsafe-commit trim and its local checkpoint tracker) before its `IndexWriter` takes `write.lock`.
  On promotion the old primary may still hold the lock under a live lease (crashed, or partitioned yet reaching Aspen)
  while the new engine takes it; if the old writer committed a flush and trimmed the translog in that window, the new
  engine would open the newer commit with the older commit's checkpoint and replay a translog trimmed below it, leaving
  its processed checkpoint stuck. So `AspenPrimaryEngine`, before `InternalEngine`'s constructor runs
  (`AspenPrimaryEngine.fenceOtherWriters`, in the constructor's argument), sets the store's directory's lock token to
  the engine's primary term, takes `write.lock` through the directory and releases it at once. A higher term takes the
  lock at once, without a lease check, fencing a live holder; an equal term waits for a live holder's lease up to the
  directory's `lockWait`; a lower term fails `LockSuperseded` at once. lucene-aspen's takeover writes a new fence
  revision, and the release and the writer's own obtain only move it further, so the old holder's revision is superseded
  for good: its commits and translog appends fail `WriterFenced`, and the commit read afterwards is the last one it
  made. A failure to take the lock fails engine creation (`EngineCreationFailureException`), as the writer's own failure
  does. Between the release and the writer's obtain only another writer of the shard could take the lock, and the engine
  would then wait for it or fail, as without this step. A promoted primary therefore takes `write.lock` twice: at once
  because its term is higher, then at once again because the terms are now equal and the lock is released.
  `AspenEngineCrashSuite` covers the flush during the wait, which happens only at an equal term (an aborted hand-off),
  and a higher term taking the lock from a live engine; `AspenPromotionSuite` covers promotion after a primary's node
  crashes, with the default 30 s leases (every acknowledged write, unrefreshed and uncommitted ones included, is on the
  new primary; replica searches keep succeeding; no failed allocation; both of the new primary's `write.lock` takes
  within half of `lockWait`; the first write acknowledged well before the crashed node's lease could have lapsed).
  Alone, the promotion takes about 0.05 to 1 s from the crash to the first acknowledged write, and 7 s at most in the
  full test run, against a limit of 20 s; a crashed node restarted at the same shards is green again in about 0.2 to 0.4
  s, its `write.lock` takes within a few milliseconds.
- **Takeovers are ordered by primary term (implemented).** The shard directory's lock token is the primary term
  (`AspenDirectory.setLockToken`, set by `AspenPrimaryEngine.fenceOtherWriters` and `createNewHistory`, and, when the
  directory is created, by `AspenDirectoryFactory.newDirectory` to the index metadata's term for the shard, which
  every primary assignment raises and which is current when the shard is created). That first setting is for the
  `write.lock` takers OpenSearch runs itself on a new directory, which would otherwise hold token 0 below the fence's:
  a closed index's `NoOpEngine` (`ReadOnlyEngine` takes the lock), and a forced `allocate_empty_primary` or
  `allocate_stale_primary` (`Store.createEmpty` and `bootstrapNewHistory` run an `IndexWriter` before
  `createNewHistory`). `AspenRestartSuite` closes and reopens an index, and forces an empty primary on another node
  after a crash, with no lock wait. lucene-aspen takes the lock at once for a higher token, fencing a live holder,
  follows its old rules for an equal one, and fails `LockSuperseded` (an `IOException`, so
  `EngineCreationFailureException` for an engine) for a lower one. A directory refuses to lower its own token
  (`IllegalArgumentException`, also `EngineCreationFailureException`). What each case becomes:

  | Case | Terms | Behaviour |
  |------|-------|-----------|
  | Promotion after the primary's node crashed | new > old | Takes the lock at once, then replays the translog |
  | Promotion while the old primary is alive but partitioned | new > old | Takes the lock at once; the old primary's next write fails `WriterFenced` and fails its engine |
  | Primary allocated after a full cluster restart | new > old | Takes the lock at once (OpenSearch raises the term whenever it initializes a primary from unassigned) |
  | Relocation hand-off | equal | Source released the lock; target takes it at once |
  | Aborted hand-off, target died holding the lock | equal | Source waits out the target's lease (`lockWait`) |
  | Engine built from a stale cluster state | new < old | `EngineCreationFailureException` at once; the shard fails and the cluster manager acts on current state |

  `AspenEngineCrashSuite` covers the higher term (a live engine fenced, nothing it failed acknowledged) and the lower.
- **The replica engine (implemented).** `AspenEngineFactory` gives a read-only replica `AspenReplicaEngine`, an `Engine`
  modelled on `ReadOnlyEngine` and `NRTReplicationEngine` (`isReadOnlyReplica` is true, so the fork's
  `EngineBackedIndexerFactory` accepts it). It opens an `AspenNrtReaderManager` on the shard's own `AspenDirectory`
  (found as the translog provider finds it), so it shows the newer of the primary's latest published checkpoint and
  its newest commit, and never writes to the index nor takes `write.lock`. A `ReferenceManager` over it, in the same
  file, wraps each new reader as `ReadOnlyEngine` does (`SoftDeletesDirectoryReaderWrapper`, then
  `OpenSearchDirectoryReader.wrap`), warms it with the config's warmer, and is what both searcher scopes use; the
  config's internal refresh listeners are wired on it, as `NRTReplicationEngine` wires them (the external ones, for
  `wait_for` refreshes, are the primary's concern). `refreshNeeded` is always true, so the scheduled refresh polls Aspen
  through `maybeRefresh` (which skips the poll if a refresh is already running; the refresh itself does blocking Aspen
  I/O); `refresh(source)` refreshes blocking, which the fork's forced sync of a
  shared-store recovery target relies on. Each new reader fast-forwards a `LocalCheckpointTracker` to the local
  checkpoint (and max sequence number) of its user data (`CheckpointUserData.decode`), never backwards; the persisted
  checkpoint is the processed one, as the data is durable in Aspen, and `getSeqNoStats` reports both. The last synced
  global checkpoint is read with the translog provider's `readLastSyncedGlobalCheckpoint` (the log's read-only view, no
  lock), for the translog history the shown point names, at open and after each refresh. A failing refresh (Aspen
  unreachable) or global-checkpoint read is logged at warn and keeps the current reader or value: it never fails the
  engine. `index`, `delete` and `noOp` throw `UnsupportedOperationException` (`a shared-store replica receives no
  operations`); the translog manager is a `NoOpTranslogManager`; `flush`, `forceMerge`, `writeIndexingBuffer` and
  `fillSeqNoGaps` do nothing; `acquireLastIndexCommit` and `acquireSafeIndexCommit` read the newest commit at the call,
  holding nothing but a store reference, so nothing stops a writer deleting its files; while a promoted replica or a
  relocation target becomes writeable, the fork refuses them until the new engine exists, then acquires them from it,
  whose deletion policy holds them (fork section, "Promotion and relocation"). Closing closes the reader manager only;
  nothing depends on it, as readers' open files are registered under the directory's lease. Segments and completion
  stats come from OpenSearch's own code, which the fork opens to engines outside its package: `segments` is
  `Engine.getSegmentInfo` over the shown reader's `SegmentInfos` (as `NRTReplicationEngine`), and completion stats a
  `CompletionStatsCache` registered as a refresh listener on the reader manager.
- **Polling and lag (implemented).** A replica learns of the primary's refreshes only by polling: the fork never lets
  a shared-store replica go search-idle, and its scheduled refresh (`index.refresh_interval`, 1 s by default) calls the
  replica engine's `maybeRefresh`, which lists the index's file table and reads the latest published checkpoint. A
  refresh on the primary at time t is published at t plus the publish, and a replica shows it at its next poll: up to
  one refresh interval behind the primary, plus the publish and the reader's open (`AspenReplicaClusterSuite`: every
  replica within two intervals). An explicit `_refresh` reaches replicas too (the refresh action stays
  `FULL_REPLICATION`), as does the forced refresh at the end of a replica's recovery. With `index.refresh_interval: -1`
  nothing polls: replicas keep showing the same point until an explicit `_refresh` (or a recovery's forced refresh),
  however far the primary has gone.
- **Refresh semantics (implemented).** A write with `refresh=true` or `refresh=wait_for` is searchable on the primary
  when it is acknowledged, and on replicas at their next poll, as under OpenSearch's segment replication: replicas get
  no post-write refresh (they receive no operations), and `wait_for` waits on the primary's refresh listeners only.
  Realtime get, multi get and term vectors route to the primary, so they see every acknowledged write.
- **Promotion (implemented).** When the cluster manager promotes a replica (its primary's node left or failed the
  shard), the fork's `resetEngineToGlobalCheckpoint` neither syncs nor flushes the replica engine (it has nothing to
  flush), reads the global checkpoint from the shared translog through the translog provider, and `AspenEngineFactory`
  builds an `AspenPrimaryEngine`: it fences the old primary (above) at once, whether it crashed or is only partitioned,
  and replays the whole translog above the last commit (operations already in Lucene are skipped). Under
  `Durability.REQUEST` every acknowledged write was a fenced `AspenLog` append before its acknowledgement, so the new
  primary has all of them, unrefreshed and uncommitted ones included. While it takes the lock (at once at a higher term)
  and replays, the promoted copy keeps its replica engine (the fork's reset, above), so its searches keep showing the
  last published point it had, never the older newest commit (`AspenPromotionSuite`: a promoted copy searched through
  the takeover never shows fewer documents than were published). The other replicas show the old primary's last
  published point until the new primary's first publish, once its replay is done. An old primary still alive (a
  partition) is fenced: its next append, commit or publish fails `WriterFenced` and fails its engine. If the new engine
  cannot take the lock (only at an equal term, within `lockWait`; a lower term fails at once), the engine reset fails
  the shard and the cluster manager reallocates it.
- **Relocation (implemented).** A relocation's target recovers as a replica does: copy-free (no files, no
  operations, no retention lease, nothing that takes `write.lock`), with an `AspenReplicaEngine`. At the hand-off the
  source, with operations blocked, flushes and swaps its engine for a `ReadOnlyEngine` on its newest commit, closing its
  `IndexWriter` and so releasing `write.lock` (the publisher is closed with it, see above); then the target, asked to
  become writeable, resets to an `AspenPrimaryEngine`, which takes the lock twice (its fence, then its `IndexWriter`),
  each at once, and replays the little the translog holds past the source's flush; then the primary context is handed
  off and the target is the primary. Writes are blocked from the source's flush to the hand-off, and are not failed:
  the replication action retries them on the new primary. Moving a replica starts a new replica on the target and
  closes the old one, and writes nothing to the index. An allocation filter (`cluster.routing.allocation.exclude.*`)
  drains a node of its Aspen shards as of any other; the balancer moves them too.

  An aborted hand-off (the relocation cancelled, the target failing or its node leaving) after the source released
  the lock: the source reopens a writeable engine while operations are still blocked, taking `write.lock` within
  `lockWait`. The terms are equal (a relocation keeps the term), so the lease wait stays. A target that took the lock
  releases it when its shard closes; one whose node died holds it until its
  lease expires, which `lockWait` (lease plus a renewal interval) waits out. If the source cannot take the lock in
  time, it fails its shard, which is reallocated and recovers from Aspen; nothing acknowledged is lost either way, as
  every acknowledged write is in the shared translog. A target that took the lock but lost its lease (dead, or cut off
  from Aspen) is fenced out when the source takes it over. `AspenRelocationSuite` covers a primary moved under indexing (every acknowledged write
  kept, no failed request, each of the target's two lock waits under a second, measured at 0-1 ms; the move takes about
  2 s), a replica moved without the Aspen file table changing or any node taking `write.lock`, a node drained by an
  exclude filter, a hand-off cut short while the target holds `write.lock` (its node dies; the source's fence waits out
  the lease, about 3.5 s with 3 s leases, and it stays the one primary), and a relocation cancelled (`_cluster/reroute`
  `cancel`) while the target is taking the lock: the target's close does not wait for its engine creation, so the
  target either takes the lock and gives it up as the reset closes its engine, or, its shard closed first, never
  takes it, and the source reopens its writer at once and stays the one primary. Each ends with no failed allocation and every acknowledged write.
- **Allocation (implemented).** Aspen shards on warm nodes report 0 local bytes to the cluster info (the fork's local
  store size), so `DiskThresholdDecider` charges neither a node holding one nor a relocation target for it, and never
  moves one off a node for disk (on a hot node a shard reports its mirror's bytes: see "Hot and warm tiers"); the
  node-level watermarks still apply, as they measure the node's real disk, which other indices use (a node past the low
  watermark takes no new shard, Aspen ones included). `AspenRelocationSuite` checks that a node with less free space
  above the high watermark than the shard's size accepts the Aspen shard and refuses a local shard of the same size.
  Replicas are placed by the deciders alone, on any eligible node at once: the fork's replica allocator needs no store
  match for a shared store and never delays a replica whose node left. So are primaries with no active copy, unless
  `index.shared_store.allocate_lost_primary` is off (see "Lost primaries"). The same-shard rule and awareness apply
  unchanged.
- **Failure modes.** A replica that cannot reach Aspen logs its failed poll and keeps serving its current reader; a
  reader whose files are gone falls back to the last commit (lucene-aspen). A primary whose publish fails leaves
  replicas on the previous point (warn on the primary; the next refresh publishes again); one whose publish fails
  `WriterFenced` fails its engine. A replica whose lease lapsed may find its readers' files reclaimed; its directory
  then fails reads, the shard fails and is reallocated, recovering as a replica again. A primary that crashes is
  replaced by promotion at once; an old primary that is only partitioned is fenced by the takeover and fails at its
  next write.
- **Known limitations.**
  - A takeover at an equal primary term still waits for the old holder's lease: an aborted relocation hand-off whose
    target died holding the lock (up to `lockWait`, 35 s by default).
  - Authoritative cluster metadata with a primary term below the fence's token (a dangling-index import, or
    `opensearch-node unsafe-bootstrap` / `detach-cluster` from a node with older metadata) makes the new primary fail
    `LockSuperseded` at once. Each failed allocation re-initializes the shard and raises its term by 1
    (`IndexMetadataUpdater.shardInitialized`), so the shard recovers by itself only if the gap is within
    `index.allocation.max_retries` (5 by default). Otherwise repeat `POST _cluster/reroute?retry_failed=true` until the
    term passes the fence. Before token ordering these cases recovered after the lease.
  - Mixed versions: code from before token ordering rewrites a fence without its token (back to 0) when it takes or
    releases the lock, so the order is enforced only once every node runs this plugin with its lucene-aspen. Upgrading
    to this version needs a full-cluster restart, not a rolling one; while old and new nodes run together, takeovers are
    not guaranteed to be ordered.
  - The old instance's lease stays until it expires, so files its readers have open are not freed early.
  - Replicas lag the primary by up to one refresh interval (plus the publish and the reader open), and a write with
    `refresh=true` or `wait_for` is not yet visible on replicas when it is acknowledged.
  - An explicit `index.unassigned.node_left.delayed_timeout` is ignored for `SHARED_STORE` indices: the fork never
    delays their replicas, as no node keeps data to come back for.
  - Each replica shard reads Aspen once per refresh interval, even when nothing changed (Key trade-offs).
  - No replication lag statistics or backpressure: segment replication's stats and pressure service do not apply to
    `SHARED_STORE` indices, and a replica's lag is visible only in its search results.

## Hot and warm tiers (implemented)

OpenSearch runs data in tiers: in its hot-warm architecture nodes carry an attribute the operator names (say
`node.attr.temp: hot` or `warm`), and an index moves between tiers by allocation filtering
(`index.routing.allocation.require.temp: warm`), usually through Index State Management's `allocation` action as the
index ages. Hot nodes serve from local disk; warm nodes trade latency for capacity. "Caches and warming" is the warm
tier: remote reads through the node's block cache. On a hot node every Aspen shard copy, primary or replica, also keeps
a full local copy of its index, a lucene-aspen mirror read through `MMapDirectory`, while Aspen stays the only source of
truth: the local copy is a cache, never read by recovery and never needed. Moving an index between tiers is
OpenSearch's own allocation, a relocation, which stays the copy-free hand-off of "Relocation"; there is no new API. The
reason is completeness, so that an operator's hot/warm lifecycle carries over to Aspen indices; no measured latency
problem is behind it. Specified in `docs/superpowers/specs/2026-12-14-hot-tier-design.md`.

- **Node settings (implemented).** Node-scoped, not dynamic (`AspenNodeSettings`):
  - `aspen.node.tier`: `warm` (the default) or `hot`; any other value fails node startup.
  - `aspen.mirror.serve_first` (default `true`): whether a hot copy serves before its local copy is complete (below).
  - `aspen.mirror.wait_timeout` (default `20m`): the longest a new hot copy waits for its local copy with serve-first
    off.

  On a node without `aspen.client.config` they have no effect, and the startup warning names those set. The tier
  belongs to the node: every Aspen shard of an open index on a hot node is mirrored, and there is no tier per index on
  one node. The operator also gives hot and warm nodes the attribute their allocation filters use; the plugin neither
  reads nor requires it, as its name is the operator's choice. Set both. A node's tier may change across a restart:
  hot to warm moves each shard's mirror out as the shard opens, warm to hot downloads, serving first.
- **lucene-aspen's serve-first mirror mode (implemented there).** General features of lucene-aspen's mirror mode, each
  behind a `MirrorOptions` field whose default keeps its earlier behaviour (`MirrorOptions(path, downloadParallelism,
  waitOnOpen, showBeforeLocal, minFreeBytes)`; see lucene-aspen's `docs/Design.md`):
  - `waitOnOpen = false`: `AspenDirectory.open` returns once the lease is in place, showing the newest commit at once,
    local or not; what is not local is read remotely through the block cache while the commit downloads. A commit
    shown before it is local parses `segments_N` and the `.si` files from the local copy when present, else remotely
    (not downloaded first), so the free-space floor never fails an open.
  - `showBeforeLocal = true`: a refresh of the file table shows a newer commit at once and starts its download, and
    `AspenNrtReaderManager` shows a winning checkpoint at once. With it false, commits and checkpoints are shown only
    once local, and a shown commit that is not local (from the open) moves to a newer one at once. Whatever it says,
    while the free-space floor holds a download back a refresh shows the newest commit or checkpoint at once, read
    remotely: the floor makes reads remote, never stale. `AspenNrtReaderManager`'s constructor never waits for a
    download: it shows the newest point at once, downloading it in the background.
  - Inputs that switch: an input opened remotely for a file still downloading switches to the local file once it is
    downloaded, the master input and every clone and slice at its own position, without the caller doing anything;
    readers already open move to local files file by file, without reopening.
  - `minFreeBytes`, a free-space floor read at each check: no download, nor a write-through's local copy, starts while
    the mirror's file system has less free space; those files stay remote, and downloads resume by the existing
    back-off: the mirror (and the NRT reader manager, for a checkpoint) retries a held or failed download on its own
    when the back-off ends (1 s, doubling, up to 60 s), so a copy becomes local once space frees up even with no new
    write or listing. Best effort: a JVM-wide reservation of the bytes downloads in flight still have to write keeps
    concurrent downloads from passing the check together.
  - `localBytes`: the bytes on local disk, complete files plus the bytes written so far by downloads in flight, a
    running total, cheap to read.
  - `waitUntilLocal(timeout)`: waits until the shown commit (or checkpoint) is local and says whether it is; false at
    the time limit or while the floor holds the download back, never a failure.
  - Taking `write.lock` on a mirror shows the newest commit at that moment, local or not (the promotion of a hot
    replica relies on it, below).
  - No local writes after close: downloads in flight stop and delete their temporary files, and one that completes
    after close does not commit its file, so nothing recreates files in a shard folder OpenSearch has removed.
- **The mirror folder (implemented).** `<shard data path>/aspen-mirror` (`AspenMirrors`), beside the shard's `_state`;
  lucene-aspen keeps the index in a subfolder named by its registry UUID, holding `mirror.lock`, a `manifest` and the
  files, named by file id. On a hot node `newDirectory` opens the shard's directory with that mirror, the node's block
  cache for remote reads, `showBeforeLocal` from `aspen.mirror.serve_first` and the free-space floor (below), and
  always with `waitOnOpen = false`, whatever the setting, as it runs on the cluster applier thread within 10 s. Being
  under the shard folder, the mirror is OpenSearch's to clean up: `IndicesStore` deletes a relocated-away or
  no-longer-assigned copy's shard folder once the shard is active elsewhere, and index deletion removes the index's
  folders on every node, shards not open there included. A shard that comes back to a node whose folder is still there
  reuses its complete files (lucene-aspen checks them at open). OpenSearch has no startup sweep of stale shard
  folders, so the mirror of a shard that moved elsewhere while its node was down stays until `IndicesStore`
  re-evaluates that shard, once every copy is active: accepted for a cache. No `plugin-security.policy` grant is
  needed, as the folder is under `path.data` (`scripts/check-plugin-aspen.sh` runs a hot node).
- **Warm nodes, closed indices and leftover mirrors (implemented).** A warm node's shards are remote, as before. A
  closed index's shards (`IndexMetadata.State.CLOSE`, which stay allocated with a read-only engine) are remote on a hot
  node too: they serve no searches, so downloading them whole would only spend disk and Aspen reads. A shard that opens
  remote moves a leftover `aspen-mirror` (a node switched from hot to warm, an index closed) out of its shard folder
  with one atomic rename, on the applier thread under the shard's lock, into
  `<node data path>/aspen-mirror-trash/<index UUID>-<shard>-<random>`, never while a mirror in that folder is open in
  this JVM (test clusters run several nodes in one). The trash folder is outside every shard and index folder, so
  OpenSearch never deletes it nor collides with its deletions. A background daemon thread (`aspen-mirror-delete`)
  empties the trash: at node start for each of the node's data paths, and at every shard open for that shard's root
  data path, so a crash mid-delete leaves nothing for good (the trash under a custom `index.data_path` root is swept
  only when a shard there opens). A failed move or delete is logged at debug and tried again at the next open, or left
  for OpenSearch's removal of the shard folder.
- **Serve first (implemented, the default).** A hot copy serves reads and writes as soon as it opens, reading remotely
  what is not yet local while its local copy downloads in the background, and reads move to the local copy as files
  become local. Nothing waits for a download: not the directory's open, not the shard's recovery, not a relocation
  hand-off, not a replica's refresh. The primary's own new files are local at once (lucene-aspen's write-through); a
  hot replica shows a refresh at once and reads its new files remotely until they arrive. `Prewarm` skips files that
  are not local in mirror mode, as they are downloading whole and warming them remotely would double the transfer, so
  a refresh's new files on a hot replica are served cold from Aspen until local.
- **Serve-first off (implemented).** With `aspen.mirror.serve_first: false`, mirrors show only commits and checkpoints
  that are local (`showBeforeLocal = false`), so a hot replica shows a refresh only once its new files are downloaded,
  and a new hot copy waits for its local copy before it serves. While the free-space floor holds downloads back, a hot
  replica shows each refresh at once anyway, reading its new files remotely (lucene-aspen's floor rule above): waiting
  for files the floor keeps from downloading would serve an old point for as long as the disk stays near the
  watermark. The floor holding back a replica's downloads is logged at info once, then at debug until a download
  succeeds, not at every refresh.
  - The wait is `AspenServeFirstWait`, an `IndexEventListener` that `onIndexModule` adds to every Aspen index on a hot
    node with serve-first off. Its `beforeIndexShardRecovery` runs on the target's `generic` thread before the recovery
    contacts its source (never the applier or a transport thread). It waits only for a peer recovery target of a
    shared-store index: a new replica, or a relocation target (a replica's or a primary's). The directory still opened
    without waiting; the wait calls `waitUntilLocal` in steps of 5 s, ending early if the shard is closed meanwhile (a
    cancelled relocation, a removed replica).
  - Not in the engine factory, where it was first put: there the target opens its engine while its source waits for
    the answer to its prepare-translog request, which times out after `indices.recovery.internal_action_retry_timeout`
    (1 minute by default) and fails the recovery. Before the source is contacted only the recovery activity timeout
    applies. The replica engine built there does not wait either: its `AspenNrtReaderManager` shows the newest point
    at once, reading remotely what is not local, and downloads it in the background.
  - The wait is at most `min(aspen.mirror.wait_timeout, indices.recovery.recovery_activity_timeout - 1 minute)`, and
    at least 0 (`AspenNodeSettings.effectiveWait`): the activity timeout (30 minutes by default) fails a recovery that
    shows no activity that long. It is dynamic, so the plugin tracks its current value and reads it at each wait.
  - At the limit, or as soon as the free-space floor holds the download back (`waitUntilLocal` returning before its
    time), the copy serves anyway, reading what is not local from Aspen, and logs one warning naming the shard, about
    how many bytes are still remote and the reason.
  - A relocation to a hot node therefore completes its hand-off only once the target's copy is local, or at the limit.
  - Cost: a waiting recovery holds its node's incoming recovery slot
    (`cluster.routing.allocation.node_concurrent_incoming_recoveries`, 2 by default) and, for a relocation, the
    source's outgoing slot, for up to the wait, throttling other recoveries on those nodes.
  - Promotion and a primary's own recovery (`EXISTING_STORE`: a restart, a lost primary allocated elsewhere) never
    wait. A promoted hot replica under serve-first off may show an older local commit while the newest one
    downloads; its engine reads the newest commit's sequence numbers, and its `IndexWriter` opens the newest commit,
    because lucene-aspen shows the newest commit once `write.lock` is taken (the engine's fence takes it before
    `InternalEngine` reads the last commit). Otherwise the engine would start from an older commit's sequence numbers
    under a writer holding the newer one.

### Serve-first off is a preference, not a guarantee

Operators may read `aspen.mirror.serve_first: false` as "a hot copy never serves until it is fully local". It does not
mean that, for three reasons:

- **A bounded wait.** A new hot copy (a new replica or a relocation target) waits at most `aspen.mirror.wait_timeout`
  (20 minutes by default) for its local copy, capped at one minute under `indices.recovery.recovery_activity_timeout`,
  as OpenSearch fails a recovery idle that long (30 minutes by default). Without a bound, a shard larger than the
  node's free space, a download held back by the disk floor, or a slow Aspen system would leave a relocation or a new
  replica stuck for good, with nothing to show the operator but a recovery that never ends. 20 minutes covers about
  120 GB at 100 MB/s; the setting raises it up to the cap, and raising `indices.recovery.recovery_activity_timeout`
  raises the cap.
- **Serve, not fail, at the limit.** Past the wait, or while the disk floor holds the download back, the copy serves
  anyway, reading what is not local from Aspen as every warm copy does, and logs a warning naming the shard and how
  much is still remote. Later, while the floor holds its downloads back, a serving hot replica shows each refresh at
  once, read remotely, rather than staying on an old point. Failing the recovery instead would make OpenSearch retry
  the allocation up to `index.allocation.max_retries` times, each retry on a hot node meeting the same download and
  the same disk, then leave the shard unassigned until `_cluster/reroute?retry_failed`: a stuck relocation stays on
  its source (harmless), but a new replica leaves the index yellow, with less search capacity and slower failover.
  Remote reads are always correct, so serving is the safer failure.
- **Never on promotion or a primary's recovery.** A promoted replica, a primary recovering after a restart and a lost
  primary allocated on another node never wait, whatever the setting: until they finish, the shard takes no writes
  (promotion) or serves nothing (a primary's recovery: the shard is red), so a wait of up to 20 minutes would turn a
  failover of seconds into an outage. Only new replicas and relocation targets wait, as the existing copy keeps
  serving meanwhile; only the moment the new copy takes over is delayed.

### Disk, behaviour and tests

- **The free-space floor (implemented).** It follows the cluster's high disk watermark
  (`cluster.routing.allocation.disk.watermark.high`), through a `DiskThresholdSettings` the plugin builds from the
  cluster service's settings and that tracks their dynamic updates, read at every check: a percentage or ratio becomes
  that share of the mirror's file system's total size as free bytes (90% used means 10% free), an absolute value is
  used as is. With `cluster.routing.allocation.disk.threshold_enabled: false` there is no floor, as the operator turned
  disk protection off. Mirroring thus stops before OpenSearch would start moving shards off the node; best effort (the
  floor's reservations count only downloads, not write-throughs nor other writers), with OpenSearch's own watermark
  checks as the backstop. Once space frees up (or the watermark is raised), a held copy becomes local by itself:
  lucene-aspen retries each held download after its back-off, at most a minute apart, whether or not the shard sees
  new writes or anything lists its directory.
- **Local size (implemented).** `AspenDirectoryFactory.localSizeInBytes` reports a hot shard's `localBytes` (0 for a
  remote shard) through the fork's extension point (fork section, "Local size of remote data"), so `Store.stats`, the
  cluster info and `DiskThresholdDecider` see a hot node's real use. In-flight download bytes count, which keeps the
  cluster info honest while a shard is mid-download. Known gap, accepted: a shard moving from a warm node to a hot one
  is charged its source copy's local size, 0, so the decider admits it without counting the download; the floor keeps
  the node safe, and the decider sees the real size once it is local.
- **Behaviour, end to end.**
  - *Warm to hot.* ISM, or an operator, changes the index's allocation filter. Each shard relocates, copy-free, to a
    hot node: the target opens its mirror without waiting, recovers as a replica, takes the writer role at the hand-off
    and serves at once, reading remotely; its copy fills in the background and reads switch to it file by file (under
    serve-first off the target waits first, as above). Each hot copy downloads its own full copy, so a tier move reads
    the index's size from Aspen once per copy on hot nodes.
  - *Hot to warm.* The target on a warm node serves in remote mode; once the relocation is done, OpenSearch deletes the
    source's shard folder, mirror included.
  - *Promotion on a hot node.* The replica's mirror is already filling or full; the new engine's `write.lock` shows the
    newest commit, read remotely where not yet local. Never waits.
  - *Restart.* A restarted hot node reuses the complete local files of the shards that come back to it.
  - *Moving away mid-download.* The source closes its directory (no local writes after close), then OpenSearch removes
    its shard folder once the shard is active elsewhere.
  - *Index deletion.* OpenSearch deletes the index's local folders on every node; the cluster manager deletes the Aspen
    indexes, as before.
- **Tests (implemented).** `AspenHotTierSuite`, on the in-process cluster with hot and warm nodes: a hot node mirrors
  under the shard folder and a warm node does not; a warm-to-hot relocation hands off without waiting for the download
  and its reads end local; hot to warm and index deletion remove the mirror folder, a move mid-download included; a
  restarted hot node reuses its files; a node restarted from hot to warm deletes its leftover mirror; the cluster info
  records a mirrored shard's local size; with serve-first off, a relocation to a hot node hands off only once the copy
  is local, the copy serves at the time limit with a warning, the wait follows a dynamic update of the recovery
  activity timeout, a promotion is never delayed, a replica promoted while the newest commit's download is held
  keeps every acknowledged write, and a hot replica whose downloads the free-space floor holds back (an absolute high
  watermark larger than the disk) keeps showing new writes, an NRT point and a commit, then becomes local on its own
  once the floor is lifted, with nothing listing, refreshing or waiting on its directory. `AspenDirectoryFactorySuite`
  covers the open on a hot node returning while its download is held back, a warm node's and a closed index's leftover
  mirror moved out, a folder never moved while its mirror is open, the trash swept at a shard's open, and
  `localSizeInBytes` through the store's wrappers; `AspenMirrorsSuite` the folders, the floor from each form of
  watermark (and its dynamic update), and the trash; `AspenServeFirstWaitSuite` which recoveries wait.
  `scripts/check-plugin-aspen.sh` runs its data node hot against a real Aspen system and requires mirror files under
  both of its shard folders, none on the warm node, and no denial.
- **Known limitations.**
  - A tier move downloads the whole shard once per hot copy, and reads it from Aspen; a hot node needs local disk for
    the full size of its shards.
  - Under serve-first off a hot replica lags further: it shows a refresh only once the refresh's new files are local
    (while the floor holds downloads back, at once, read remotely).
    Under serve-first, a refresh's new files on a hot replica are read cold from Aspen until they arrive (not warmed).
  - The decider admits a warm-to-hot move without counting its download (Local size above).
  - The mirror of a shard that moved while its node was down lingers until `IndicesStore` removes it.
  - Mirror mode is supported on Linux only, as lucene-aspen's is, and one mirror directory per shard folder and index
    may be open per JVM (lucene-aspen's `MirrorInUse`).

## Constraints

- **Versions.** The fork's `lucene-on-aspen` branch (3.11.0-SNAPSHOT) runs Lucene 10.6.1, and a plugin cannot bundle
  its own Lucene, so lucene-aspen builds against Lucene 10.6.1 too. Both projects keep their Lucene version in step
  with the fork's. The plugin zip installs only into a distribution built from that branch.
- **Packaging.** The plugin zip carries lucene-aspen, Aspen and their dependencies, but not OpenSearch's or Lucene's
  jars (lucene-aspen's Lucene dependency is excluded). OpenSearch refuses a plugin whose jars duplicate classes in its
  `lib/`. Decided by running the load check (below) against the fork's distribution:
  - Shaded, under `io.github.aspen_ddp.lucene.opensearch.shaded`: the packages listed in `build.sbt`'s
    `shadedPackages`, each beside the jar in OpenSearch's `lib/` it clashes with. That list is the only one.
  - zstd-jni is left out of the zip and taken from OpenSearch's `lib/`: its JNI methods are bound by class name, so it
    cannot be shaded.
  - Netty is bundled unshaded: OpenSearch keeps Netty in its `modules/`, not `lib/`, so it does not clash. Its native
    libraries (`META-INF/native/`: quiche for QUIC, the epoll transport) are kept in the assembly, which discards the
    rest of `META-INF/` (see "Native libraries" under the store plugin).
  `scripts/check-plugin-loads.sh <opensearch-checkout>` installs the zip into a copy of the local distribution, starts
  a node on ports 19200 and 19300 (it fails at once if either is in use) and checks for jar hell, OpenSearch's
  `loaded plugin` line and the plugin's `LinkageCheck` line (which loads classes of each bundled library at start).
  Rerun it after any dependency bump. It needs no Aspen system (no `aspen.client.config`: the plugin loads with no
  client), so it proves only that classes load; `scripts/check-plugin-aspen.sh` (under the store plugin) runs the
  client, its permissions and its native libraries against a real Aspen system.
- **Classloaders.** A plugin's classes are in their own classloader, so nothing package-private in OpenSearch can be
  implemented or called from here. What the plugin needs is made public in the fork, as extension points, rather than
  reached by reflection.

## Key trade-offs

- **Every acknowledged write is an Aspen transaction away.** With `Durability.REQUEST` each sync waits for an
  `AspenLog` batch, one fenced Aspen transaction; concurrent operations share batches (group commit), which amortises
  it under load but not for a single client writing one document at a time.
- **Takeover reads the retained translog.** A new primary reads every operation after the last commit's local
  checkpoint from Aspen, so failover time grows with what was indexed since the last flush
  (`index.translog.flush_threshold_size`, 512 MiB by default).
- **Replicas poll Aspen.** Each replica shard does one file-table listing and one object read per refresh interval
  (1 s by default), changed or not, so read load grows with replica shards and shorter intervals; in exchange no file
  is copied and no operation is sent to a replica, and a replica lags by up to one interval.
- **A hot copy is a full download.** Each hot copy of a shard downloads the whole shard, so a tier move reads the
  index from Aspen once per hot copy and each hot node needs disk for its shards' full size; in exchange reads are
  local, and nothing waits for the download unless serve-first is off.
- **Oversized operations are chunked, not atomic.** An operation larger than `AspenLog`'s record limit (16 MiB by
  default) is split across several records, which may commit in separate Aspen transactions; a writer that breaks
  between them leaves an incomplete set that reads ignore (see the manager's *Oversized operations*). Refusing it
  instead would leave a sequence-number gap, as `InternalEngine` indexes into Lucene before adding to the translog.

## Open work

See `Todo.txt`, in priority order (copy-free replicas, promotion and relocation, failover in seconds, a lost
primary allocated on any node, caches and warming, and hot and warm tiers are implemented: see above): upstream
OpenSearch changes, then OpenSearch's tiering API. Each item lists what it needs from lucene-aspen.

Later (`Todo.txt` item 2), not planned yet: OpenSearch's tiering API (`POST /<index>/_tier/_warm`, `index.tiering.state`,
`index.store.data_locality`) for Aspen indices, mapping an index's data locality to mirror or remote mode, so that one
node can serve some indices mirrored and others remote. The fork's tiering service is built around remote-backed
storage throughout (its validators, warm-role nodes, the file cache), so it is much more fork work than node tiers,
for a newer, less used API; the mirror work carries over. Also left out: a size-limited ("hybrid") mirror, which
warm nodes with a disk tier serve.

A node creating many Aspen shards in one cluster state can still lag: `newDirectory`'s bounds are per shard (2 s for
the connection, 10 s to open), and the shards of one cluster state are created one after another on the applier
thread, so against a slow or unreachable Aspen system enough of them add up past `cluster.follower_lag.timeout` (90 s),
and the node is removed from the cluster. The fallback, if that shows up in practice: a directory that binds to its
Aspen index on first use, off the applier thread (the recovery's), so `newDirectory` does no Aspen I/O at all.

Known gaps in deleting Aspen indexes (see "Deleting Aspen indexes" under the store plugin), both left open; the remedy
for both is an orphan sweep run by the cluster manager, deleting any `opensearch/<uuid>/*` Aspen index whose UUID is
neither an index in cluster state nor pending in `AspenDeletions` (it needs a way to list lucene-aspen's registry by
prefix):
- **A cluster manager crash between the deletion and its entry.** If the cluster manager fails after the index
  deletion commits but before the task adding the entry commits, the index's Aspen indexes are leaked: the next
  cluster manager applied the deletion as a follower, when the cleaner does nothing, and it does not see it again.
- **A shard opened from a stale cluster state.** `newDirectory` creates a shard's Aspen index when it finds none, so a
  node that creates a shard from a cluster state older than the deletion, after the cleaner deleted that shard's Aspen
  index, leaves a fresh, empty one, which the cleaner (having counted that shard done) does not delete again. The
  window is small: the cleaner starts only once the entry's cluster state is published, which follows the deletion's
  publication, and a publication completes when every node has applied it or `cluster.publish.timeout` (30 s) has
  passed. So only a node lagging behind the deletion by more than the publish timeout, which is removed from the
  cluster after `cluster.follower_lag.timeout` (90 s), can open such a shard.
