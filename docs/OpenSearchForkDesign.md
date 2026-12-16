# The OpenSearch fork: a reviewer's guide

This guide is for developers reviewing the changes to OpenSearch that lucene-aspen-opensearch depends on. It explains
what each change does, why OpenSearch needed it, and why it was built the way it was, including the choices that are
not obvious from the code and the trade-offs they involve.

- **The fork:** [`aspen-ddp/OpenSearch`, branch `lucene-on-aspen`](https://github.com/aspen-ddp/OpenSearch/tree/lucene-on-aspen)
- **The whole changeset:** [`main...lucene-on-aspen`](https://github.com/aspen-ddp/OpenSearch/compare/main...lucene-on-aspen)
  (24 commits on upstream main at 3.11.0-SNAPSHOT)
- **How the plugin uses it:** [Design.md](Design.md), whose "OpenSearch fork" section is the short reference kept
  current with the code. This guide is the long form for reviewers.

Every commit message on the branch is written to stand on its own: it states the problem, the change, what stays the
same for other indices, and what the tests cover. This guide links to each one and ties them together.

## Contents

1. [Background: what the plugin needs from OpenSearch](#1-background-what-the-plugin-needs-from-opensearch)
2. [Principles every change follows](#2-principles-every-change-follows)
3. [Map of the changeset](#3-map-of-the-changeset)
4. [The translog provider](#4-the-translog-provider)
5. [Stores whose data is remote](#5-stores-whose-data-is-remote)
6. [The SHARED_STORE replication type](#6-the-shared_store-replication-type)
7. [Replicas off the write path](#7-replicas-off-the-write-path)
8. [Copy-free peer recovery](#8-copy-free-peer-recovery)
9. [Promotion and relocation with one writer](#9-promotion-and-relocation-with-one-writer)
10. [Disk accounting for remote data](#10-disk-accounting-for-remote-data)
11. [Allocation of shared-store shards](#11-allocation-of-shared-store-shards)
12. [Engine stats for plugin engines](#12-engine-stats-for-plugin-engines)
13. [New public API at a glance](#13-new-public-api-at-a-glance)
14. [Compatibility and what is deliberately unsupported](#14-compatibility-and-what-is-deliberately-unsupported)
15. [Reviewing tips](#15-reviewing-tips)

## 1. Background: what the plugin needs from OpenSearch

The plugin stores each shard's Lucene index and translog in [Aspen](https://github.com/aspen-ddp/aspen), a
distributed transactional object store, through [lucene-aspen](https://github.com/aspen-ddp/lucene-aspen). lucene-aspen
gives every index one fenced writer, any number of readers on any hosts that see each refresh of that writer, and a
durable, fenced operation log. With it, a shard's data exists once, in Aspen, and every copy of the shard (the primary,
its replicas, a relocation target) opens that one index in place. A node's local disk holds at most a cache.

Stock OpenSearch assumes the opposite in two ways that a plugin cannot change:

1. **The translog is a set of local files.** OpenSearch reads and creates translog files in the shard's translog
   directory in about a dozen places, several of them before any engine exists (store recovery, peer recovery, engine
   start). Plugins can choose an engine, but not where the translog lives. OpenSearch's remote translog is tied to its
   remote segment store, and still keeps local files.
2. **Every copy of a shard owns its own files.** Both replication types assume it: document replication has each
   replica index every operation into its own copy; segment replication copies the primary's new segments to each
   replica. Peer recovery deletes files the source does not list, takes `write.lock` on the target's index, and creates
   a new translog there. Allocation prefers nodes that hold matching files and waits for a lost node to come back with
   its copy. On a shared index each of those either destroys the primary's data or waits for something that does not
   exist.

The plugin could work around (1) with reflection and a fake local translog file. It cannot work around (2) cleanly at
all. So the plugin runs on a fork whose changes are written as general extension points, so that they can be proposed
upstream as they are. The fork adds two concepts:

- a **translog provider**, through which an engine plugin supplies a shard's translog (section 4);
- a **shared store**: a store type that declares that all copies of a shard are one index, and a new replication type,
  `SHARED_STORE`, under which OpenSearch's replication, recovery, promotion, relocation and allocation treat them so
  (sections 5 to 11).

Nothing in the fork mentions Aspen. Any store that can give several nodes one fenced index, such as a shared file
system with a proper lock or another transactional object store, could use the same extension points.

## 2. Principles every change follows

These explain many of the choices in the sections below, so they are stated once here.

- **Opt-in, and identical behaviour otherwise.** Every behavioural change is keyed on something only a plugin can turn
  on: a plugin's `TranslogProvider`, a `DirectoryFactory` that overrides a new default method, or an index whose
  `index.replication.type` is `SHARED_STORE`. Each commit message says what stays the same for every other index, and
  the tests check the old path next to the new one.
- **Follow an existing pattern where there is one.** The translog provider is resolved like the other `EnginePlugin`
  hooks in `EngineConfigFactory` and carried on `EngineConfig`. Replicas stay off the write path the way remote-store
  indices with fencing already do. A shared-store replica is wired with `EngineConfig.isReadOnlyReplica()` as a
  segment-replication replica is. Promotion goes through segment replication's `resetEngineToGlobalCheckpoint`.
  Declaring data remote reuses the `IndexDataLocation.REMOTE` shard state that searchable snapshots already write.
  Reusing these keeps the diff smaller and makes it read as OpenSearch's own code.
- **Refuse what is not defined, rather than half-support it.** Combinations whose meaning was not worked out (a plugin
  translog with the remote translog or segment replication; `SHARED_STORE` with the remote store, pluggable data
  formats or an ingestion source) fail at index creation with a clear message. They could be defined later; a silent
  half-working combination could not be taken back.
- **Readable everywhere.** Many decisions are made where no `Store` exists: the coordinating node routing a realtime
  get, the primary's `ReplicationTracker`, the cluster manager's allocators. That is why the mode is an index setting
  (`index.replication.type`), and not only something the store declares. Store and setting are validated against each
  other so they cannot disagree.
- **Upstream standards.** New API is `@ExperimentalApi` with javadoc; code is spotless-formatted; tests are in
  OpenSearch's own suites (`IndexShardTests`, `InternalEngineTests`, `ReplicationTrackerTests`, the allocator tests and
  so on); `StoreStats` serialization is version-gated; the public API stays binary compatible (`:server:japicmp`).

## 3. Map of the changeset

The commits are in the order they were made. Each row links to its commit; the sections below explain them.

| Area | Commits | Main classes |
|---|---|---|
| [Translog provider](#4-the-translog-provider) | [4de4b51d57f](https://github.com/aspen-ddp/OpenSearch/commit/4de4b51d57f), [46acd11c577](https://github.com/aspen-ddp/OpenSearch/commit/46acd11c577), [a65c92fb300](https://github.com/aspen-ddp/OpenSearch/commit/a65c92fb300), [6e79092c666](https://github.com/aspen-ddp/OpenSearch/commit/6e79092c666) | `TranslogProvider`, `LocalTranslogProvider`, `EnginePlugin`, `EngineConfigFactory`, `InternalEngine`, `InternalTranslogManager`, `IndexShard`, `StoreRecovery`, `RecoveryTarget`, `Store`, `ReadOnlyEngine`, `NoOpEngine` |
| [Remote data](#5-stores-whose-data-is-remote) | [deb1669c818](https://github.com/aspen-ddp/OpenSearch/commit/deb1669c818) | `IndexStorePlugin.DirectoryFactory`, `Store`, `IndexModule`, `IndexShard` |
| [`SHARED_STORE` type](#6-the-shared_store-replication-type) | [3ff0a744db7](https://github.com/aspen-ddp/OpenSearch/commit/3ff0a744db7), [61991b9abe7](https://github.com/aspen-ddp/OpenSearch/commit/61991b9abe7), [7f0fcb732c0](https://github.com/aspen-ddp/OpenSearch/commit/7f0fcb732c0) | `ReplicationType`, `IndexStorePlugin.DirectoryFactory`, `IndexModule`, `IndicesService`, `IndexSettings`, `MetadataCreateIndexService`, `EngineConfig`, `Engine`, `EngineBackedIndexerFactory` |
| [Write path](#7-replicas-off-the-write-path) | [7b68e82e4c3](https://github.com/aspen-ddp/OpenSearch/commit/7b68e82e4c3), [0a32e261864](https://github.com/aspen-ddp/OpenSearch/commit/0a32e261864) | `TransportReplicationAction`, `ReplicationModeAwareProxy`, `TransportShardBulkAction`, `TransportShardRefreshAction`, `ReplicationTracker`, `TransportGetAction`, `TransportTermVectorsAction` |
| [Recovery](#8-copy-free-peer-recovery) | [a7dd8ff299b](https://github.com/aspen-ddp/OpenSearch/commit/a7dd8ff299b) | `SharedStorePeerRecoverySourceHandler`, `RecoverySourceHandlerFactory`, `RecoveryTarget`, `PeerRecoveryTargetService`, `SegmentReplicationTargetService` |
| [Promotion and relocation](#9-promotion-and-relocation-with-one-writer) | [99b127e2883](https://github.com/aspen-ddp/OpenSearch/commit/99b127e2883), [544bd935bd5](https://github.com/aspen-ddp/OpenSearch/commit/544bd935bd5), [4a210eddf0c](https://github.com/aspen-ddp/OpenSearch/commit/4a210eddf0c), [3a0a747408e](https://github.com/aspen-ddp/OpenSearch/commit/3a0a747408e), [76ccdcac75b](https://github.com/aspen-ddp/OpenSearch/commit/76ccdcac75b) | `IndexShard`, `ReplicationTracker` |
| [Disk accounting](#10-disk-accounting-for-remote-data) | [ef2cbaad2e5](https://github.com/aspen-ddp/OpenSearch/commit/ef2cbaad2e5), [0dbf851e5ce](https://github.com/aspen-ddp/OpenSearch/commit/0dbf851e5ce), [e77e52ac25b](https://github.com/aspen-ddp/OpenSearch/commit/e77e52ac25b) | `StoreStats`, `Store`, `InternalClusterInfoService`, `IndexStorePlugin.DirectoryFactory` |
| [Allocation](#11-allocation-of-shared-store-shards) | [e44bc58527b](https://github.com/aspen-ddp/OpenSearch/commit/e44bc58527b), [db174d5bcab](https://github.com/aspen-ddp/OpenSearch/commit/db174d5bcab), [bd27f8fc9eb](https://github.com/aspen-ddp/OpenSearch/commit/bd27f8fc9eb), [902c7b67585](https://github.com/aspen-ddp/OpenSearch/commit/902c7b67585) | `UnassignedInfo`, `BaseGatewayShardAllocator`, `ReplicaShardAllocator`, `PrimaryShardAllocator`, `TransportNodesListShardStoreMetadataHelper`, `IndexMetadata` |
| [Engine stats](#12-engine-stats-for-plugin-engines) | [eddb59f75f6](https://github.com/aspen-ddp/OpenSearch/commit/eddb59f75f6) | `Engine`, `CompletionStatsCache` |

About 60 main-source files change (roughly 1,900 lines added) and nearly 40 test files (roughly 4,600 lines added). `IndexShard` takes
the largest share, almost all of it in promotion and relocation (section 9).

## 4. The translog provider

**Commits:** [4de4b51d57f](https://github.com/aspen-ddp/OpenSearch/commit/4de4b51d57f) (the extension point),
[46acd11c577](https://github.com/aspen-ddp/OpenSearch/commit/46acd11c577) (every local-file call site goes through it),
[a65c92fb300](https://github.com/aspen-ddp/OpenSearch/commit/a65c92fb300) (refusing undefined combinations),
[6e79092c666](https://github.com/aspen-ddp/OpenSearch/commit/6e79092c666) (read-only and closed indices).

### The problem

A shard whose index lives in a remote store must not need a local file to recover: any node must be able to take it
over. Its translog therefore has to live in that store too. OpenSearch already lets an `EnginePlugin` supply an engine
factory, a committer, a translog deletion policy and more, but the translog itself is local files, and OpenSearch
touches those files outside the engine:

| Reads the last synced global checkpoint from local files | When |
|---|---|
| `Store.trimUnsafeCommits`, from `InternalEngine`'s constructor | engine start, before the translog manager exists |
| `IndexShard.loadGlobalCheckpointToReplicationTracker` | every store recovery, before an engine exists |
| `IndexShard.recoverLocallyUpToGlobalCheckpoint` | before a peer recovery |
| `PeerRecoveryTargetService` (translog verification) | during a peer recovery |

and it creates a new, empty translog history in seven places (`StoreRecovery` four times, `RecoveryTarget.cleanFiles`
twice, `IndexShard` once). A plugin that replaces only the engine's translog manager still fails at each of these.

### The change

A single new hook, `EnginePlugin.getTranslogProvider(IndexSettings)`, returns an optional
[`TranslogProvider`](https://github.com/aspen-ddp/OpenSearch/blob/lucene-on-aspen/server/src/main/java/org/opensearch/index/translog/TranslogProvider.java)
with five operations:

- `newTranslogManager(TranslogManagerContext)`: the `TranslogManager` an engine writes through.
- `readLastSyncedGlobalCheckpoint(ShardTranslogContext, translogUUID)`: for the four call sites above.
- `createNewHistory(ShardTranslogContext, globalCheckpoint, primaryTerm, translogUUID)`: for the seven above.
- `readTranslogStats(...)` and `trimUnreferencedTranslog(...)`: for engines that open no translog manager of their own
  (`ReadOnlyEngine`, and the `NoOpEngine` of a closed index), which used to open the local translog directly.

`EngineConfigFactory` resolves the hook like the other engine plugin hooks (two plugins providing one for an index is
an error) and carries the result on `EngineConfig`. Indices without a plugin provider get
[`LocalTranslogProvider`](https://github.com/aspen-ddp/OpenSearch/blob/lucene-on-aspen/server/src/main/java/org/opensearch/index/translog/LocalTranslogProvider.java),
which holds the code those call sites ran before, moved rather than rewritten.

### Why it is built this way

- **One provider rather than several narrow hooks.** A smaller alternative was a persisted-sequence-number consumer
  for `createTranslogManager` plus a separate shard-level hook for checkpoints and histories. It splits one concept
  ("where this shard's translog lives") over two unrelated hooks, and the plugin would still have to subclass
  `InternalEngine` to swap its translog. With the provider, the plugin uses OpenSearch's stock `InternalEngine` for its
  primaries.
- **Not a `Translog` subclass, as `RemoteFsTranslog` is.** `Translog` is built on local writer, reader and checkpoint
  files. A subclass would either keep local files or override nearly everything.
- **A consumer and suppliers instead of the checkpoint tracker.** `TranslogManagerContext` hands the manager a
  `LongConsumer` that marks a sequence number persisted, and suppliers for the processed checkpoint and max sequence
  number, rather than the engine's `LocalCheckpointTracker`. The tracker is created after the translog manager and
  `InternalEngine.getLocalCheckpointTracker()` is package-private, so the context looks it up lazily, exactly as
  `InternalTranslogManager`'s own lambda did. This mirrors `TranslogFactory.newTranslog`, which already takes such a
  consumer. `InternalTranslogManager` gains a constructor in this shape; its existing constructor delegates to it.
- **Two context records.** `ShardTranslogContext` (shard id, index settings, translog config, store) describes a shard
  without an open engine, which is what the shard-level operations have; `TranslogManagerContext` is what an engine
  has. Using one type for both would force shard-level callers to invent engine state.
- **Read-only engines went through the provider late.** The first commits missed that `ReadOnlyEngine` and `NoOpEngine`
  open the local translog through the `TranslogFactory` to report stats and trim. A closed index with a plugin
  translog could not open its shards. [6e79092c666](https://github.com/aspen-ddp/OpenSearch/commit/6e79092c666) adds
  the two operations for them.
- **Unsupported combinations are refused.** A plugin provider is accepted for document replication and (later)
  `SHARED_STORE`. It is refused with the remote translog, segment replication or a remote-store node, pluggable data
  formats, an ingestion source, and a plugin's custom `TranslogDeletionPolicyFactory` (which a plugin provider would
  ignore). Each keeps or ships translog data its own way, and what a plugin translog should mean there is not defined.

### Compatibility

- `Store.trimUnsafeCommits(long)` takes the checkpoint instead of reading it from a path.
  `trimUnsafeCommits(Path)` stays, deprecated, and delegates to it, so the public API is unchanged.
- `SafeBootstrapCommitter.discoverAndTrimUnsafeCommits` now takes a function that reads the checkpoint instead of the
  translog path. Its one subclass, the sandbox `LuceneCommitter`, is updated in the same commit; it is
  `@ExperimentalApi`.
- `TranslogEventListener`, `LifecycleAware` and `ReleasableLock` become `@ExperimentalApi`, as they appear in the
  provider's context.
- Not routed through the provider: the offline `opensearch-shard remove-corrupted-data` tool (`TruncateTranslogAction`),
  which repairs local translog files and has nothing to do for a translog elsewhere; and the remote translog's own
  shard-level steps, which stay where they are (the provider is shaped so they could move to it later).

## 5. Stores whose data is remote

**Commit:** [deb1669c818](https://github.com/aspen-ddp/OpenSearch/commit/deb1669c818)

### The problem

When primary allocation fetches shard state (a node joins, a primary is unassigned), each node's started-shards
listing validates every shard copy that is not open by opening its local Lucene index (`Store.tryOpenIndex`), unless
the shard's persisted `ShardStateMetadata` says its data location is `REMOTE`. Only searchable snapshot indices were
written as `REMOTE`. A store plugin whose directories keep the data off the local disk had every copy reported with a
store exception, so its primaries could not be allocated after a restart.

### The change

`IndexStorePlugin.DirectoryFactory.isDataRemote(IndexSettings)`, default `false`, lets a store type declare that its
data is not on the node's disk. `Store.isDataRemote()` asks the index's factory, and `IndexShard` persists `REMOTE`
shard state when it is true. `RemoteSnapshotDirectoryFactory` declares its data remote.

### Non-obvious choices

- **The factory declares it, not a setting.** Whether data is local is a fact about the store type, so the store type
  states it. A user setting could only disagree with it.
- **The answer must never change for an index.** Shard state is written only when a shard is created on a node and
  when its primary flag or allocation id changes, and the gateway trusts the last state written. The javadoc says so,
  and that the method runs on the cluster applier thread, so it must be cheap and must not throw.
- **`IndexModule`'s wrapper delegates it.** `IndexModule` wraps the resolved factory to wrap its directories, and the
  `Store` is given the wrapper. Without the delegation the answer would always be the default. The same applies to
  the other new factory methods below.
- **Searchable snapshots keep their old check too.** `IndexShard` still writes `REMOTE` when the searchable snapshot
  repository setting is present, so a searchable snapshot store built without `RemoteSnapshotDirectoryFactory` behaves
  as before.

## 6. The SHARED_STORE replication type

**Commits:** [3ff0a744db7](https://github.com/aspen-ddp/OpenSearch/commit/3ff0a744db7) (the type and its validation),
[61991b9abe7](https://github.com/aspen-ddp/OpenSearch/commit/61991b9abe7) (refusing writable replica engines; migration
order), [7f0fcb732c0](https://github.com/aspen-ddp/OpenSearch/commit/7f0fcb732c0) (an index setting provider's choice
survives the cluster default).

### The problem

A store whose copies share one index needs replicas that open the primary's index read-only and receive neither
operations nor files. Neither existing type fits. Document replication has every replica index each operation into its
own copy. Segment replication copies the primary's segments to each replica, and its replica engine,
`NRTReplicationEngine`, deletes files not in its last commit at startup (on a shared index, the primary's live
segments), commits on each new primary generation and on close, and writes its own translog.

### The change

- `ReplicationType.SHARED_STORE` (`@ExperimentalApi`): every copy of a shard is the same index; replicas open it
  read-only. `IndexSettings.isSharedStore()` and `Metadata.isSharedStoreEnabled(String)` report it.
- `IndexStorePlugin.DirectoryFactory.isStoreShared(IndexSettings)`, default `false`: the store type declares that every
  copy of a shard opened through it is the same index. A shared store implies remote data. `Store.isStoreShared()`
  asks the factory, through `IndexModule`'s wrapper.
- **Validation, both ways,** when `IndexModule` resolves the store type: `SHARED_STORE` on a store type that is not
  shared is refused, and so is a shared store type under any other replication type. `SHARED_STORE` is refused with
  the remote store (index setting or remote-store node), the remote translog, pluggable data formats and an ingestion
  source. A shared factory that does not declare its data remote is a plugin bug (`IllegalStateException`).
- **The engine.** A shared-store replica, and a relocation target until `FINALIZE`, is wired with
  `EngineConfig.isReadOnlyReplica()`, as a segment-replication replica is, so the plugin's engine factory can open a
  read-only engine for it. `Engine.isReadOnlyReplica()` (false by default, true for `NRTReplicationEngine`) lets the
  rest of OpenSearch ask an engine what it is; `EngineBackedIndexer`'s replica detection now asks it instead of testing
  for `NRTReplicationEngine`.
- **Everywhere else it is not segment replication.** `isSegRepEnabledOrRemoteNode`, `isSegRepLocalEnabled` and the
  `SEGMENT` checks in allocation, search-only scaling and remote migration are false for it, and it gets no
  merged-segment warmer (there are no merged segments to pre-copy to replicas that read the primary's index).

### Non-obvious choices and trade-offs

- **A new mode rather than segment replication with the copying removed.** Reusing `NRTReplicationEngine` would have
  meant overriding each of its file deletions, commits and translog writes, tying the plugin to internals that change
  often. And "segment replication that does not replicate segments" is a hard argument to make upstream. The new mode
  is the largest part of the fork (some twenty `IndexShard` gates and the recovery path), but it is independent of
  segment replication's internals and is a general mode any shared store can use.
- **A replication type and a store declaration, checked against each other.** The store type knows whether copies are
  shared, but decisions about routing, the replication tracker and allocation are made where no `Store` exists, so the
  mode must also be readable from index metadata. Validating both directions means they can never disagree.
- **Not a cluster default.** `cluster.indices.replication.strategy` refuses `SHARED_STORE`: it depends on the index's
  store type, so it cannot be every index's default.
- **An index setting provider's choice wins.** The plugin's `IndexSettingProvider` sets `SHARED_STORE` for its indices,
  as it sets the store type. `MetadataCreateIndexService` applied the cluster default replication strategy after
  providers, replacing it. [7f0fcb732c0](https://github.com/aspen-ddp/OpenSearch/commit/7f0fcb732c0) keeps a
  `SHARED_STORE` that is already set by the request, a template or a provider.
- **Remote store migration.** Migration forces `SEGMENT` on every new index. It leaves a requested `SHARED_STORE`
  alone, so the index fails with the message about the remote store rather than a confusing one about its store type.
  The first version parsed the requested type before deciding, which changed behaviour for unparseable values and for
  `DOCUMENT` with the remote store; [61991b9abe7](https://github.com/aspen-ddp/OpenSearch/commit/61991b9abe7) compares
  the raw value instead and keeps the original order otherwise.
- **No engine plugin, no index.** A `SHARED_STORE` index whose plugins supply no engine factory would get
  `InternalEngineFactory`, and a replica would open an `IndexWriter` on the primary's index. `IndicesService` refuses
  such an index. As a defence in depth, `EngineBackedIndexerFactory` closes and refuses an engine that does not report
  `isReadOnlyReplica()` for a read-only replica config. That check runs after the engine is constructed, and
  `InternalEngine` opens its writer in its constructor, so it limits the damage rather than preventing it; the
  `IndicesService` refusal is the real guard.

## 7. Replicas off the write path

**Commits:** [7b68e82e4c3](https://github.com/aspen-ddp/OpenSearch/commit/7b68e82e4c3),
[0a32e261864](https://github.com/aspen-ddp/OpenSearch/commit/0a32e261864) (relocation targets)

### The problem

With one index and one translog, a write is complete once the primary has appended it to the store's fenced translog.
Sending it to replicas would at best duplicate work, and at worst have them write to the primary's index. Everything
built on replicas receiving operations (the global checkpoint as the minimum of the copies' local checkpoints,
retention leases per copy, in-sync marking that waits for a copy to catch up) has no meaning for them.

### The change

The model is the one OpenSearch already uses for remote-store indices with fencing, keyed on
`IndexSettings.isSharedStore()`:

- **Replication modes.** `TransportReplicationAction` builds a `ReplicationModeAwareProxy` for a shared store whatever
  the nodes' attributes. The default mode is `NO_REPLICATION`, so global checkpoint and lease syncs, flush, resync,
  close and block verification never reach replicas.
  - Bulk is `NO_REPLICATION` under `Durability.REQUEST`: an operation is acknowledged only after its fenced append, so a
    stale primary cannot acknowledge one. Under `ASYNC` it is `PRIMARY_TERM_VALIDATION`, so a stale primary learns it
    is stale from its replicas, as remote-store indices do.
  - Refresh stays `FULL_REPLICATION`: a refresh is how a replica's read-only engine opens the primary's latest
    published point.
  - A primary relocation target gets the action's mode like any replica: it becomes primary from the shared store, not
    by receiving operations.
- **Checkpoints and leases.** `ReplicationTracker` counts only the primary as replicated. The global checkpoint is the
  primary's own; a copy is marked in-sync at once; only the primary's peer-recovery retention lease is current. A
  primary that activates without a lease creates its own, as a remote-store primary does, since leases are not synced
  to replicas and a promoted replica may hold none.
- **Primary term bumps.** A replica neither resets its engine (it reads the primary's index) nor rolls a translog (it
  has none).
- **Reads.** Realtime get, multi get and term vectors route to the primary, as under segment replication, so they see
  every acknowledged write. Search idle is off: replicas see new data only by refreshing on the refresh interval.
- **Replay.** An operation that is stale against Lucene is skipped rather than added as a stale op, as under segment
  replication, because a promoted replica replays the shared translog from a local checkpoint that may be behind the
  index it reads.

### Non-obvious choices

- **The relocation target is not replicated either.** The first version counted it as replicated, as the tracker does
  for a remote-translog relocation target. But the proxy sends it no operations, so its tracked local checkpoint never
  moved: marking it in-sync could wait forever, and once in-sync it would have pinned the global checkpoint for the
  whole relocation. [0a32e261864](https://github.com/aspen-ddp/OpenSearch/commit/0a32e261864) fixes this. On the
  hand-off, the target recomputes which copy is replicated (its own entry), and raises its own local checkpoint in the
  inherited context to the global checkpoint it knows of. That value never exceeds its real local checkpoint, and keeps
  the global checkpoint from moving backwards.
- **The lease of the copy's own allocation.** The target activates with the old primary's routing table, in which the
  old primary is still the primary. For a shared store it creates (and counts as current) the lease of its own
  allocation, not of the routing table's primary, so its lease cannot expire in the window before the next cluster
  state.
- **Assertions are relaxed, not removed.** The assertions that every tracked copy is replicated and holds a lease, and
  that an in-sync copy's local checkpoint is at least the global checkpoint, are skipped only for a shared store.
- **Unchanged and why.** Segment replication pressure, its stats and `GlobalCheckpointSyncAction` need no change: the
  first two are gated on `isSegRepEnabledOrRemoteNode()`, false for a shared store, and the third's replica side is no
  longer reached.

## 8. Copy-free peer recovery

**Commit:** [a7dd8ff299b](https://github.com/aspen-ddp/OpenSearch/commit/a7dd8ff299b)

### The problem

Peer recovery assumes each copy owns its files. The source sends files (phase 1) and operations (phase 2). The target
runs local recovery (which opens an engine), snapshots its store metadata (which takes `write.lock` when no engine is
open), deletes files to match the source, creates a new translog history and flushes. On a shared index every one of
those deletes, rewrites or locks the primary's data.

### The change

`RecoverySourceHandlerFactory` picks a new
[`SharedStorePeerRecoverySourceHandler`](https://github.com/aspen-ddp/OpenSearch/blob/lucene-on-aspen/server/src/main/java/org/opensearch/indices/recovery/SharedStorePeerRecoverySourceHandler.java)
for any shared-store shard, replica recovery and primary relocation alike. It waits for the target to be in the
routing table, has the target open its engine, initiates tracking (the copy is not replicated, so it is in-sync at
once) and finalizes. There is no phase 1, no phase 2, no retention lease for the target and nothing to trim. Finalizing
asks a replica target to refresh, as it asks a segment-replication target to replicate; for a relocation it passes the
same request to `IndexShard.relocated` as the step that makes the target writeable.

On the target, for a shared store: no local recovery and no `CheckIndex` (which takes `write.lock`); no remote segment
download or translog verification; the start request carries `Store.MetadataSnapshot.EMPTY` without reading the store;
finalizing neither syncs, rolls, trims nor flushes the translog. `SegmentReplicationTargetService`'s forced-sync handler
refreshes the read-only engine instead of starting a replication round, then, for a relocation target, resets to a
writeable engine as before. Segment replication checkpoints are ignored for shared-store shards.

### Non-obvious choices

- **A separate source handler instead of flags in the existing ones.** The shared-store recovery skips nearly every
  step of the others. A small handler of its own is easier to review than conditionals through
  `RecoverySourceHandler`'s phases, and leaves those paths untouched.
- **The target refuses what it should never receive.** `RecoveryTarget.cleanFiles`, `writeFileChunk`,
  `receiveFileInfo` and `indexTranslogOperations` throw `IllegalStateException` for a shared store. The source never
  sends them, so a mismatch (an old node, a bug) fails the recovery instead of deleting or rewriting the primary's
  files.
- **Reusing segment replication's forced sync.** Shared-store copies are replication targets (`isReplicationTarget()`
  follows the engine), so they reach that handler, which already sits at the right point of the relocation hand-off.
  Only its body differs for a shared store.
- **What stays for the next commit.** This commit leaves `IndexShard.relocated` unchanged; releasing `write.lock` before
  the hand-off is section 9.

## 9. Promotion and relocation with one writer

**Commits:** [99b127e2883](https://github.com/aspen-ddp/OpenSearch/commit/99b127e2883) (promotion and hand-off),
[544bd935bd5](https://github.com/aspen-ddp/OpenSearch/commit/544bd935bd5) (keep serving while becoming writeable),
[4a210eddf0c](https://github.com/aspen-ddp/OpenSearch/commit/4a210eddf0c),
[3a0a747408e](https://github.com/aspen-ddp/OpenSearch/commit/3a0a747408e) and
[76ccdcac75b](https://github.com/aspen-ddp/OpenSearch/commit/76ccdcac75b) (closing, commits and locking during the reset)

This is the most intricate part of the fork and most of the `IndexShard` diff. The invariant is simple: **the shared
index never has two writers, and nothing writes to it before taking `write.lock`.** The store's `write.lock` is
exclusive across nodes; it is the fence.

### Promotion

A promoted shared-store replica takes segment replication's path through `resetEngineToGlobalCheckpoint`, with these
differences for a shared store:

- it does not `sync()` or `flush()` its current engine (that would write to the primary's index without the lock);
- it reads the global checkpoint from the shared translog, through the translog provider, when it is not yet in
  primary mode;
- it replays the whole shared translog above the last commit, rather than up to its own local checkpoint, which never
  advanced;
- the new engine's `IndexWriter` takes `write.lock` before anything writes to the index.

The replay replaces the operations a document-replication replica would have received. With request durability every
acknowledged write is in the shared translog, so nothing acknowledged is lost.

### Relocation hand-off

In `IndexShard.relocated`, after operations are blocked and before the target is asked to become writeable, a primary
whose store is shared flushes and swaps its engine for a `ReadOnlyEngine` on its newest commit, closing its
`IndexWriter` and releasing `write.lock`. The target then takes the lock without waiting and replays the little that
is in the translog past the flush. If the hand-off fails after the release, the source reopens a writeable engine while
operations are still blocked; if it cannot (the target took the lock), it fails the shard, and the cluster manager
reallocates it. The release and reopen wrap the existing hand-off code, which is otherwise unchanged.

### Keeping the copy serving while it becomes writeable

For other indices, the reset swaps in an interim `ReadOnlyEngine` on the newest commit while it builds the writeable
engine. For a shared store that was wrong in two ways ([544bd935bd5](https://github.com/aspen-ddp/OpenSearch/commit/544bd935bd5)):

- The replica's engine shows the latest point the primary *published* (a refresh), which may be far ahead of the
  newest *commit*. Searches on the promoted copy would lose documents it had just been returning, all of them for an
  index never flushed.
- Creating the writeable engine may wait a long time for `write.lock`: a crashed primary holds it until its lease
  expires.

So a shared-store copy keeps its current read-only engine serving searches and refreshing until the new engine is
created and has replayed the translog, then swaps it in and closes the old one. Operations stay blocked throughout, as
before.

### The window during the reset

Keeping the old engine current while a new one is built raised three follow-up problems, each fixed in its own commit:

- **Closing the shard must release the lock**
  ([4a210eddf0c](https://github.com/aspen-ddp/OpenSearch/commit/4a210eddf0c)). The new engine holds `write.lock` but
  was known only to the reset, so closing the shard (a cancelled relocation, a failed shard, a deleted index) returned
  with it still open. The shard now keeps it as a *pending* engine under `engineMutex`; closing the shard closes it,
  and returns only once the lock is released.
- **Index commits must be pinned** ([3a0a747408e](https://github.com/aspen-ddp/OpenSearch/commit/3a0a747408e)).
  Before the new engine exists, commits handed out by the replica engine are pinned by nothing, and the new engine's
  first flush could delete files a snapshot is reading. During that window `acquireLastIndexCommit`,
  `acquireSafeIndexCommit`, `acquireLastCommittedSnapshot` and `acquireSafeCatalogSnapshot` throw
  `AlreadyClosedException`, as the interim engine of other resets does. Once the pending engine exists, commits come
  from it (its deletion policy holds them), ignoring `flushFirst`, since it refuses flushes until its replay is done.
- **Do not block the cluster applier**
  ([76ccdcac75b](https://github.com/aspen-ddp/OpenSearch/commit/76ccdcac75b)). Creating the engine under
  `engineMutex` meant that closing the shard, which takes the mutex on the cluster applier thread, waited out the
  lock wait (tens of seconds with default leases) and stalled cluster-state application on the node. The reset now
  marks itself in progress under the mutex, creates the engine outside it, and re-takes it: if the shard closed
  meanwhile, it closes the new engine at once and fails. The flag is cleared before the pending engine so that
  `commitSource()`, which reads both without the mutex, never sees neither while a reset is still under way. The
  source's reopen after a failed hand-off now goes through the same path, as it can wait for the lock the same way.

The same commit also has a shared-store replica refuse index commits and catalog snapshots outside a reset. Nothing
takes them from a replica (its store listing is empty, recovery copies nothing, snapshots run on primaries), and
nothing would pin the commits of the index it reads, which the writer may delete. `snapshotStoreMetadata` stays
readable.

### Trade-offs

- **Writes pause during a relocation hand-off** from the source's flush to the target's replay. The pause grows with
  what is unflushed, not with the shard's size; there is no data copy.
- **Complexity in `IndexShard`.** The alternative, a separate shard implementation for shared stores, would have
  duplicated far more. Every new branch is keyed on `isSharedStore()` or `Store.isStoreShared()`, and the tests drive
  each interleaving (close during the lock wait, close during the replay, snapshot during the reset, hand-off failure
  before and after the release) with an in-JVM `write.lock` shared by the test's directories.

## 10. Disk accounting for remote data

**Commits:** [ef2cbaad2e5](https://github.com/aspen-ddp/OpenSearch/commit/ef2cbaad2e5),
[0dbf851e5ce](https://github.com/aspen-ddp/OpenSearch/commit/0dbf851e5ce),
[e77e52ac25b](https://github.com/aspen-ddp/OpenSearch/commit/e77e52ac25b)

### The problem

Cluster info records each shard's size from its store stats, and `DiskThresholdDecider` charges that size to any node
that would hold the shard. A shard whose data is remote costs a node nothing, yet was charged its full size: a node
with plenty of room could refuse a relocating shard larger than its free bytes.

### The change

- `StoreStats` gains a **local size**, the part of the store on the node's disk. It defaults to the full size, is
  summed by `add()`, and crosses the wire to nodes on or after 3.11.0 (a stream from an older node reads back with the
  full size as the local size). It is not in the REST output, so index and node stats still show each store's full
  size.
- `Store.stats` reports, for a store whose data is remote, the local size its factory reports through a new
  `DirectoryFactory.localSizeInBytes(IndexSettings, Directory)` (default 0), and the full size otherwise.
- `InternalClusterInfoService` records the local size as the shard's size, so `DiskThresholdDecider` charges such a
  shard nothing, or only what is cached locally. Node-level watermarks, read from the file system, are unchanged.

### Non-obvious choices

- **A new field rather than changing the store size.** Index stats should keep reporting how big an index is; only
  allocation should see what is on the node. A second figure serves both, without changing any REST output.
- **The factory reports its local bytes.** A store with remote data may still keep a local copy or a cache (the
  plugin's hot nodes keep a full mirror). With a fixed 0, those bytes would have been invisible to disk-based
  allocation. The directory passed in is the store's, which wraps the factory's; the javadoc points implementations to
  `FilterDirectory.unwrap`. It runs on every stats request, so it must be cheap and must not throw.
- **Searchable snapshots are left as they were.** Their factory declares remote data, but they keep reporting their
  full size: `DiskThresholdDecider` already leaves them to `WarmDiskThresholdDecider`, which weighs their full size
  against the node's file cache.

## 11. Allocation of shared-store shards

**Commits:** [e44bc58527b](https://github.com/aspen-ddp/OpenSearch/commit/e44bc58527b) (replicas),
[db174d5bcab](https://github.com/aspen-ddp/OpenSearch/commit/db174d5bcab) (store listing),
[bd27f8fc9eb](https://github.com/aspen-ddp/OpenSearch/commit/bd27f8fc9eb) and
[902c7b67585](https://github.com/aspen-ddp/OpenSearch/commit/902c7b67585) (lost primaries)

OpenSearch's gateway allocators place existing shard copies where their data is. A shared-store copy has no data on
any node, so their logic either finds nothing or waits for nothing.

### Replicas: no delay, no store matching

When a node leaves, its replicas are delayed (`index.unassigned.node_left.delayed_timeout`, a minute by default) so it
can rejoin and reuse its copy; the delay ends early only for a node whose files match the primary's. A shared-store
replica never matched, so it waited out the full delay even after its node rejoined.

- `UnassignedInfo.getNodeLeftDelayedTimeout` is zero for a `SHARED_STORE` index, whatever the settings. Every
  delayed-allocation decision goes through it, so no replica is marked delayed, no delayed reroute is scheduled, and
  health reports no delayed shards.
- `ReplicaShardAllocator` is no longer responsible for shared-store replicas. A new
  `BaseGatewayShardAllocator.isResponsibleFor(ShardRouting, RoutingAllocation)` (defaulting to the existing
  one-argument method) is used by the single-shard and batch decisions and the batch timeout path. The shards allocator
  then places these replicas on any eligible node at once, as it does replicas of a new index, and the replica
  allocator never cancels their recoveries for a "better" node.
- `TransportNodesListShardStoreMetadataHelper` answers an empty listing for a shared-store shard without looking at
  the file system. An open copy would list the shared index's files, which say nothing about the node; and reading the
  store at the local path created an empty `index` directory on a node that keeps nothing for the shard.

**Why treat the delay as zero rather than cancel it once a node can take the copy?** The delay exists only to wait for
reusable data. With none, there is nothing to wait for; a zero delay keeps the routing table, health and the allocation
explain API consistent with what the allocator does, and needs no new trigger.

### Lost primaries: allocate on any node

With no active copy, the primary allocator places an `EXISTING_STORE` primary only on a node that reports an in-sync
copy, and otherwise leaves the shard red (`NO_VALID_SHARD_COPY`) until that node returns. A shared-store shard could be
served by any node at once.

A new dynamic index setting, **`index.shared_store.allocate_lost_primary`** (boolean, default `true`,
`@ExperimentalApi`, ignored for other replication types), makes `PrimaryShardAllocator.isResponsibleFor` false for an
existing-store primary of a `SHARED_STORE` index. The shards allocator then places it as a new primary, under the
usual deciders and awareness. OpenSearch's own handling does the rest: initializing a primary from unassigned raises
its term (which fences the old primary, if it is still alive behind a partition), and since the new allocation id is
not in the in-sync set, `IndexMetadataUpdater` resets the set to it, keeping the history UUID.

**Why not upstream's auto-restore design** ([#22904](https://github.com/opensearch-project/OpenSearch/issues/22904),
`maybeAutoRestoreFromRemoteStore`)? That design keeps the primary allocator responsible, fetches every node's shard
state, prefers a node with a local copy, waits out the node-left delay, and converts the shard to a remote-store
recovery only when no copy is found. That is right when recovering a local copy is cheaper than downloading from the
remote store. A shared-store copy holds nothing on any node, so following it would add a cluster-wide fetch before
every lost primary is placed, let stale local state steer placement, and keep two code paths where one serves.
Declining responsibility matches what the fork already does for shared-store replicas.

**Why on by default, when upstream's is opt-in?** Upstream's opt-in guards the case where a new primary could diverge
from an old one that is still running. A shared store is always fenced: the new primary's higher term locks out the
old one. An opt-in would only leave new clusters red on node loss.

**What it gives up** ([902c7b67585](https://github.com/aspen-ddp/OpenSearch/commit/902c7b67585)): the primary is never
*force*-allocated. The gateway allocator would force a primary back onto the node holding its copy even when
`cluster.routing.allocation.enable` is `none` or `new_primaries`, or when filters exclude every node. Under this setting
the primary follows every decider, as a new primary does, so in those states it stays unassigned (even after its old
node returns) until allocation is enabled again. The setting's javadoc says so, and a test pins it. Setting it to
`false` restores stock behaviour.

## 12. Engine stats for plugin engines

**Commit:** [eddb59f75f6](https://github.com/aspen-ddp/OpenSearch/commit/eddb59f75f6)

Every engine reports segments through `Engine.getSegmentInfo(SegmentInfos, boolean)` and completion stats through
`CompletionStatsCache`. Both were package-private, so an engine supplied by an `EnginePlugin` (the plugin's read-only
replica engine) could only report them by copying OpenSearch's code. `getSegmentInfo` becomes `protected final` and
`CompletionStatsCache` public, both `@ExperimentalApi`. Only visibility changes; the existing tests cover the
behaviour.

## 13. New public API at a glance

All new API is `@ExperimentalApi`.

| API | Kind | Default | Section |
|---|---|---|---|
| `EnginePlugin.getTranslogProvider(IndexSettings)` | plugin hook | `Optional.empty()` | [4](#4-the-translog-provider) |
| `TranslogProvider`, `TranslogManagerContext`, `ShardTranslogContext`, `LocalTranslogProvider` | types | (local translog) | [4](#4-the-translog-provider) |
| `EngineConfig.getTranslogProvider()`, `IndexShard.translogProvider()`, `IndexShard.shardTranslogContext()` | accessors | | [4](#4-the-translog-provider) |
| `Store.trimUnsafeCommits(long)` (the `Path` overload deprecated) | method | | [4](#4-the-translog-provider) |
| `IndexStorePlugin.DirectoryFactory.isDataRemote(IndexSettings)` | plugin hook | `false` | [5](#5-stores-whose-data-is-remote) |
| `IndexStorePlugin.DirectoryFactory.isStoreShared(IndexSettings)` | plugin hook | `false` | [6](#6-the-shared_store-replication-type) |
| `IndexStorePlugin.DirectoryFactory.localSizeInBytes(IndexSettings, Directory)` | plugin hook | `0` | [10](#10-disk-accounting-for-remote-data) |
| `Store.isDataRemote()`, `Store.isStoreShared()` | methods | | [5](#5-stores-whose-data-is-remote), [6](#6-the-shared_store-replication-type) |
| `ReplicationType.SHARED_STORE` (`index.replication.type`) | enum value | | [6](#6-the-shared_store-replication-type) |
| `IndexSettings.isSharedStore()`, `Metadata.isSharedStoreEnabled(String)` | methods | | [6](#6-the-shared_store-replication-type) |
| `Engine.isReadOnlyReplica()` | method | `false` (`true` for `NRTReplicationEngine`) | [6](#6-the-shared_store-replication-type) |
| `StoreStats.getLocalSizeInBytes()` | method, on the wire from 3.11.0 | full size | [10](#10-disk-accounting-for-remote-data) |
| `index.shared_store.allocate_lost_primary` | dynamic index setting | `true` | [11](#11-allocation-of-shared-store-shards) |
| `BaseGatewayShardAllocator.isResponsibleFor(ShardRouting, RoutingAllocation)` | method | delegates to the one-argument form | [11](#11-allocation-of-shared-store-shards) |
| `Engine.getSegmentInfo` (now `protected final`), `CompletionStatsCache` (now public) | visibility | | [12](#12-engine-stats-for-plugin-engines) |

## 14. Compatibility and what is deliberately unsupported

**For clusters that do not use these extension points, nothing changes.** Every new hook has a default that keeps the
old behaviour, every new path is keyed on a plugin's declaration or on `SHARED_STORE`, and `LocalTranslogProvider`
carries the code the translog call sites ran before. Binary compatibility of the public API is kept (the deprecated
`Store.trimUnsafeCommits(Path)`); `StoreStats` serialization is version-gated at 3.11.0.

**Refused at index creation**, because their meaning together is not defined yet:

| Combination | Why |
|---|---|
| plugin translog provider + remote translog, segment replication or remote-store node | each ships translog data its own way |
| plugin translog provider + custom `TranslogDeletionPolicyFactory` | the provider would ignore it |
| plugin translog provider or `SHARED_STORE` + pluggable data formats or an ingestion source | each keeps a shard's data its own way |
| `SHARED_STORE` + remote store | the remote store copies a shard's files to every copy |
| `SHARED_STORE` on a store type that is not shared, or a shared store type under another type | the two must agree |
| `SHARED_STORE` with no engine plugin | `InternalEngine` would open a writer on a replica |
| `SHARED_STORE` as `cluster.indices.replication.strategy` | it depends on the store type |

**Known limitations, as built:**

- Replicas see new data by refreshing on the refresh interval; there is no push, and no replication lag statistic or
  backpressure for shared-store replicas.
- `index.replication.type` is final, as before, so an existing index cannot be converted to `SHARED_STORE`; it must
  be reindexed.
- `opensearch-shard remove-corrupted-data` works on local translog files only.

## 15. Reviewing tips

- **Read in commit order.** Each commit is one coherent change with its tests, and later commits fix gaps found in
  earlier ones (the relocation target in section 7, the reset's window in section 9). The commit messages state what
  each fix changes and why, and which test failed before it.
- **Look for the key.** Almost every change outside the new types is a branch on `isSharedStore()`,
  `Store.isStoreShared()`, `Store.isDataRemote()` or the configured translog provider. The `else` side is the code
  that was there before.
- **Tests to start with:**
  - `IndexShardTests`, the `testSharedStore*` tests: promotion, relocation, aborted hand-offs, and closing and
    snapshotting during a reset, over a shared in-JVM `write.lock` that records each copy's takes, waits, releases and
    writes. `IndexShardTestCase` gains `newSharedStoreShard` and a `WriteRefusingDirectory` that fails any delete,
    rename, file creation or `write.lock`, used to prove a replica's recovery writes nothing.
  - `SharedStorePeerRecoverySourceHandlerTests` and `RecoveryTargetTests` for copy-free recovery.
  - `ReplicationTrackerTests` for checkpoints and leases.
  - `ReplicationModeAwareProxyTests`, `TransportReplicationActionTests` and `TransportShardBulkActionTests` for the
    write path.
  - `EngineConfigFactoryTests`, `InternalEngineTests`, `NoOpEngineTests` and `LocalTranslogProviderTests` for the
    translog provider.
  - `IndexModuleTests` and `MetadataCreateIndexServiceTests` for validation.
  - `ReplicaShardAllocatorTests`, `PrimaryShardAllocatorTests`, their batch variants, `UnassignedInfoTests`,
    `SharedStorePrimaryAllocationTests` and `DataRemoteDirectoryFactoryIT` for allocation.
  - `StoreTests`, `DiskThresholdDeciderTests` and `DiskUsageTests` for disk accounting.
- **The plugin side.** To see the extension points in use: `AspenEnginePlugin` and `AspenTranslogProvider` (the
  translog), `AspenDirectoryFactory` (`isDataRemote`, `isStoreShared`, `localSizeInBytes`) and `AspenReplicaEngine`
  (the read-only replica engine) in this repository, described in [Design.md](Design.md).
