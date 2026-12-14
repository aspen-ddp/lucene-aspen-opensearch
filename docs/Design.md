# lucene-aspen-opensearch Design

This document describes lucene-aspen-opensearch: an OpenSearch plugin that stores each shard's Lucene index and
translog in Aspen through lucene-aspen. It is kept up to date with the code (see `CLAUDE.md`); parts designed but not
yet built are marked **planned**. The dated specs in `docs/superpowers/specs/` record how each part was decided;
where they and this document differ, this document and the code are current.

**Status:** the translog is implemented: the fork's translog provider, `AspenEnginePlugin`, `AspenTranslogProvider`
and `AspenTranslogManager`, tested at the engine level on an in-memory Aspen system, crash and takeover included. It
was specified in `docs/superpowers/specs/2026-12-13-translog-provider-design.md`, revising
`2026-12-12-opensearch-translog-design.md`. The store plugin is partly implemented (the `aspen` store type, the node's
client, a directory per shard and index deletion; allocation is planned); copy-free replicas and fast failover are
planned, outlined below and in `Todo.txt` (items 1 to 3).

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
  index in place instead of copying it, and no local copies at all. Any node can take over a shard by opening its
  index. It needs a translog in Aspen (OpenSearch's remote translog comes only with its remote segment store) and a
  replica mode OpenSearch does not have.

How lucene-aspen's parts map onto OpenSearch's:

| OpenSearch | Route B |
|---|---|
| local translog, or remote translog in an object store | `AspenTranslogManager` over an `AspenLog` |
| shard files on the node's disk, copied to replicas | one `AspenDirectory` per shard on a shared Aspen index |
| segment replication: replicas copy each refresh's new files | replicas open each published refresh in place through `AspenNrtReaderManager`, at the primary's refresh cadence (about a second), without committing that often (planned) |
| hot tier (local disk) | lucene-aspen's mirror mode: a local copy of each commit read through `MMapDirectory` |
| warm tier (remote data, cached on disk) | lucene-aspen's remote mode: block reads from Aspen through a block cache (no on-disk tier yet) |
| remote store fence (conditional writes) | lucene-aspen's `write.lock` fence, which every writer transaction and log append checks |
| replica promotion in seconds | a takeover of `write.lock` and a translog replay; today it waits up to `leaseExpiry` (30 s) for a crashed primary |

## OpenSearch fork

The plugin targets a fork of OpenSearch (`aspen-ddp/OpenSearch`, checked out at `../OpenSearch`), not a stock release.
Route B needs seams OpenSearch keeps from plugins: on stock OpenSearch the translog would need reflection and a fake
local translog file, and copy-free replicas could not be built cleanly at all. Changes to OpenSearch are made on its
branch `lucene-on-aspen`, kept rebasable on upstream main, and designed as general extension points that follow
OpenSearch's own architecture and contribution standards, so they can be proposed upstream as they are (`Todo.txt`
item 5). The plugin builds against the branch's 3.11.0-SNAPSHOT jars, published to the local Maven repository.

- **Translog provider (implemented):** `EnginePlugin.getTranslogProvider(IndexSettings)` returns a provider that creates
  a shard's `TranslogManager` (handed a persisted-sequence-number consumer), reads its last synced global checkpoint,
  and starts a new history; for an engine that opens no translog manager of its own (`ReadOnlyEngine`, and the
  `NoOpEngine` of a closed index) it also reads the translog's stats and trims it. Every place OpenSearch read or
  created local translog files goes through it; OpenSearch's own behaviour is the default provider
  (`LocalTranslogProvider`, which keeps the code those places ran). Plugin providers are allowed only for
  document-replication `InternalEngine` indices on a local store until item 2, and not with a plugin's custom
  `TranslogDeletionPolicyFactory`, which a plugin provider would ignore. `Store.trimUnsafeCommits(Path)` stays,
  deprecated, beside the new `trimUnsafeCommits(long)`, so the public API stays compatible (`:server:japicmp`).
- **Remote data location (implemented):** `IndexStorePlugin.DirectoryFactory.isDataRemote(IndexSettings)` (default
  false) declares that the directories a factory creates keep the shard's data off the node's local disk;
  `Store.isDataRemote()` asks the store's factory (`IndexModule` wraps the store type's factory to wrap its
  directories, and the wrapper delegates `isDataRemote`). `IndexShard` then persists the shard's `ShardStateMetadata`
  with `IndexDataLocation.REMOTE`, as it already did for searchable snapshot indices, and at node startup the gateway
  (`TransportNodesGatewayStartedShardHelper`) reports such a copy without opening a local Lucene index, which a shard
  in Aspen does not have. Factories that do not override it, OpenSearch's own included, behave as before.
- **A store shared with the primary (planned, item 2):** a replica mode in which replicas neither commit nor copy files.
  Needs its own spec.

## The translog (implemented)

Specified in `docs/superpowers/specs/2026-12-13-translog-provider-design.md`. In short:

- The engine is OpenSearch's own `InternalEngine`. `AspenEnginePlugin` returns an `AspenTranslogProvider` when the final
  index setting enabling Aspen is set; the provider creates an `AspenTranslogManager` for the shard's `AspenDirectory`,
  reads the global checkpoint through a read-only view of the log (no `write.lock` needed), and starts a new history by
  taking `write.lock` briefly, writing a global-checkpoint record and trimming everything before it. Until items 1 and
  2, the plugin refuses replicas and resize for these indices.
- `AspenEnginePlugin` and its setting. `index.aspen.enabled` (boolean, default false, `IndexScope` and `Final`: an index
  never switches storage) is registered by `getSettings`; `getTranslogProvider` returns an `AspenTranslogProvider` when
  it is true. Until items 1 and 2 lift them, two refusals apply, at different places. The setting's own validator, run
  on the request's settings, refuses `index.number_of_replicas` above 0 (`index.aspen.enabled requires
  index.number_of_replicas = 0: replicas of Aspen indices are not supported yet`); OpenSearch's default is 1, so an
  index created without an explicit `index.number_of_replicas: 0` is refused too. It also refuses an enabled
  `index.auto_expand_replicas` (any value but `false`, since auto-expansion raises the replica count in cluster state
  without running validators). The shrink, split and clone refusal is in `onIndexModule`: `index.resize.source.uuid` is
  added to the target's settings after the request's settings are validated, so no validator sees it, but
  `MetadataCreateIndexService` creates a temporary `IndexService` from the final settings before it publishes the index
  and `IndicesService` calls `onIndexModule` for it, so the resize request fails with `an index.aspen.enabled index
  cannot be the target of shrink, split or clone yet`. Combining it with remote translog, segment replication, pluggable
  data formats, an ingestion source or a custom translog deletion policy is refused by OpenSearch's
  `EngineConfigFactory`, not by the plugin.
- `AspenTranslogProvider`'s shard-level calls. It finds the `AspenDirectory` under the store's
  wrappers (any other store fails, naming `index.aspen.enabled`). `readLastSyncedGlobalCheckpoint` reads the tail of
  the read-only view segment by segment, from the last segment in which a record starts back towards the start,
  stopping at the first that holds a global-checkpoint record; a missing log, another history or no such record fails
  `TranslogCorruptedException` (source `aspen log translog of <index>`). `createNewHistory` fails
  `LockObtainFailedException` at once while a crashed writer's lease holds `write.lock`. `newTranslogManager` creates
  an `AspenTranslogManager` with the provider's `LogOptions` and read window (16 MiB by default).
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
    directory's `ioTimeout`, as the log's own blocking calls are; `drainSync` blocks new syncs until released. Both
    `syncTranslog` and `ensureTranslogSynced` tell the event listener (`onAfterTranslogSync`, whose engine side trims
    the translog) after the sync, holding no sync permit: its failure reaches the caller without failing the engine,
    as in `InternalTranslogManager`, while a failed sync goes to `onFailure`.
  - *Failure.* A failed batch breaks the log; a sync that times out is treated alike. The cause becomes the tragic
    exception (`getTragicExceptionIfClosed`), thrown as is by the call that met it, and every later call throws
    `AlreadyClosedException` with it as the cause, so the engine fails the shard. A failed sync is also reported to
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
  - *Locks.* A fair semaphore gates syncs (`drainSync` takes every permit); a completion lock serializes durable
    records' processing, and the persisted-sequence-number consumer is called under it; a state lock guards the
    manager's fields, never held across a call into OpenSearch. They are taken in that order. `add` holds the
    engine's read lock, as `Translog.add` does.
- The log is fenced by the shard's `write.lock`, which the engine's `IndexWriter` holds; a primary that was taken over
  can append nothing, and its successor replays every operation it acknowledged. `AspenEngineCrashSuite` checks this
  on two directories over one index: an engine indexing from many threads stops renewing its lease without closing,
  and once the lease expires an engine on the other directory recovers. With `Durability.REQUEST` every acknowledged
  op survives, though no sync follows the indexing and each batch lingers past the takeover (an ack that did not wait
  for durability would be fenced and missing); with `Durability.ASYNC` every synced op survives, and the unsynced ops
  lost, if any, are the last ones in log order. The old engine's next append fails `WriterFenced`, its translog's
  tragic exception, which fails the engine so it cannot flush; the new engine sees none of it.
- No work-arounds: no reflection and no local translog files, through the fork's translog provider.

## The store plugin (partly implemented)

An `IndexStorePlugin` whose directory factory returns an `AspenDirectory` per shard, enabled by the same index setting
as the engine; one `AspenClient` per node from node settings; a fixed mapping from shard (index UUID, shard number) to
Aspen index, created at the shard's first allocation and deleted with the OpenSearch index by the cluster manager.
Relocation and restarts reopen the index and replay the translog instead of copying files. See `Todo.txt` item 1 and
`docs/superpowers/specs/2026-12-13-store-plugin-design.md`.

- **Store type (implemented).** `AspenEnginePlugin` is also the `IndexStorePlugin`, with one directory factory,
  `AspenDirectoryFactory`, under `index.store.type: aspen`. An `IndexSettingProvider` adds `index.store.type: aspen` to
  a new index with `index.aspen.enabled: true` and no store type; `onIndexModule` refuses the two settings disagreeing,
  either way (`AspenStoreSettings`).
- **Node settings (implemented).** All node-scoped, not dynamic (`AspenNodeSettings`):
  - `aspen.client.config`: path of an Aspen client config file, as Aspen's command-line client takes; relative paths
    resolve against the node's config directory. Empty (the default): the node has no Aspen client.
  - `aspen.index.metadata_allocator`, `aspen.index.content_allocator`: the allocators new shard indexes are created
    on, as `pool:<uuid>` or `group:<uuid>`. Required when `aspen.client.config` is set: a missing or malformed value
    fails node startup, naming the setting (an unreachable Aspen system does not: see below).
  - `aspen.index.chunk_size`: new shard indexes' chunk size, default `8mb` (`IndexConfig`'s default).

  Operational requirement: every node that may host Aspen shards, or be elected cluster manager, needs these settings,
  with the same allocators.
- **One client per node (implemented).** `createComponents` validates the node settings (a malformed allocator or
  chunk size fails node startup: that is configuration) and, if `aspen.client.config` is set, starts connecting in the
  background, never blocking startup. The connection is one shared, memoized attempt (`AspenNodeConnection`) to open
  the client as Aspen's command-line client does (`ClientSession.open` then `ClientSession.createAspenClient`, which
  fetches the bootstrap config). An Aspen system that is unreachable while the cluster starts therefore keeps only
  Aspen shards down, not the nodes (cluster managers included) nor other indices: a failed attempt is logged at warn
  with its cause, and replaced by a new attempt on the next demand, no sooner than 5 s after the failure. A shard
  waits up to 30 s for an attempt in progress, then fails with an `IOException` saying the node cannot reach the Aspen
  system of `aspen.client.config` and the last cause; OpenSearch's allocation retries try it again. The connected
  client is held in an `AspenNode` with the shard index configuration, the directory options and the plugin's pool of
  daemon threads (a cached pool, as lucene-aspen's blocking calls must not starve the context their callbacks need),
  which runs the attempts and is the directories' `ExecutionContext`. `AspenEnginePlugin.aspenNode()` is the one
  accessor, for shards and later for index deletion. Crash-only: `Plugin.close` releases the client and its network
  if they connected, best-effort, and nothing depends on it. `newAspenNode` is the overridable factory method tests
  replace to use an in-memory Aspen system's client.
- **Shard to Aspen index (implemented).** Each shard's Aspen index is named `opensearch/<index UUID>/<shard number>`
  in lucene-aspen's registry namespace; an index UUID is never reused, so names never collide across an index's
  lifetime or across clusters sharing an Aspen system. `newDirectory` opens the index, creates it on `NoSuchIndex`,
  opens again if the create loses a race (`IndexNameInUse`), and returns `AspenDirectory.open(index, options)`. It
  never wipes: whether a shard is new or restarting is OpenSearch's recovery's call (`StoreRecovery` cleans an existing
  index on an `EMPTY_STORE` recovery). It runs on the cluster applier thread; each Aspen step is bounded by
  `ioTimeout`. Failures are `IOException`s; on a node without `aspen.client.config` it fails the shard with an
  `IllegalStateException` naming the setting. `newFSDirectory` is unsupported for this store type.
- **Directory options (implemented).** lucene-aspen's defaults, with `holder` the node id (`NodeEnvironment.nodeId()`),
  so leases name the node, and `lockWait = leaseExpiry + leaseRenewInterval` (35 s): after a crash, the node's old
  lease holds `write.lock` until it expires, and a restarted node recovering its shards within that time waits it out
  in `obtainLock` instead of failing allocations until OpenSearch's retries (`index.allocation.max_retries`) run out.
- **Remote data (implemented).** `AspenDirectoryFactory.isDataRemote` is true, through the fork's extension point
  (above), so the shard's state is persisted as `REMOTE` and a restarted node does not look for a local Lucene index.
- **Restarts (implemented, tested).** A node keeps only each shard's `_state` (the `REMOTE` shard state and the
  retention leases) on its disk; never a Lucene file or translog file. When it restarts, the gateway reports its copy
  (allocation id, in sync) without opening anything local, the primary allocator gives the shard back to it, and the
  `EXISTING_STORE` recovery opens the same Aspen index (`opensearch/<uuid>/<shard>`): the last Lucene commit from the
  `AspenDirectory`, then the operations above it replayed from the Aspen translog. After a clean stop `write.lock` is
  free at once (`AspenDirectory.close` releases its fence and deletes the lease). After a crash the dead process's
  lease still holds it until `leaseExpiry` after its last renewal; the recovery's `obtainLock` waits that out (within
  `lockWait`, see Directory options) on the recovery's thread, so the shard comes back with no failed allocation and
  no `_cluster/reroute?retry_failed`. No cluster-applier-thread path takes `write.lock` on an Aspen store: checked by
  an assertion on the thread name in every `obtainLock` of the restart tests (through the store's directory and the
  translog provider's), which never fired; every `write.lock` was taken on a `generic` thread (recoveries). Only
  `newDirectory`, which opens the Aspen index without a lock, runs on the applier thread.

  OpenSearch's explicit allocation commands act on the Aspen index as they act on a local copy. An `EMPTY_STORE`
  recovery (a new shard, or `allocate_empty_primary`) discards the Aspen data: `Store.createEmpty` writes an empty
  commit over the Aspen index and the translog provider starts a new, empty history, so the shard's documents are
  gone, as a local copy's would be. `allocate_stale_primary` recovers the Aspen index as it is (`EXISTING_STORE`, with
  a new history UUID), translog replay included; as every copy of a shard is the one Aspen index, the "stale" copy is
  in fact the latest, and nothing in Aspen is lost.
- **Relocation refused (implemented).** Until copy-free replicas exist (`Todo.txt` item 2), `AspenRelocationDecider`
  (`aspen_relocation`, registered through `ClusterPlugin.createAllocationDeciders`) refuses moving the shards of
  `index.aspen.enabled` indices, with the message `shards of index.aspen.enabled indices cannot be relocated yet`:
  `canRebalance(shard)` and `canMoveAway` are `NO` (the balancer's rebalancing, and moving a shard off a node that may
  not keep it, such as one excluded by an allocation filter, which therefore keeps its Aspen shards and reports the
  message in `_cluster/allocation/explain`), and `canAllocate(shard, node)` is `NO` for a started shard, the target of
  any relocation, including a reroute `move` command (which fails with the message). Initial allocation of an
  unassigned shard, and a restarted node reopening its own copy, are allowed; `canRemain` is `YES`. Other indices are
  unaffected.
- **Deleting Aspen indexes (implemented).** Driven only by the elected cluster manager, from cluster state, so it
  survives crashes and cluster-manager failover; a node dropping a shard (relocation, a node leaving) deletes nothing.
  Every node registers an `AspenIndexCleaner` (`ClusterStateListener`, in `createComponents`, whether or not the node
  has a client), which acts only while its node is the elected cluster manager:
  - Index tombstones carry no shard count, so the plugin keeps a `Metadata.Custom`, `AspenDeletions` (type
    `aspen_deletions`): the deleted Aspen indices awaiting deletion of their Aspen indexes, as index UUID to shard
    count. It is registered through `getNamedWriteables` (the custom and its `NamedDiff`) and `getNamedXContent`, its
    context is `GATEWAY` only (persisted with the global metadata across full cluster restarts; not in snapshots, and
    not returned by the cluster state API, which drops customs without the `API` context), and its minimal supported
    version is 3.0.0 (every node of a cluster on the fork is at least 3.0). The fields of its x-content are
    `{"pending": {"<uuid>": <shards>, ...}}`.
  - When an applied cluster state deletes `index.aspen.enabled` indices (`ClusterChangedEvent.indicesDeleted`, with
    the shard count from the previous state's `IndexMetadata`; indices deleted while the previous state was not yet
    recovered have none and are skipped), the cleaner submits one `ClusterStateUpdateTask` adding them. If it fails
    while the node is still cluster manager it is resubmitted; otherwise that is the known gap (Open work).
  - For each pending entry not already being deleted on this node (an in-memory map, cleared when the node stops
    being cluster manager), on the `generic` pool (never the applier thread, as `aspenNode()` may wait up to 30 s for
    Aspen), it deletes `opensearch/<uuid>/<n>` for every shard number with `AspenIndex.delete`. `NoSuchIndex` counts
    as done; a done shard is not tried again. The delete is unforced, retried every second while `IndexInUse` (a
    shard still closing holds its lease, as does a crashed node's lease until it expires), until `leaseExpiry + 5 s`
    have passed since this node first saw the entry (`AspenIndexCleaner.ForceMargin`), then forced: OpenSearch has
    deleted the index, so fencing a straggler that has not noticed is correct (logged at info). Any other failure,
    an unreachable Aspen system included, is retried with backoff from 1 s doubling to 30 s, indefinitely, logged at
    warn. When every shard is done it submits a task removing the entry, and forgets the entry once that state is
    applied. Both tasks are idempotent: adding a pending UUID or removing an absent one leaves the state unchanged.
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
- **End-to-end tests (implemented: creating, indexing and searching).** `TestCluster` runs a few OpenSearch nodes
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
- **Planned:** placing Aspen shards only on nodes with a client (an allocation decider), and the cluster tests of
  relocation.

## Copy-free replicas and promotion (planned)

Replica shards open the primary's index read-only through `AspenNrtReaderManager`; the primary publishes each refresh
with `AspenNrtPublisher`. Promotion takes `write.lock` on the replica's own directory, replays the translog from the
last commit's position and switches engines. Needs a spec first. See `Todo.txt` items 2 and 3.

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
  - Netty is bundled unshaded: OpenSearch keeps Netty in its `modules/`, not `lib/`, so it does not clash.
  `scripts/check-plugin-loads.sh <opensearch-checkout>` installs the zip into a copy of the local distribution, starts
  a node on ports 19200 and 19300 (it fails at once if either is in use) and checks for jar hell, OpenSearch's
  `loaded plugin` line and the plugin's `LinkageCheck` line (which loads classes of each bundled library at start).
  Rerun it after any dependency bump.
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
- **Failover waits for the lease** until `Todo.txt` item 3 lands: a crashed primary's `write.lock` can be taken only
  once its lease expires (30 s by default).
- **Oversized operations are chunked, not atomic.** An operation larger than `AspenLog`'s record limit (16 MiB by
  default) is split across several records, which may commit in separate Aspen transactions; a writer that breaks
  between them leaves an incomplete set that reads ignore (see the manager's *Oversized operations*). Refusing it
  instead would leave a sequence-number gap, as `InternalEngine` indexes into Lucene before adding to the translog.

## Open work

See `Todo.txt`, in priority order: the store plugin, copy-free replicas and promotion, failover in seconds, caches and
prewarming, and upstream OpenSearch changes. Each item lists what it needs from lucene-aspen.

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
