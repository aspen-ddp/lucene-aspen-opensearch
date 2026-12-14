# Copy-free replicas, promotion and relocation: design

Date: 2026-12-14. `Todo.txt` item 1. Status: designed, not built. Calls the spec made, which the user can revisit, are marked
*(Spec's call)*.

## Intent

An `index.aspen.enabled` index today must have `index.number_of_replicas: 0`, and its shards cannot move. Every copy
of a shard would be the same Aspen index, so OpenSearch's replication model (each copy its own data, kept in step by
re-indexing or copying files) does not apply; nothing else does yet either. This item gives Aspen indices replicas
that read the primary's index in place, serve searches as fresh as the primary's last refresh, and double as hot
standbys that become primary by taking the index's `write.lock`; and it lets shards move, as a copy-free handoff of
the serving role.

Why replicas at all, when Aspen already keeps every acknowledged write durable and any node can open the index:

- **Read capacity.** Searches spread over the nodes holding copies; data is stored once.
- **Fast failover.** A replica already has the index open and its caches warm: promotion is a takeover and a translog
  replay, not an allocation, an open and a cold start.
- **Fitting OpenSearch's habits.** `number_of_replicas` defaults to 1 and templates set it; today such an index is
  refused.

Replicas add **no durability** here: Aspen's own redundancy does. That is a departure from OpenSearch's model which
operators will not expect, so documenting it plainly is part of this item (below, "Documentation").

## Goals

- Replicas of `index.aspen.enabled` indices, any count, including `auto_expand_replicas`.
- Replicas open the shard's one Aspen index read-only and show each refresh the primary publishes, at the index's
  refresh interval, copying no files, committing nothing, writing no translog, receiving no operations.
- Searches on replicas see what the primary's last published refresh saw, within about two refresh intervals.
- Durability as OpenSearch defines it: under `Durability.REQUEST` every acknowledged write survives promotion and
  relocation; under `ASYNC`, writes not yet synced when a primary crashes may be lost, the last ones in log order, as
  in OpenSearch today and as the Aspen translog already behaves (Design.md, the translog's crash test).
- Promotion of a replica when its primary fails: it takes `write.lock` on the directory it already has open (waiting
  out the failed primary's lease until `Todo.txt` item 2), replays the Aspen translog and serves writes, with every
  acknowledged write present.
- Relocation of primaries and replicas as a copy-free handoff; `AspenRelocationDecider` removed.
- Aspen shards carry no local disk footprint in allocation decisions.
- New OpenSearch extension points on the fork's `lucene-on-aspen` branch, general (a "shared store" replication
  mode any store whose copies share one index can use), behaving exactly as before for every other index, upstreamable
  as they are.
- The lucene-aspen change this needs, made there as a general feature.
- README and Design.md explain the different replication model to operators.

## Non-goals (this item)

- **Promotion without waiting for the lease** (`Todo.txt` item 2: `breakLock`). Until then a promotion after a crash
  waits up to `leaseExpiry` (30 s) for the old primary's lease.
- **Allocating a lost primary on a node with no copy** (item 2). With replicas, a replica is promoted; with none, the
  shard stays red until its node returns, as today.
- **Push notification of refreshes.** Replicas poll; a primary-to-replica nudge can be added later if lag matters.
- **Replication lag statistics and backpressure** (segment replication's `SegmentReplicationPressureService` and
  stats API). Shared-store replicas opt out; lag reporting is follow-up work.
- Mirror mode, prewarming tuning, cache tiers (item 3). Replicas use remote mode, warmed by `AspenNrtReaderManager`'s
  existing warming.
- Shrink, split and clone (still refused). Snapshots (unchanged, not newly tested).
- Pluggable data formats (`DataFormatAware*` engines) combined with a shared store: refused.

## Anti-goals

- Anything on a replica, a recovery target or a relocation target that deletes, rewrites or commits to the shared
  index or translog. Every such path in OpenSearch (file cleanup, new translog history, unsafe-commit trimming,
  replica commits, `createEmpty`) is skipped or refused for a shared store, never "made harmless" by luck.
- Two writers on one index. `write.lock` is exclusive across nodes and fences every writer transaction and log append,
  so a mistake shows as a failure or a wait, never silent corruption; the design still must never rely on that as its
  normal path (relocation releases before the target takes).
- A changed behaviour for any index not in the shared-store mode.
- An acknowledged write lost on promotion or relocation.
- Work-arounds for OpenSearch internals (reflection, subclassing package-private classes): the fork changes instead.

## Constraints

- `CLAUDE.md`: fork changes are general extension points with javadoc, `@ExperimentalApi`, spotless, tests in
  OpenSearch's own suites; lucene-aspen stays agnostic of OpenSearch; crash-only; no shard needs a local file.
- Gates that must know the mode run where no `Store` exists: the coordinating node routing a realtime get
  (`TransportGetAction`, from cluster `Metadata`), the primary's `ReplicationTracker`, the cluster manager's deciders.
  So the mode must be readable from index settings, not only from the node-local store.
- `write.lock` waits are bounded by the directory's `lockWait` (35 s here).
- Aspen's `NrtCheckpoint` record must fit one metadata object (tens of thousands of files).

## Approaches considered

1. **A shared-store replication mode in the fork, replica engine in the plugin (chosen).** OpenSearch learns a
   replication mode in which copies share one index: replicas open read-only, stay off the write path, recover with
   no file copy, promote and hand off through its existing engine-reset path. The plugin supplies the replica engine,
   over `AspenNrtReaderManager`, and a primary engine that publishes each refresh. Clean, independent of segment
   replication internals, upstreamable as a general mode; the largest fork change (some twenty `IndexShard` gates and
   the recovery path).
2. **Segment replication with the copy step removed.** Reuse `NRTReplicationEngine`, checkpoint publishing and its
   stats. Rejected: `NRTReplicationEngine` deletes files not in its last commit at startup (on a shared index, the
   primary's live segments), commits on every new primary generation and on close, and writes its own translog; each
   would need overriding, coupling the plugin to internals that change often, and "segment replication that does not
   replicate segments" is a hard upstream argument.
3. **Plugin only.** Ruled out: document-replication replicas index every operation, and peer recovery deletes files
   the source does not list. Avoiding either needs work-arounds `CLAUDE.md` forbids.

Within (1), replicas **poll** rather than being pushed to: the checkpoint is in Aspen, a poll costs a file-table
listing and one object read, and no transport action is needed. Lag is up to about two refresh intervals; a push can
be added later.

## Design

### The mode: `index.replication.type: SHARED_STORE` (fork)

*Spec's call (the user agreed a mode the store declares; recon showed gates on nodes and the cluster manager that
have no `Store`, such as realtime-get routing, the replication tracker and the deciders, so the mode is an index
setting the store must agree with).*

- `ReplicationType` gains `SHARED_STORE` (beside `DOCUMENT` and `SEGMENT`). An index setting, so every node and the
  cluster manager can read it from `IndexMetadata`/`IndexSettings`, as segment replication's gates do.
- `IndexStorePlugin.DirectoryFactory.isStoreShared(IndexSettings)` (default false, `@ExperimentalApi`) declares that
  every copy of a shard opened through this factory is the same index, beside the existing `isDataRemote`.
  `Store.isStoreShared()` asks the factory, as `isDataRemote` does. A shared store is also remote (a factory saying
  shared but not remote is refused).
- Validation (`IndexModule`/`IndicesService` when an index service is created, which also runs at index creation):
  `SHARED_STORE` requires the store's factory to declare it shared, and a factory declaring shared requires
  `SHARED_STORE`. Refused with remote store, remote translog, pluggable data formats, an ingestion source and
  `index.replication.type` being changed (it is final, as today).
- `IndexSettings.isSharedStore()`; Metadata gets `isSharedStoreEnabled(index)` beside `isSegmentReplicationEnabled`.
- The plugin's `IndexSettingProvider` adds `index.replication.type: SHARED_STORE` to an `index.aspen.enabled` index,
  as it adds `index.store.type: aspen`; `onIndexModule` refuses the two disagreeing, either way, as for the store type
  (and an explicit other value in the request is refused by the provider, as for the store type). The cluster-level
  default replication type (`cluster.indices.replication.strategy`) must not override it: the provider's value
  applies because the request names none; if the cluster default is applied after providers, the fork's change makes
  `SHARED_STORE` from a provider win, or the plugin refuses the mismatch (builder verifies the order).
- `AspenDirectoryFactory.isStoreShared` returns true.

### lucene-aspen: OpenSearch's checkpoint data with each published refresh

Replicas need, with each point they show, the primary's sequence-number progress and primary term. The `NrtCheckpoint`
record already carries the point's `SegmentInfos` bytes, user data included, and readers parse them back
(`SegmentInfos.readCommit`), so **no stored format change is needed** (this supersedes `Todo.txt`'s "publish(metadata)
with a version bump").

- `AspenNrtPublisher` gains an optional `userData: SegmentInfos => java.util.Map[String, String]` (constructor
  parameter, default: none). When given, `recordOf` writes a **clone** of the point's infos with
  `setUserData(merged, false)` (the writer's user data overlaid by the function's), so the version is unchanged; file
  lists and the `incRefDeleter` hold keep using the original infos. The function runs once per publish, under the
  publisher's lock; an exception from it fails that publish (released, as a failure before the record is written).
- `AspenNrtReaderManager`: the shown point's metadata is the reader's `SegmentInfos` user data
  (`StandardDirectoryReader.getSegmentInfos.getUserData`), for a checkpoint (what the publisher wrote) or a commit
  (what the committer wrote). Add a small public helper, `AspenNrtReaderManager.segmentInfos(reader)`, that unwraps
  to it, so callers need not know the reader's class.
- A lucene-aspen test that one `AspenDirectory` instance serving an `AspenNrtReaderManager` (and a plain
  `DirectoryReader`, as OpenSearch's interim `ReadOnlyEngine` opens) can then have an `IndexWriter` take `write.lock`,
  after another instance's crashed writer's lease expires, with the readers still open and readable: promotion relies
  on it (`Todo.txt` says it already holds; the existing suites take over on a second instance, so add the test if no
  existing one covers the same instance).
- Tests in lucene-aspen (publisher with user data, read back in remote and mirror mode; commit after checkpoint shows
  the commit's user data), its Design.md and its `Todo.txt` if listed. Published with `sbt publishLocal`.
- The record limit: user data adds a few hundred bytes.

### The primary: publishing each refresh (plugin)

- `AspenEnginePlugin.getEngineFactory` (an `EnginePlugin` hook OpenSearch already resolves) returns, for
  `index.aspen.enabled` indices, a factory creating `AspenReplicaEngine` when `config.isReadOnlyReplica()` and
  `AspenPrimaryEngine` otherwise.
- `AspenPrimaryEngine extends InternalEngine` (as OpenSearch's `IngestionEngine` does). After construction it creates
  an `AspenNrtPublisher` over `documentIndexWriter.getAccumulatingIndexWriter()` and the shard's `AspenDirectory`, and
  registers an internal refresh listener (`getReferenceManager(INTERNAL).addListener`):
  - `beforeRefresh` captures the processed local checkpoint (every op at or below it is in the refreshed point, as
    `InternalEngine`'s own `LastRefreshedCheckpointListener` reasons).
  - `afterRefresh(didRefresh = true)` calls `publisher.publish()` with user data: `max_seq_no` and
    `local_checkpoint` = the captured value, the primary term (a new key, `aspen.primary_term`), and the commit's own
    keys (history UUID, translog UUID) passed through. A replica fast-forwards its processed checkpoint to
    `local_checkpoint`.
  - The publisher's reader is a second NRT reader on the writer, opened with `writeAllDeletes = true` so deletes and
    soft-delete updates reach Aspen as files (OpenSearch's own reader keeps them in memory). Cost: one extra
    `getReader` per refresh (a near-empty flush) and one fenced Aspen transaction per publish.
- Failures: `WriterFenced` fails the engine (another writer owns the index), unless the engine has already released
  `write.lock` for a relocation handoff (it then holds no publisher: the swap to a read-only engine closes it first,
  and a late failure of a closing engine is ignored). Any other publish failure is logged at
  warn and the refresh succeeds; replicas keep showing the previous point and the next refresh publishes again.
- Search-idle: a shared-store primary never goes search-idle (`IndexShard.isSearchIdleSupported` false for shared
  store, as for segment replication with replicas), or replicas would stop seeing writes.
- `Durability.REQUEST` is unchanged: an acknowledged op is durable in the Aspen translog before it is visible anywhere.
  Replicas see it only after the next refresh's publish.
- Close: the publisher is closed with the engine (releasing its hold); crash-only, nothing depends on it.

### The replica engine (plugin)

`AspenReplicaEngine extends Engine`, modelled on OpenSearch's `ReadOnlyEngine`:

- Opens an `AspenNrtReaderManager` on the shard's `AspenDirectory` (the directory the store already opened; no lock).
  Each acquired reader is wrapped as OpenSearch expects (`OpenSearchDirectoryReader.wrap`, soft-deletes wrapper as
  `ReadOnlyEngine` does).
- `refresh`/`maybeRefresh` = the manager's `maybeRefreshBlocking`/`maybeRefresh`; `refreshNeeded` is true (a poll is
  how it learns of changes). After each refresh, the shown point's user data fast-forwards a `LocalCheckpointTracker`'s
  processed checkpoint (never backwards). Internal refresh listeners are wired as `NRTReplicationEngine` wires them.
- `translogManager()` is a `NoOpTranslogManager`. `flush`, `forceMerge`, `writeIndexingBuffer`, `trimUnreferenced*`,
  `fillSeqNoGaps` do nothing; `index`/`delete`/`noOp` throw (`UnsupportedOperationException`: no op reaches a shared
  replica). `getLastSyncedGlobalCheckpoint` returns the value the translog provider reads from Aspen's read-only view
  at open and at each refresh. `acquireLastIndexCommit`/`acquireSafeIndexCommit` return the newest commit (read-only).
- Close commits nothing and deletes nothing; it closes the manager.
- Writes with `refresh=true` or `refresh=wait_for` are visible on the primary when acknowledged, and on replicas at
  their next poll, as with OpenSearch's segment replication: replicas get no post-write refresh (they receive no
  operations), and `wait_for` waits on the primary's refresh listeners only. *(Spec's call; documented in the
  operator-facing differences.)*
- Realtime get on a replica is routed to the primary, as for segment replication (the get, mget and term-vectors
  actions' check widened to shared store).

### Polling (fork and plugin)

- A replica polls on the index's `refresh_interval` through `IndexShard.scheduledRefresh`, which calls the engine's
  `maybeRefresh` when `refreshNeeded()`; shared-store replicas never go search-idle. An explicit `_refresh` on the index
  also reaches replicas (`TransportShardRefreshAction` runs on replicas in this mode, `FULL_REPLICATION` as a refresh,
  not an operation; builder verifies the action's replication mode for shared store).
- Lag: a primary refresh at t publishes at t + publish time; a replica sees it at its next poll, so worst case about
  one refresh interval plus the publish and the reader open, two intervals in all.
- Default `refresh_interval` 1 s: each replica does one file-table listing and one object read per second per shard.
  Noted in Design.md's trade-offs.

### The write path (fork)

- `TransportReplicationAction`: for a shared store, use `ReplicationModeAwareProxy` (today only for remote nodes),
  with the replica-side "is remote enabled" input true for a shared store, so no node attribute forces
  `FULL_REPLICATION`.
- Replication mode for shared store, mirroring OpenSearch's fenced remote store: bulk writes `NO_REPLICATION` under
  `Durability.REQUEST` (each acknowledgement waited for a fenced Aspen append, so a stale primary cannot acknowledge),
  `PRIMARY_TERM_VALIDATION` under `ASYNC`. Global-checkpoint sync, retention-lease sync and the other replication
  actions that inherit the base mode: `NO_REPLICATION`. The primary relocation target is treated as any replica (no
  `FULL_REPLICATION` to it: it becomes primary by replaying the shared translog, not by receiving ops).
- The replica's `applyIndexOperationOnReplica` paths are unreachable; any op that arrives fails.

### Sequence numbers, global checkpoint, retention leases (fork)

- `ReplicationTracker`: shared-store replicas are `replicated = false`, as remote-store replicas are
  (`assignedToRemoteStoreNode` widened), so the global checkpoint is the primary's own, in-sync marking does not wait
  on replicas, and the assertion that every tracked copy is replicated is relaxed for shared store. Only the primary's
  peer-recovery retention lease is current, as with remote translog.
- `updateGlobalCheckpointOnReplica`'s assertion (local checkpoint ≥ global checkpoint) relaxed for shared store, as
  for remote nodes.
- Retention leases, as with OpenSearch's remote translog: lease syncs are not sent to shared-store replicas, and a
  promoted replica starts with only the leases its own `_state` holds; on activating primary mode it creates any
  missing peer-recovery leases (`ensurePeerRecoveryRetentionLeasesExist`, as remote-store promotion does), and
  assertions that expect synced leases are relaxed for shared store. No operation-based recovery exists in this mode,
  so leases protect no history a replica needs. *(Spec's call, from the builder check.)*
- On a primary-term bump seen by a replica, the engine is not reset and the translog is not rolled (the replica has
  none), as for segment replication.
- `loadGlobalCheckpointToReplicationTracker` on a replica reads through the translog provider, which for Aspen reads
  the log's read-only view (no lock): unchanged, works.
- `EngineConfigFactory.checkTranslogProviderSupported` allows a plugin provider for `SHARED_STORE` (still refused with
  segment replication, remote translog, data formats, ingestion, custom deletion policy).
- `EngineConfig`: `isReadOnlyReplica` is computed and kept for shared store as for segment replication
  (`IndexShard.newEngineConfig`, `EngineConfig`'s check and getter).
- Generalize the `instanceof NRTReplicationEngine` checks that mean "this is a replica engine"
  (`EngineBackedIndexer.isReplicaIndexer`, `IndexShard.getReplicationEngine` callers that only ask that) to an
  `Engine` method (`isReadOnlyReplica()`), keeping segment-replication-specific calls (`finalizeReplication`,
  `updateSegments`) segment-replication-only.

### Recovering a replica (fork)

New `SharedStorePeerRecoverySourceHandler`, chosen by `RecoverySourceHandlerFactory` for a shared store (replica
recovery and primary relocation alike):

- No phase 1 (no `receiveFileInfo`, `sendFiles`, `cleanFiles`), no phase 2 (no ops), no retention-lease creation for
  the target.
- `prepareTargetForTranslog(0)`: the target opens its engine (`openEngineAndSkipTranslogRecovery`), which for a shared
  store is the read-only replica engine; it creates no new history, runs no `cleanupAndVerify`, no
  `associateIndexWithNewTranslog`, no `trimUnsafeCommits`.
- `initiateTracking`, `finalizeRecovery` (marks in-sync at once: the copy is not replicated), then for a replica a
  forced refresh on the target in place of `forceSegmentFileSync` (the target-side handler, for shared store, calls the
  replica engine's `maybeRefreshBlocking`), and for a relocation the handoff below.

Target side (`PeerRecoveryTargetService`, `RecoveryTarget`, `IndexShard`), for a shared store:

- Skip `recoverLocallyUpToGlobalCheckpoint` (it opens a writeable engine) and remote-store syncs.
- `getStartRecoveryRequest` does not call `snapshotStoreMetadata` (it takes `write.lock` when no engine is open); it
  sends an empty metadata snapshot.
- `RecoveryTarget.cleanFiles`, `writeFileChunk`, `indexTranslogOperations` refuse for a shared store
  (`IllegalStateException`): the source never sends them, and a mismatch must fail loudly rather than delete.
- `finalizeRecovery` does not flush or roll/trim the translog.
- The replica allocator's store listing (`TransportNodesListShardStoreMetadata`) reads local files, finds none and
  matches nothing: replicas are placed by deciders alone. Correct for a shared store; no change. (Superseded: matching
  nothing also meant a restarted node's replica waited out the whole node-left delay, and the listing created an empty
  local `index` directory. The fork now never delays shared-store replicas, leaves them to the shards allocator and
  lists them empty without touching the disk; see `docs/Design.md`, "OpenSearch fork".)

### Promotion (fork and plugin)

When the cluster manager promotes a replica (`IndexShard.updateShardState`, new primary term), the existing path for
segment replication applies to shared store too (`resetEngineToGlobalCheckpoint`), with these differences:

- No `sync()` or `flush()` of the replica engine (both no-ops on `AspenReplicaEngine`; the fork skips them for shared
  store rather than relying on that), and the replica engine's close commits nothing.
- The interim `ReadOnlyEngine` (`obtainLock = false`) reads the newest commit from the directory: unchanged.
- The global checkpoint comes from the shared translog through the provider (`readLastSyncedGlobalCheckpoint`), not a
  local file; the assertion that the last known equals the last synced is relaxed for shared store if the replica's
  view is behind.
- `createIndexer` builds `AspenPrimaryEngine` (`isReadOnlyReplica` false now). Its `IndexWriter` takes `write.lock` on
  the replica's own `AspenDirectory`: after a crash this waits for the dead primary's lease (up to `lockWait`, 35 s;
  item 2 removes the wait), with the shard's operations blocked, as during any promotion. If it fails, the engine
  reset fails the shard, which the cluster manager reallocates and which then recovers from Aspen.
- `trimUnsafeCommits` against the shared translog's global checkpoint runs under `write.lock`, as on any restart.
- Translog replay from the last commit's local checkpoint to the end (`recoverUpto = Long.MAX_VALUE`, as for segment
  replication), then `fillSeqNoGaps`, then primary mode. Ops already in Lucene above the local checkpoint are skipped
  by the segment-replication rule (`processButSkipEngine` for stale ops), widened to shared store.
- After promotion the primary publishes at its first refresh; the other replicas show the old primary's last
  checkpoint until then, then the new one (lucene-aspen orders checkpoints by fence epoch).
- The old primary, if alive (a partition), is fenced: its next translog append, commit or publish fails `WriterFenced`
  and fails its engine; under `REQUEST` it acknowledged nothing it did not make durable before the takeover.

### Relocation (fork)

A relocation target recovers as a replica (above), with a read-only engine, then:

- In `IndexShard.relocated` on the source, after operations are blocked and the translog drained/synced, and before
  the target is asked to become writeable, the source **releases `write.lock`**: it flushes (a commit, so the target's
  replay is short), then swaps its engine for a read-only one (`ReadOnlyEngine`, `obtainLock = false`), closing its
  `IndexWriter`, which releases the fence at once (`AspenDirectory`'s release on close). A general fork hook: done for
  any store that `isStoreShared()`.
- The target's `resetToWriteableEngine` (reached through the forced-sync request, as for segment replication) takes
  `write.lock`, free now, without waiting, and replays the translog (nothing past the source's flush, normally).
- Primary context handoff and `completeRelocationHandoff` as today. The source, no longer primary, holds a read-only
  engine until the cluster state removes it.
- Abort after the source released the lock: the source tries to reopen a writeable engine (taking `write.lock`). If
  the target had already taken it, the source's attempt waits up to `lockWait` and then fails the source shard; the
  cluster manager reallocates and the shard recovers from Aspen. No data is lost either way; availability dips. The
  abort path in `relocated` gains this for shared store (today it assumes the engine is intact).
- Moving a replica: a new replica recovers on the target; the old one closes.
- `AspenRelocationDecider` is deleted, with its tests.

### Allocation (fork)

- Disk: an Aspen shard occupies no local disk. The size a shared-store (or any `isDataRemote`) shard reports for
  allocation is zero local bytes, so `DiskThresholdDecider` neither refuses a target nor moves shards for bytes the
  node does not hold. Mechanism left to the builder (likely the store stats a remote-data store reports, or the
  cluster info's shard sizes); verified by a test that a relocation's target is not charged the shard's Aspen size.
  The decider's node-level watermark checks stay: they measure the node's real disk, which other indices use.
- Replica placement: OpenSearch's same-shard decider (no two copies on one node) and awareness apply unchanged.

### Plugin settings and refusals

- Existing Aspen indices are not carried over: they were created with `index.replication.type: DOCUMENT`, which is
  final, and are refused at engine creation (below) with a message saying to reindex. They exist only in tests and
  development. *(Spec's call.)*

- `index.aspen.enabled`'s validator no longer refuses `number_of_replicas > 0` or `auto_expand_replicas`.
- Resize still refused.
- The engine factory refuses (at engine creation) an `index.aspen.enabled` index whose replication type is not
  `SHARED_STORE`.

### Failure modes

- Replica cannot reach Aspen: its refresh fails (logged); it keeps serving its current reader; a reader whose files
  are gone was already handled by lucene-aspen (skip, fall back to the last commit). Its directory's lease lapsing
  closes nothing on the primary.
- Primary publish fails: replicas stay on the previous point (logged warn on the primary).
- Replica's lease lost: its readers' registrations may be reclaimed once expired; the directory then fails reads; the
  shard fails and is reallocated (recovering as a replica again).
- Primary crashes: promotion as above, after the lease.

### Documentation

- **README:** a section right after the status, "How this differs from OpenSearch's replication model": the table
  agreed in the conversation (copies of the data, the meaning of `number_of_replicas`, when a write is acknowledged,
  how a replica catches up, when a write that asked for a refresh is visible on replicas, what losing nodes means, what moving a shard means, disk watermarks, backups), and one
  sentence on what an operator does differently: size replicas for search load and failover, not durability; protect
  data with Aspen's redundancy and snapshots.
- **Design.md:** a section beside "Route B: copy-free shards", "A different replication model", explaining each
  difference, why Aspen allows it, and where OpenSearch's behaviour still applies (shard allocation, awareness, the
  same-shard rule, snapshots, red/yellow/green). Facts already true today (data stored once in Aspen, durability in
  Aspen, a red shard is not lost data) written as current; replicas and relocation marked planned until built, then
  implemented. Operator-facing text says "copy-free shards", not "route B". The fork section gains the shared-store
  mode; the store plugin's relocation-refused part is replaced; the "Copy-free replicas and promotion (planned)"
  section becomes the implemented description.
- **Todo.txt:** item 1 removed when done; item 2's "Item 1's promotion breaks the lock" stays; the lucene-aspen need
  ("publish(metadata) ... version bump") replaced by what was done.

### Testing

- **lucene-aspen:** publisher user data, round trip in both modes; helper unwrapping.
- **Fork (OpenSearch's own suites):** mode validation (factory and setting agreeing, refusals); replication mode
  selection for shared store; `ReplicationTracker` with non-replicated shared copies (global checkpoint, in-sync);
  recovery handler choice and that a shared-store target never cleans, copies or creates history (a test directory
  that fails on any delete or `write.lock`); relocation's release-before-take ordering and abort; promotion skipping
  replica flush; every other index unchanged (existing suites pass).
- **Plugin, engine level:** `AspenReplicaEngine` on a second `AspenDirectory` over the primary engine's index sees each
  refresh, with checkpoints advancing; deletes and updates visible on the replica; replica close leaves the index
  unchanged (file table identical).
- **Plugin, in-process cluster (`TestCluster`, short leases):**
  - Index with 1 and 2 replicas: green; each refresh visible on every replica within two refresh intervals (search with
    `preference=_replica`); no local Lucene or translog files on any node.
  - Kill the primary's node (simulated crash as `AspenRestartSuite` does): a replica is promoted after the lease, every
    acknowledged write (`REQUEST`) is found, indexing continues; the remaining replica follows the new primary.
  - Relocate a primary (reroute `move`) and a replica, under indexing: no failed operation beyond the handoff block,
    every acknowledged write present, no `write.lock` wait on the target (asserted by timing or a lock hook).
  - Drain a node with an allocation filter: its Aspen shards move.
  - Realtime get on a replica routes to the primary.
  - A non-Aspen index on the same cluster behaves as before.
- `scripts/check-plugin-aspen.sh` extended: a two-node run with one replica, searched on both.

## Left to the builder

- Per fork commit: spotless, javadoc, `:server:japicmp`, and the suites of the classes it touches (`IndexShardTests`,
  `ReplicationTrackerTests`, the recovery and segment-replication suites, `EngineConfigFactoryTests`, the replication
  action tests) under JDK 21, sandbox modules under JDK 25 when touched; the whole `:server:test` before the branch is
  published for the plugin.

- Exact fork API names, and how `SHARED_STORE` interacts with the cluster default replication setting's application
  order.
- The disk-size mechanism for remote-data shards.
- Whether an explicit `_refresh` reaches replicas by the refresh action's replication or by the next poll (either
  meets the lag goal; the action is preferred).
- Wrapping details of replica readers (soft deletes, `OpenSearchDirectoryReader`), and which `Engine` stats a replica
  reports (segments, doc counts from its reader; indexing stats zero).
- Ordering of fork commits; each extension point its own commit with its tests, for item 4's pull requests.
