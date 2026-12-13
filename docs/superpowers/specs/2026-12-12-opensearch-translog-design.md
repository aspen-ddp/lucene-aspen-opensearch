# OpenSearch translog over AspenLog: design

Date: 2026-12-12. Was Todo item 1 (since removed; item numbers below are the renumbered ones). Status: built as
revised. **Revised by `2026-12-13-translog-provider-design.md`**: the project now targets a fork of OpenSearch, which
gains a translog provider extension point, replacing this spec's engine subclass, reflection and scratch translog.
Where they differ, that spec is current; this one's description of `AspenTranslogManager` still applies except where it
says otherwise.

This spec was split from lucene-aspen's `docs/superpowers/specs/2026-12-12-durable-translog-design.md`, which designed
the core log and this OpenSearch translog together. The core log is built in lucene-aspen as `AspenLog`; this part,
which depends on OpenSearch, lives here.

## Intent

OpenSearch acknowledges a write only once its operation is in the remote translog, so acknowledged writes survive the
loss of every node, and a promoted primary replays them. An OpenSearch shard whose index lives in Aspen (the copy-free
route: an `AspenDirectory` per shard, replicas reading the primary's index in place) needs a translog with the same
guarantee that keeps nothing on local disk. This work builds that translog on lucene-aspen's `AspenLog`, a durable,
fenced operation log stored in Aspen, so such a shard loses nothing it acknowledged when its primary dies.

## Goals

- `AspenTranslogManager`: an OpenSearch `TranslogManager` over `AspenLog` that keeps no local files.
- `AspenEngine`, an engine that uses it, and `AspenEnginePlugin`, an `EnginePlugin` registering that engine.
- The project itself, set up as lucene-aspen is (below).

## Non-goals

- The rest of the copy-free route: the `IndexStorePlugin` that gives each shard an `AspenDirectory`, how a node gets
  its `AspenClient` and maps a shard to an Aspen index (Todo item 1), the replica mode in which replicas read the
  primary's index in place, and shard allocation and promotion across nodes (Todo item 2). This work is tested at the
  engine level (below), not as a running cluster.
- Faster writer failover (Todo item 3). A takeover still waits for `leaseExpiry`.
- Trimming the log in the transaction that commits `segments_N`. Replay starts from a point the commit records, so an
  atomic trim adds nothing to correctness; trimming is a separate, later step.

## Anti-goals (a failure even if it works)

- Acknowledging a write that a successor writer will not replay.
- A shard that needs any local file to recover: route B exists so that any node can take over a shard by opening it.
- A dependency on OpenSearch, or any OpenSearch-specific code, in lucene-aspen.

## Constraints

- lucene-aspen's rules apply to whatever this project needs from it, and changes there are made in lucene-aspen, as a
  user of it would ask for them, then published locally (`sbt publishLocal`).
- OpenSearch 3.10.1 (`../OpenSearch`) runs Lucene 10.6.0 and a plugin cannot bundle its own Lucene, so lucene-aspen
  builds against Lucene 10.6.0 too, and both projects keep their Lucene version in step with OpenSearch's.
- OpenSearch's `Translog` cannot be subclassed from a plugin: it has a package-private abstract method (`drainSync`),
  and a plugin's classes are in their own classloader, so not in the same runtime package. The seam is the public
  `TranslogManager` interface, returned by `InternalEngine.createTranslogManager` (protected; `IngestionEngine`
  already overrides it).
- `InternalEngine.getLocalCheckpointTracker()`, and the constructor that takes a tracker supplier, are package-private.
  `InternalTranslogManager` reports each operation that became durable by calling
  `tracker.markSeqNoAsPersisted(seqNo)`; OpenSearch's persisted local checkpoint, and from it the global checkpoint,
  depend on this. The engine constructor also reads a local translog file. See "Reaching OpenSearch engine internals".

## Approaches considered

1. **A `TranslogManager` that keeps no local files (chosen).** Implements the interface directly over `AspenLog`:
   operations serialized with OpenSearch's public `Translog.writeOperationNoSize` / `readOperations`, appends, syncs
   that wait on the append futures, replay, snapshots by sequence number, trimming by term as marker records that reads
   skip. Recent operations kept in memory so realtime get rarely reads Aspen. A shard holds no local state, which is
   the point of route B; the cost is writing and testing translog behaviour OpenSearch already has.
2. **A wrapper over OpenSearch's local translog.** Each operation goes to the local translog and to Aspen; a takeover
   rebuilds a local translog from Aspen first. Reuses OpenSearch's tested reads, snapshots and stats, but needs local
   disk, writes twice, keeps two copies that can disagree and adds a rebuild step to every takeover. Rejected: it
   brings back the local state route B removes.
3. **Subclassing `Translog`**, as OpenSearch's `RemoteFsTranslog` does. Ruled out by the classloader constraint.

Earlier choices, made in the conversation that led here:

- **Route B over route A.** Route A (Aspen as the blob repository of OpenSearch's remote store) already gets a
  durable translog from OpenSearch's own `RemoteFsTranslog` and needs no log; it would use little of lucene-aspen.
  Route B (copy-free shards) needs this log, since OpenSearch's remote translog comes only with its remote segment
  store.
- **Opaque records.** `AspenLog` stores bytes and assigns positions; OpenSearch has its own operation format and
  versioning, which this manager writes into the records.

## Design

### Project setup

Mirrors lucene-aspen: sbt, Scala 3 (quiet syntax), `CLAUDE.md` adapted from lucene-aspen's (including keeping
`docs/Design.md` current and dated specs under `docs/superpowers/specs/`), its own `docs/Design.md`. Depends on
lucene-aspen (published locally with `sbt publishLocal`, as Aspen is to lucene-aspen) and on OpenSearch 3.10.1 (its
`server` jar, provided at runtime) and OpenSearch's test framework for tests. Builds an OpenSearch plugin zip
(descriptor, the plugin's jars, not OpenSearch's or Lucene's). Code under `io.github.aspen_ddp.lucene.opensearch`.
Its `CLAUDE.md` notes that lucene-aspen changes need `sbt publishLocal` there first, and that `../OpenSearch` is the
reference checkout.

### What it uses from `AspenLog`

- `enqueue(records)`: positions at once and a future for durability, for `add` without waiting; `append` where a
  caller waits.
- `read(from)`, `readAt(position)`, `start`, `end`, `trimBefore(position)`.
- `LogPosition(segment, offset)`, mapped onto `Translog.Location(generation = segment, translogLocation = offset,
  size)`. Positions of durable records are never reused; those assigned to a batch that failed may be given again by
  the log opened anew.
- The history id: the translog UUID (`Translog.TRANSLOG_UUID_KEY` of the last commit), which OpenSearch changes
  whenever it starts a new history (store recovery, peer recovery, restore). Opening with a different id than stored
  starts a new, empty history.
- A batch that fails, or whose outcome stays unknown, breaks the log: every later call fails with the same cause,
  and OpenSearch fails the shard (a tragic event) and reallocates it. `WriterFenced` breaks it too.
- A record (and the records of one call together) is at most `LogOptions.maxRecordBytes` (16 MiB by default, 24 MiB
  at most). A larger operation is not refused, since `InternalEngine` adds to the translog after indexing into Lucene
  and a refusal would leave a sequence-number gap that stalls the checkpoints: it is split across chunk records,
  enqueued contiguously and put back together on reading (revised 2026-12-13; see docs/Design.md, "Oversized
  operations").

### `AspenEngine` and `AspenEnginePlugin`

- `AspenEngine extends InternalEngine`, overriding `createTranslogManager` to return an `AspenTranslogManager` for the
  shard's `AspenDirectory`, found by unwrapping `engineConfig.getStore().directory()` (`FilterDirectory.unwrap`). A
  shard whose directory is not an `AspenDirectory` fails engine creation with a clear error.
- `AspenEnginePlugin implements EnginePlugin`, returning an `EngineFactory` for `AspenEngine` when an index setting
  enables it (the setting's name is the builder's).
- **Binding and replay order.** The engine's `IndexWriter` takes `write.lock` in the engine constructor, after
  `createTranslogManager`; recovery (`recoverFromTranslog`) and every append come later, so the log's lazy bind sees
  the lock held. (`Store.trimUnsafeCommits`, which runs earlier, opens and closes an `IndexWriter` of its own; it does
  not touch the log.) A bind after a takeover is therefore always after the fence moved, so the old writer can append
  nothing the replay misses.

### `AspenTranslogManager`

Implements `TranslogManager` over one `AspenLog` named `translog`, history id = the translog UUID OpenSearch passes to
`createTranslogManager`. Its semantics follow `InternalTranslogManager` and `Translog` (read them as the reference)
method by method:

- **add(op) / add(ops):** serializes each op (`Translog.writeOperationNoSize` into a buffer) and joins the log's next
  batch (`enqueue`), returning its `Location` at once without waiting for durability. It records the op's sequence
  number and primary term with its position, for persisted-checkpoint reporting and for in-memory reads.
- **ensureTranslogSynced(locations) / syncTranslog:** wait until the batches holding those locations (all pending, for
  `syncTranslog`) are durable, bounded by `ioTimeout`; a broken log throws (OpenSearch fails the shard).
- **Persisted checkpoint:** when a batch becomes durable, each of its ops' sequence numbers is marked persisted on the
  engine's `LocalCheckpointTracker` (reached by reflection; see "Reaching OpenSearch engine internals"). Ops replayed
  from the log during recovery are already persisted; `InternalEngine` marks those itself.
- **recoverFromTranslog(runner, localCheckpoint, recoverUpToSeqNo) / restoreLocalHistoryFromTranslog:** a snapshot of
  ops with `localCheckpoint < seqNo <= recoverUpToSeqNo`, read from the log's start, run through the runner; same
  pending-recovery flag and `ensureCanFlush` behaviour as `InternalTranslogManager`.
- **newChangesSnapshot(from, to, requiredFullRange):** reads the log from its start, keeps ops in range, and resolves
  duplicates of one sequence number as `Translog`'s `MultiSnapshot` does (the op of the highest primary term wins;
  later in the log wins on a tie), honouring trim markers (below). `requiredFullRange` fails as `Translog.newSnapshot`
  does when ops in the range are missing. The snapshot reads lazily.
- **trimOperationsFromTranslog(belowTerm, aboveSeqNo):** appends a trim marker record (its own record type, framed by
  the manager, not the core) and waits for it; reads drop ops with `term < belowTerm && seqNo > aboveSeqNo` that come
  before the marker.
- **Index by sequence number.** On bind the manager scans the retained log once (recovery reads it anyway) and
  keeps, in memory, the position, sequence number and primary term of every retained op, plus the trim markers and
  the last global-checkpoint record; `add` extends it. Snapshots and trimming use it to find positions without
  scanning. With soft deletes OpenSearch retains only uncommitted ops by default, so the retained log, and the takeover
  read, is about the operations since the last flush (`index.translog.flush_threshold_size`, 512 MiB by default);
  larger retention settings make takeover read more, which `docs/Design.md` states.
- **Global checkpoint.** `Store.trimUnsafeCommits` and `getLastSyncedGlobalCheckpoint` need the global checkpoint as
  of the last durable sync. The manager appends a small global-checkpoint record (its own record type) with every
  sync, in the same batch as the ops it covers, so the latest one in the log is the last synced value after a crash.
- **Trimming (trimUnreferencedTranslogFiles, trimUnreferencedReaders, rollTranslogGeneration):** compute the oldest
  position still needed, the first op with `seqNo > min(local checkpoint of the safe commit, min seq no to keep)`,
  then apply the passed `TranslogDeletionPolicy`'s retention by age and size, and `trimBefore` it. Before trimming
  past a trim marker that still matches a retained op, and past the newest global-checkpoint record, the manager
  re-appends them, and waits for that batch. A re-appended marker carries the position of the original, and applies
  to ops before that position, never to ops between the original and the copy (it keeps markers correct and never
  pins the log). `rollTranslogGeneration` starts a new segment; `AspenLog` has no call for that yet, so plan 2 either
  asks lucene-aspen for one or makes rolling do nothing (trimming is by position, not by generation).
- **readOperation(location):** from an in-memory map of ops appended since the last refresh-sized window (bounded by
  bytes; the builder sizes it), else `log.readAt`.
- **Stats and queries:** `getTranslogStats` (operations and bytes, total and uncommitted, i.e. after the last commit's
  local checkpoint; earliest age), `getTranslogLastWriteLocation`, `isTranslogSyncNeeded`, `shouldPeriodicallyFlush`
  (uncommitted bytes over the threshold), `shouldRollTranslogGeneration` (false), `getMaxSeqNo`,
  `getLastSyncedGlobalCheckpoint` (the global checkpoint as of the last durable batch: each batch records the global
  checkpoint supplier's value when sent, kept in memory), `getTranslogUUID`, `getTranslogGeneration`, `getDeletionPolicy`
  (the one passed in), `drainSync` (blocks new batches until released), `getTragicExceptionIfClosed` (the broken log's
  cause), `skipTranslogRecovery`, `setMinSeqNoToKeep`, `onDelete`.
- **Faithfulness:** generations, `Location`s and stats must be right for every use `InternalEngine` and `IndexShard`
  make of the `TranslogManager` interface; `Translog`-class APIs outside that interface (`acquireRetentionLock`,
  `getMinGenerationForSeqNo`, file readers) are not reproduced.
- **Fencing:** the log is fenced by the shard's `write.lock`, which the engine's `IndexWriter` holds. OpenSearch's own
  `RemoteStoreFenceOwnership` is not implemented (that interface belongs to its remote store); the Aspen fence covers
  the same failure.

## Reaching OpenSearch engine internals (decided: work around in the plugin)

Two places in OpenSearch assume its own translog:

- The `LocalCheckpointTracker`: `getLocalCheckpointTracker()` and the constructor taking a tracker supplier are
  package-private, and the tracker is created after `createTranslogManager`. The manager reaches it lazily by
  reflection (on first need, after the constructor finished) to mark sequence numbers persisted. A test in the
  plugin fails if an OpenSearch upgrade breaks that access.
- `Store.trimUnsafeCommits(translogPath)`, run by the engine constructor before any hook, reads the last synced global
  checkpoint from a local translog checkpoint file; `StoreRecovery` and `IndexShard` also create empty local
  translogs to start a new history. The engine factory writes a scratch local translog
  (`Translog.createEmptyTranslog`) holding the commit's translog UUID and the Aspen log's last global checkpoint,
  before each engine starts. It is regenerated every time, never read by the manager and never a source of truth, so
  a shard still needs no local file to recover. Empty translogs OpenSearch's recovery code writes are ignored; their
  new UUID reaches the manager through the commit and starts a new log history.

The plugin builds against stock OpenSearch 3.10.1. Changing OpenSearch upstream (a protected tracker accessor or a
persisted-sequence-number consumer for `createTranslogManager`, and a translog-manager hook for the global
checkpoint) is the right long-term solution, recorded in Todo item 5 together with the replica mode that route also
needs from OpenSearch.

## Testing

`AspenTranslogManager` against the behaviour of `InternalTranslogManager` (OpenSearch's `TranslogTests` and
`InternalEngineTests` are the reference for what to cover); an `EngineTestCase`-style suite running `AspenEngine` over
an `AspenDirectory` on an in-memory Aspen system: index with `Durability.REQUEST`, crash the engine without a flush
(stop the lease's renewal, as lucene-aspen's suites simulate a crash), open a new engine on another `AspenDirectory`
instance once the lease expires, and check every acknowledged operation is recovered and the old engine can neither
append nor commit.

## Docs

`docs/Design.md`: the engine, the manager and their mapping, as implemented.

## Left to the builder

Names; the in-memory read window's size; the index setting that enables `AspenEngine`; plugin packaging details.
