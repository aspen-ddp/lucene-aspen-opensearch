# Pluggable translog provider in OpenSearch, and the Aspen translog over it: design

Date: 2026-12-13. Was Todo item 1 (since removed from `Todo.txt`; the item numbers below are the renumbered ones).
Status: implemented; `docs/Design.md` describes it as built.

This spec revises `2026-12-12-opensearch-translog-design.md` (the "12-12 spec"). That spec built the Aspen translog
against stock OpenSearch 3.10.1, working around the internals OpenSearch keeps from plugins. The project now targets a
fork of OpenSearch, so those internals are changed in OpenSearch instead, by a general extension point designed to be
proposed upstream. Where the two specs differ, this one is current. The 12-12 spec's description of
`AspenTranslogManager`'s semantics (its "`AspenTranslogManager`" section) still applies except where this spec changes
it (listed under "The Aspen translog").

## Intent

An OpenSearch shard whose index lives in Aspen must not lose an acknowledged write when its primary dies, and must
need no local file to recover: any node can take the shard over by opening its Aspen index. The translog is the part
of that which this item builds, over lucene-aspen's `AspenLog`.

The user chose to build this as cleanly as possible: rather than reflection and a fake local translog file, OpenSearch
itself gets a well-designed seam for "where this shard's translog lives", in line with how its engine is already made
pluggable, so the plugin uses OpenSearch's stock engine and the OpenSearch change could be proposed upstream as is.

## Why the 12-12 work-arounds are not enough

Recon of OpenSearch main found that OpenSearch reads the last synced global checkpoint from a local translog file in
four places, not one, three of them before any engine exists:

| Call site | When |
|---|---|
| `Store.trimUnsafeCommits` (from `InternalEngine`'s constructor) | engine start, before `createTranslogManager` |
| `IndexShard.loadGlobalCheckpointToReplicationTracker` | every store recovery, before the engine is created |
| `IndexShard.recoverLocallyUpToGlobalCheckpoint` | before a peer recovery |
| `PeerRecoveryTargetService` (translog verification) | during a peer recovery |

and creates new local translogs (a new history) in seven: `StoreRecovery` (empty store, bootstrap, bootstrap for
snapshot: four calls), `RecoveryTarget.cleanFiles` (two), and `IndexShard` (a remote-store replica hydrating). The
12-12 spec's scratch translog, written by the engine factory, would be written too late on a node that never held the
shard. The persisted-sequence-number problem is real as well: `InternalEngine.getLocalCheckpointTracker()` is
package-private.

## Goals

1. **In OpenSearch** (the fork, branch `lucene-on-aspen`): a translog provider extension point, through which a plugin
   supplies a shard's `TranslogManager`, its last synced global checkpoint and the start of a new history. OpenSearch's
   current behaviour becomes the default provider, unchanged.
2. **In lucene-aspen**: a read-only view of a log that needs no `write.lock`, and Lucene 10.6.1.
3. **In this project**: the project setup and plugin zip, confirmed to load in a node built from the fork, and
   `AspenTranslogProvider` / `AspenTranslogManager` over `AspenLog`, enabled by an index setting.

## Non-goals

- The store plugin that gives each shard an `AspenDirectory` in a running cluster (Todo item 1). Tests here are at the
  engine level.
- Replicas and promotion (Todo item 2), including how segment replication's replica engine and its translog relate
  to the provider. Its OpenSearch change ("a store shared with the primary") gets its own spec.
- Faster failover (Todo item 3).
- Moving OpenSearch's remote translog onto the provider. Its shard-level steps (downloading the remote translog before
  recovery, sealing the remote fence) stay where they are. The provider is shaped so they could move there later.
- `TruncateTranslogAction` (the offline `opensearch-shard remove-corrupted-data` tool), which repairs local translog
  files. It is not routed through the provider; it does not apply to a shard whose translog is elsewhere.

## Anti-goals (a failure even if it works)

- Acknowledging a write that a successor writer will not replay.
- A shard that needs any local file to recover.
- Any OpenSearch-specific code or dependency in lucene-aspen.
- An OpenSearch change that only this plugin could use, or that changes behaviour for indices not using a plugin
  provider. The change must read as a general extension point to an OpenSearch reviewer.

## Constraints

- **OpenSearch fork.** `../OpenSearch` is `aspen-ddp/OpenSearch`, at upstream main (3.11.0-SNAPSHOT, Lucene 10.6.1,
  Netty 4.2.22, protobuf-java 3.25.8). All OpenSearch changes are made on branch `lucene-on-aspen`, created from main,
  kept rebasable on upstream main. The plugin builds against 3.11.0-SNAPSHOT jars published from that branch to the
  local Maven repository (`./gradlew publishToMavenLocal`), and its zip installs only into a distribution built from
  the same branch.
- **OpenSearch's standards.** The OpenSearch change follows OpenSearch's contribution rules, so it can be proposed
  upstream unchanged: `spotless` formatting, javadoc on public types, `@ExperimentalApi` on the new API (as the recent
  `EnginePlugin` hooks are), unit tests in OpenSearch's own suites. (OpenSearch stopped using `CHANGELOG.md` in 3.6;
  the change's description goes in its pull request.)
- **lucene-aspen** stays agnostic of its users; its changes follow its `CLAUDE.md` (tests, `docs/Design.md`) and are
  published with `sbt publishLocal`. Lucene's version follows OpenSearch's: 10.6.1 in both projects.
- **Classloaders.** Plugin classes live in their own classloader: nothing package-private in OpenSearch is used from
  the plugin. With the provider, nothing needs to be.

## Approaches considered

Chosen by the user in the conversation that led here:

- **Fork over stock OpenSearch.** On stock OpenSearch the translog works with reflection and a scratch local
  translog (written by the store plugin's directory factory, since nothing later is early enough). Copy-free replicas
  (item 2) cannot be built cleanly on stock OpenSearch at all. The user chose the fork, to build as cleanly as
  possible.
- **A. One translog provider extension point (chosen).** A single new `EnginePlugin` hook returning a provider that
  creates the `TranslogManager`, reads the last synced global checkpoint, and starts a new history; every local-file
  call site goes through it; the default provider is today's code. The plugin then needs no engine subclass. Largest
  OpenSearch diff of the three, but one coherent concept, following the pattern of `getCommitterFactory`,
  `getPrimaryOperationPolicy` and `getCustomTranslogDeletionPolicyFactory`.
- **B. Two narrow hooks.** Pass a persisted-sequence-number consumer to `createTranslogManager`, plus a separate
  shard-level hook for the global checkpoint and new histories. Smaller diff, but one concept split across two
  unrelated hooks, and the plugin still subclasses `InternalEngine` to swap its translog. Rejected.
- **C. A plugin-provided `Translog` subclass**, as `RemoteFsTranslog` is. `Translog` is built on local writer, reader
  and checkpoint files; a plugin would keep local files or override almost everything. Rejected.

## Design: the OpenSearch change (branch `lucene-on-aspen`)

### The extension point

In `org.opensearch.index.translog` (names are the builder's to refine; the shape is decided):

```java
@ExperimentalApi
public interface TranslogProvider {
    /** Creates the translog manager of an engine. */
    TranslogManager newTranslogManager(TranslogManagerContext context) throws IOException;

    /** The global checkpoint as of the shard's last durable translog sync, for the history translogUUID. */
    long readLastSyncedGlobalCheckpoint(ShardTranslogContext shard, String translogUUID) throws IOException;

    /**
     * Starts a new translog history and returns its UUID: translogUUID when given, else a new one. The history starts
     * empty, at initialGlobalCheckpoint and primaryTerm.
     */
    String createNewHistory(ShardTranslogContext shard, long initialGlobalCheckpoint, long primaryTerm,
                            @Nullable String translogUUID) throws IOException;
}
```

- `ShardTranslogContext`: what a shard-level call has without an engine: `ShardId`, `IndexSettings`, `TranslogConfig`
  (with the translog path), `Store`.
- `TranslogManagerContext`: what `InternalEngine.createTranslogManager` passes to `InternalTranslogManager` today, with
  the tracker replaced by a consumer: `EngineConfig`, the translog UUID, the `TranslogDeletionPolicy`, the composite
  `TranslogEventListener`, the engine's read lock, its `LifecycleAware` (`ensureOpen`), and a
  `LongConsumer persistedSequenceNumberConsumer`. The consumer marks a sequence number persisted on the engine's
  `LocalCheckpointTracker`. This follows `TranslogFactory.newTranslog`, which already takes such a consumer. The
  engine supplies it lazily, because the tracker is created after `createTranslogManager`, exactly as
  `InternalTranslogManager`'s own lambda does today (sequence numbers persisted before the tracker exists are not
  dropped silently: same assertion as today).
- `EnginePlugin.getTranslogProvider(IndexSettings)`: `Optional<TranslogProvider>`, default empty, `@ExperimentalApi`.
  `EngineConfigFactory` resolves it per index like the other hooks: at most one plugin may supply one (two fail with
  `IllegalStateException` naming both, as for codec services). It is carried on `EngineConfig`
  (`getTranslogProvider()`) and exposed to `IndexShard` through the `EngineConfigFactory` it already holds.
- **Default provider** (`LocalTranslogProvider`, or the builder's name): `newTranslogManager` builds the
  `InternalTranslogManager` exactly as `InternalEngine.createTranslogManager` does today (with
  `engineConfig.getTranslogFactory()`, so local and remote translogs are unchanged);
  `readLastSyncedGlobalCheckpoint` is `Translog.readGlobalCheckpoint(translogPath, uuid)`; `createNewHistory` is
  `Translog.createEmptyTranslog` (the variant with a given UUID when one is passed). Behaviour for every index without a
  plugin provider is byte-for-byte what it is today.
- **Compatibility checks.** In this change a plugin provider is supported only for indices on `InternalEngine` with
  document replication and a local (non-remote) store and translog. `EngineConfigFactory` (or index creation, as fits
  OpenSearch's validation style) rejects a plugin provider combined with remote translog, segment replication,
  pluggable data formats or an ingestion source, with a clear message. Item 2 lifts the segment-replication
  restriction when it designs replicas.

### Call sites routed through the provider

- `InternalEngine.createTranslogManager(...)` delegates to `engineConfig.getTranslogProvider().newTranslogManager(...)`,
  passing the consumer. The method stays protected and overridable (`IngestionEngine` overrides it).
- `Store.trimUnsafeCommits(Path translogPath)` becomes `trimUnsafeCommits(long lastSyncedGlobalCheckpoint)` (the
  store no longer reads translog files); `InternalEngine` reads the value from the provider, using the last commit's
  translog UUID, and passes it. `SafeBootstrapCommitter.discoverAndTrimUnsafeCommits` likewise no longer takes the
  translog path: it becomes `discoverAndTrimUnsafeCommits(Store, CheckedFunction<String, Long, IOException>)`, the
  function mapping a translog UUID to its last synced global checkpoint, read on demand through
  `engineConfig.getTranslogProvider()` (an implementation with no commit to select never reads it); its
  implementations in the repository (`sandbox/plugins/analytics-backend-lucene`'s `LuceneCommitter`) and tests are
  updated.
- `IndexShard.loadGlobalCheckpointToReplicationTracker`, `IndexShard.recoverLocallyUpToGlobalCheckpoint` and the
  verification in `PeerRecoveryTargetService` call `readLastSyncedGlobalCheckpoint`.
- Every `Translog.createEmptyTranslog` call in `StoreRecovery`, `RecoveryTarget.cleanFiles` and `IndexShard` calls
  `createNewHistory`, keeping each site's arguments (new or given UUID, its initial global checkpoint, the pending
  primary term). The remote-store-specific steps around them stay as they are.
- `DataFormatAwareEngine`, `NRTReplicationEngine` and `DataFormatAwareNRTReplicationEngine` keep creating their
  translog managers as today (the compatibility checks keep plugin providers away from them).

### Tests in OpenSearch

- The existing suites (`InternalEngineTests`, `IndexShardTests`, `StoreTests`, recovery tests,
  `SafeBootstrapCommitterTests`, `EngineConfigFactoryTests`) pass unchanged in meaning, with call sites adapted to the
  new signatures.
- `EngineConfigFactoryTests`: one plugin provider is resolved; two fail; none gives the default.
- An `InternalEngineTests` case with a test provider (wrapping the default) shows the engine uses the plugin's manager,
  that the consumer reaches the tracker (persisted checkpoint advances on sync), and that `trimUnsafeCommits` takes the
  provider's checkpoint.
- Tests for the compatibility checks.

## Design: lucene-aspen changes

Made there as general library features, following its `CLAUDE.md`, with its tests and `docs/Design.md`, then
`sbt publishLocal`:

- **Lucene 10.6.1** (follows OpenSearch).
- **A read-only log view.** OpenSearch reads the global checkpoint before the engine's `IndexWriter` takes
  `write.lock`, but `AspenLog` binds, and so reads, only under that lock. A read-only view (for example
  `AspenLog.reader(directory, name)`, the name and shape lucene-aspen's to choose) opens on any `AspenDirectory`,
  writer or reader mode, without the fence and without creating anything: it gives the stored history id (or none if
  the log does not exist), `start`, `end`, and settled reads (`read(from)`, `readAt`) as of the call. It must also allow
  reading from the first record of a given segment, so a caller can read the tail of a log without scanning it all
  (used for the global checkpoint, below). Segment numbers from `start.segment` to `end.segment` are contiguous (they
  are never reused and a new one follows the last), and a record may span segments, so "from a segment" means from the
  first record that starts in it; lucene-aspen decides the call's exact shape. A trim racing a read makes reads below
  the new start fail, as for the writer's own reads.
- Lucene version bumped in its build, docs and `CLAUDE.md`.

## Design: this project

### Project setup and packaging (first)

- sbt, Scala 3 (quiet syntax), mirroring lucene-aspen's build: forked tests with its JVM options, ScalaTest, Aspen's
  in-memory test fixtures through lucene-aspen's test jar (as lucene-aspen's tests use Aspen's).
- Depends on lucene-aspen (`sbt publishLocal`) and on OpenSearch 3.11.0-SNAPSHOT from the local Maven repository:
  `server` provided, `framework` (the test framework) for tests.
- A plugin zip: descriptor (`plugin-descriptor.properties` with the fork's OpenSearch and Java versions), the plugin's
  jar, lucene-aspen, Aspen and their dependencies; never OpenSearch's or Lucene's jars, nor anything already on
  OpenSearch's classpath.
- **First, before any translog code:** a minimal plugin zip carrying lucene-aspen, installed into a distribution built
  from the `lucene-on-aspen` branch (`./gradlew localDistro`), started, and shown to load. Clashing packages (expected:
  protobuf-java, Netty 4.2.19 vs 4.2.22; possibly snakeyaml, BouncyCastle, others found by OpenSearch's jar-hell check)
  are shaded in the zip until it loads. The check is repeated as part of the build or a documented step, since any
  dependency bump can bring a clash back. (This step can run before the OpenSearch change; it needs only a build of the
  branch.)
- Code under `io.github.aspen_ddp.lucene.opensearch`.

### `AspenEnginePlugin` and its setting

- An `EnginePlugin` whose `getTranslogProvider(indexSettings)` returns `AspenTranslogProvider` when a boolean index
  setting (name the builder's, e.g. `index.aspen.enabled`) is true; it registers the setting. No engine factory: the
  engine is OpenSearch's `InternalEngine`. Item 1 hangs the store on the same setting, so store and translog are always
  used together.
- The setting is index-scoped and final (`Property.Final`): an index never switches translog storage.
- **Until items 1 and 2 define them, the plugin refuses** (its own index-settings validation, with messages naming the
  item that will lift each): `number_of_replicas` above 0 (a document-replication replica would need its own Aspen
  index and log, or item 2's shared-index replicas; neither exists yet), and resize (shrink, split, clone), which
  recovers by copying another shard's files. Snapshot restore and peer recovery into an Aspen store are item 1's.
- **Durability:** both `index.translog.durability` modes are supported with OpenSearch's own semantics. `request`
  acknowledges after `ensureTranslogSynced`, so after the batch is durable in Aspen; `async` acknowledges before, and
  the periodic `syncTranslog` (every `index.translog.sync_interval`) makes batches durable, so a crash loses what
  OpenSearch documents it may lose. Tests cover both.

### `AspenTranslogProvider`

- Finds the shard's `AspenDirectory` by unwrapping `Store.directory()` (`FilterDirectory.unwrap`). A store that is not
  over an `AspenDirectory` fails with a clear error naming the setting.
- `newTranslogManager`: an `AspenTranslogManager` over one `AspenLog` named `translog`, history id = the translog UUID.
- `readLastSyncedGlobalCheckpoint(shard, uuid)`: opens the read-only log view. If the log holds history `uuid`, it reads
  the newest global-checkpoint record by reading the tail: from the first record that starts in the last segment, then
  in the segment before, and so on, stopping at the first segment that holds one (the manager writes one per sync and
  re-appends the newest before trimming past it, so this is normally the last segment). If the log does not exist,
  holds another history, or holds no global-checkpoint record, it fails as the default provider does when the
  translog's checkpoint file is missing or carries another UUID (`TranslogCorruptedException`): `createNewHistory`
  always leaves a record (below), so a missing one means the commit and the log disagree.
- `createNewHistory(shard, gcp, term, uuid)` writes the new history, as the default provider writes a new checkpoint
  file. At every call site no engine is open, so `write.lock` is free (`Store.bootstrapNewHistory`, run just before at
  several sites, itself opens and closes an `IndexWriter`). The provider takes `write.lock` on the shard's
  `AspenDirectory`, opens the `translog` log under the history id `uuid` (or a new UUID, `UUIDs.randomBase64UUID()`, as
  OpenSearch does), appends one global-checkpoint record holding `gcp` and `term`, trims everything before it (so a
  history whose id was given and is already stored, as on some snapshot restores, also starts empty), and releases the
  lock, which releases the fence so the engine's `IndexWriter` takes it at once. If a crashed writer's lease still
  holds the lock, this fails `LockObtainFailedException` at once, as an engine start would (OpenSearch fails the
  recovery and retries the shard's allocation). Decided over an earlier draft in which this wrote nothing
  and readers fell back to the commit's local checkpoint: that fallback could over-report the global checkpoint when a
  given UUID matched a stale history in the log.

### `AspenTranslogManager`

As in the 12-12 spec's "`AspenTranslogManager`" section, with these changes:

- **Persisted checkpoint:** each op's sequence number is passed to the context's `persistedSequenceNumberConsumer`
  when its batch becomes durable. No reflection.
- **Global checkpoint record:** as in the 12-12 spec (one per sync, in the same batch as the ops it covers; the newest
  re-appended before trimming past it). The provider reads it through the read-only view, above; the manager also keeps
  the last synced value in memory for `getLastSyncedGlobalCheckpoint`.
- **Rolling:** `rollTranslogGeneration` syncs (without telling the event listener) and trims, as
  `Translog.rollGeneration` syncs, so the flush that calls it commits with a fresh last synced global checkpoint (a
  later ruling; this bullet first said it does nothing). `shouldRollTranslogGeneration` is false. Trimming is by
  position, and a `Location`'s generation is the log segment, so no `AspenLog.roll()` is asked for.
- **Retention:** the log is trimmed before the first retained op with `seqNo > min(the deletion policy's
  getLocalCheckpointOfSafeCommit(), setMinSeqNoToKeep's value)`, never past a position an open snapshot is reading.
  The deletion policy's retention by size and age is not applied: `TranslogDeletionPolicy` exposes it only through
  `minTranslogGenRequired`, over local reader files, and with soft deletes (always on) OpenSearch ignores those
  deprecated settings anyway. A plugin's custom deletion policy is therefore not supported with a plugin provider:
  the fork's `EngineConfigFactory` refuses the combination (`translog provider of plugin [<class>] cannot be used with
  a custom translog deletion policy`).
- **No scratch translog** and no engine subclass.

### Binding and fencing

Unchanged from the 12-12 spec: the engine's `IndexWriter` takes `write.lock` in `InternalEngine`'s constructor, after
`createTranslogManager` and before any append or recovery, so the log's lazy bind sees the lock held, and a bind after
a takeover always follows the fence's move. The read-only view used before the lock is taken never writes, so it cannot
interfere with a writer.

## Testing

- **OpenSearch:** above.
- **lucene-aspen:** the read-only view against the writer's log on an in-memory Aspen system: history, start, end,
  reads, segment-tail reads, a missing log, a reset history, a racing trim; per its `CLAUDE.md`.
- **This project**, on an in-memory Aspen system:
  - `AspenTranslogManager` against `InternalTranslogManager`'s behaviour (OpenSearch's `TranslogTests` and
    `InternalEngineTests` as the reference for what to cover), as the 12-12 spec lists.
  - An engine-level suite (`EngineTestCase`-style): `InternalEngine` with an `EngineConfig` carrying
    `AspenTranslogProvider`, over an `AspenDirectory`. Index with `Durability.REQUEST`, crash the engine without a flush
    (stop the lease's renewal, as lucene-aspen's suites simulate a crash), open a new engine on another
    `AspenDirectory` instance once the lease expires, check every acknowledged operation is recovered, the persisted and
    global checkpoints are right, and the old engine can neither append nor commit.
  - `createNewHistory` then `readLastSyncedGlobalCheckpoint`: a new UUID, a given UUID already stored (the history
    starts empty, at the given checkpoint), a lock held by a crashed writer (fails until its lease expires); reads with no log,
    another history, and after trims.
  - Both durability modes; the plugin's refusals (replicas, resize) and the final setting.
  - The plugin zip loads into a node built from the branch (the packaging check above, kept repeatable).

## Docs

- This project: `docs/Design.md` (fork, provider, translog as built; work-arounds removed), `CLAUDE.md` (targets the
  fork's `lucene-on-aspen` branch and 3.11.0-SNAPSHOT, Lucene 10.6.1, publishing OpenSearch locally), `Todo.txt`
  (item 1 rewritten to this spec, since done and removed; item 6, now 5, becomes proposing the fork's changes
  upstream rather than designing them).
- lucene-aspen: its `docs/Design.md` for the read-only view and the Lucene version.
- The 12-12 spec gets a line at its top pointing here.

## Order of work

The environment builds OpenSearch (JDK 25 present; Gradle runs from the wrapper). The builder creates branch
`lucene-on-aspen` from the fork's main.

1. Packaging check against a build of the branch (can start at once).
2. lucene-aspen: Lucene 10.6.1, the read-only log view; publish.
3. OpenSearch branch `lucene-on-aspen`: the provider and its call sites, with tests; publish to Maven local.
4. This project: setup, `AspenEnginePlugin`, `AspenTranslogProvider`, `AspenTranslogManager`, tests; docs.

## Left to the builder

Names (of the interface, contexts, default provider, setting); the in-memory read window's size; plugin packaging
details and the shading tool; where OpenSearch's compatibility checks live, within OpenSearch's validation style.
