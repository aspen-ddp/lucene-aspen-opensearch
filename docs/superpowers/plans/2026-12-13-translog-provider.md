# Translog provider and Aspen translog: implementation plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or
> superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A shard of an Aspen-enabled index keeps its translog in an `AspenLog`, with no local files and no
work-arounds, through a translog provider extension point added to the OpenSearch fork.

**Architecture:** Three repositories, built in order. lucene-aspen (`../lucene-aspen`) gains Lucene 10.6.1, a public
fault-injection hook and a read-only log view. OpenSearch (`../OpenSearch`, branch `lucene-on-aspen`) gains
`EnginePlugin.getTranslogProvider`, with every local translog-file call site routed through it and today's behaviour as
the default provider. This project gains its sbt build, the plugin zip, and `AspenEnginePlugin` /
`AspenTranslogProvider` / `AspenTranslogManager` on OpenSearch's stock `InternalEngine`.

**Tech Stack:** Scala 3.7.3 and sbt (lucene-aspen, this project); Java 21+ and Gradle (OpenSearch); Lucene 10.6.1;
ScalaTest with Aspen's in-memory fixtures; OpenSearch's JUnit suites for the OpenSearch change.

**Spec:** `docs/superpowers/specs/2026-12-13-translog-provider-design.md` (revises
`docs/superpowers/specs/2026-12-12-opensearch-translog-design.md`, whose "`AspenTranslogManager`" section still
applies except where the newer spec says otherwise). Read both.

## Global Constraints

- OpenSearch changes only on branch `lucene-on-aspen` of `../OpenSearch` (create it from `main` in Task 1). Behaviour
  for indices without a plugin provider is unchanged. Follow OpenSearch's standards: `./gradlew spotlessApply`, javadoc
  on public types, `@ExperimentalApi` on new API, tests in its own suites. No `CHANGELOG.md` entry (unused since 3.6).
- After every OpenSearch change this project uses: `./gradlew publishToMavenLocal` in `../OpenSearch`. After every
  lucene-aspen change: `sbt publishLocal` in `../lucene-aspen`.
- lucene-aspen stays agnostic of OpenSearch (code and docs); its changes follow its `CLAUDE.md` (tests,
  `docs/Design.md`, persisted formats carry a version number).
- Lucene 10.6.1 everywhere. OpenSearch version 3.11.0-SNAPSHOT.
- This project's code under `io.github.aspen_ddp.lucene.opensearch`; Scala 3 quiet syntax; indented if/then/else.
- The plugin zip never carries OpenSearch's or Lucene's jars; clashing packages are shaded.
- Crash-only: a shard never needs a local file to recover.
- `AspenLog` rules: one instance per name per writer; a broken log is reopened; records at most
  `LogOptions.maxRecordBytes` (16 MiB default).
- Commits: one per task at least, in the repository the task changes, ending with
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.

## Review Focus

1. **A crashed writer still holds the lock when a new history starts.** `createNewHistory` must fail
   `LockObtainFailedException` and leave the log untouched. Test in Task 8.
2. **An op that straddles segments is the last thing in the log when the global checkpoint is read.** The
   tail read must still find the newest global-checkpoint record: a segment with no frame start is skipped back. Tests
   in Task 3 (`firstRecordIn`) and Task 8.
3. **An operation over 16 MiB is refused without breaking the shard.** `add` throws `IllegalArgumentException`, the log
   stays usable, and later adds succeed. Test in Task 9.
4. **A snapshot is open while trimming runs.** Trimming never passes the oldest position an open snapshot still reads.
   Test in Task 11.
5. **`number_of_replicas` is raised on an existing Aspen index.** Creation-time validation alone would miss it. The
   setting's validator depends on `index.number_of_replicas`, so updates are checked too. Test in Task 12 (validator).
   The full update path through a cluster is verified in item 2's cluster tests.

---

## Phase 1: packaging check (this project)

### Task 1: Project setup and a plugin zip that loads

**Files:**
- Create: `build.sbt`, `project/build.properties`, `project/plugins.sbt`
- Create: `src/main/scala/io/github/aspen_ddp/lucene/opensearch/AspenEnginePlugin.scala` (skeleton)
- Create: `src/main/resources/plugin-descriptor.properties` (template), `src/main/resources/plugin-security.policy`
- Create: `scripts/check-plugin-loads.sh`
- Modify: `CLAUDE.md` ("Building and Testing")
- In `../OpenSearch`: create branch `lucene-on-aspen` from `main` (no code changes yet)

**Interfaces:**
- Produces: sbt tasks `pluginZip` (builds `target/lucene-aspen-opensearch-<version>.zip`) and the script
  `scripts/check-plugin-loads.sh <opensearch-checkout>`; class `AspenEnginePlugin extends Plugin with EnginePlugin`.

- [ ] **Step 1: Create the branch and build OpenSearch**

Run in `../OpenSearch`: `git switch -c lucene-on-aspen && ./gradlew publishToMavenLocal localDistro`
Expected: `BUILD SUCCESSFUL`. `~/.m2/repository/org/opensearch/opensearch/3.11.0-SNAPSHOT/` exists, and so does a
distribution under `build/distribution/local/`.

- [ ] **Step 2: Write the build**

`build.sbt` mirrors `../lucene-aspen/build.sbt`: Scala 3.7.3, the same `scalacOptions`, forked tests with the same
`quietJvm` options and `-ea`, and ScalaTest `-W 10 5`. Add `resolvers += Resolver.mavenLocal`. Dependencies:
- `"io.github.aspen-ddp" %% "lucene-aspen" % "0.1-SNAPSHOT"`
- `"io.github.aspen-ddp" %% "aspen" % "0.6-SNAPSHOT" % "test->test"`, for the in-memory fixtures (`IntegrationTestSuite`)
- `"org.opensearch" % "opensearch" % "3.11.0-SNAPSHOT" % Provided`
- `"org.opensearch.test" % "framework" % "3.11.0-SNAPSHOT" % Test`
- `"org.scalatest" %% "scalatest" % "3.2.18" % Test`

`project/plugins.sbt`: sbt-assembly. `assembly` builds one jar of this project and its runtime dependencies, excluding
everything `Provided` (OpenSearch and, transitively, Lucene, which must not be bundled). It applies `ShadeRule.rename`
for each clashing package found in Step 4, under the prefix `io.github.aspen_ddp.lucene.opensearch.shaded`. `pluginZip`
zips the assembly jar with the filled-in descriptor and the policy:
- descriptor: `name=lucene-aspen-opensearch`, `classname=io.github.aspen_ddp.lucene.opensearch.AspenEnginePlugin`,
  `opensearch.version=3.11.0`, `java.version=21`, `version=<project version>`, `description`,
  `extended.plugins=` empty, `has.native.controller=false`
- policy: empty grant for now (item 2 adds Aspen's socket permissions)

- [ ] **Step 3: The skeleton plugin references lucene-aspen and Aspen classes**

`AspenEnginePlugin`'s constructor calls `classOf[io.github.aspen_ddp.lucene.AspenDirectory].getName` and the same for
`AspenLog` and one class of each bundled library expected to clash (a protobuf `Message`, a Netty `Channel`), and logs
them at info level through log4j (`LogManager.getLogger`). This makes class loading and linkage happen at node start.

- [ ] **Step 4: Write and run the load check**

`scripts/check-plugin-loads.sh <opensearch-checkout>` copies the local distribution to a scratch directory, runs
`bin/opensearch-plugin install --batch file://<zip>`, starts the node in the background with
`-Ediscovery.type=single-node`, waits for `_cluster/health`, greps the node log for the plugin's info line and for
`jar hell`, stops the node, and exits non-zero on failure.
Run: `sbt pluginZip && scripts/check-plugin-loads.sh ../OpenSearch`
Expected at first: a `jar hell!` error naming a class. For each one reported, add a shade rule for its package and
rerun, until the script prints the plugin's info line and exits 0. Record the final shade list in a comment in
`build.sbt`.

- [ ] **Step 5: Update `CLAUDE.md` "Building and Testing"**

Replace "Not set up yet" with the real commands: `sbt test`, `sbt 'testOnly *Name -- -z "substring"'`,
`sbt pluginZip`, `scripts/check-plugin-loads.sh ../OpenSearch` (rerun after any dependency bump), and the publish steps
for lucene-aspen and OpenSearch.

- [ ] **Step 6: Commit** (this project: `feat: sbt build and a plugin zip that loads in the fork's node`)

## Phase 2: lucene-aspen

### Task 2: Lucene 10.6.1 and a public lease-stop hook

**Files (in `../lucene-aspen`):**
- Modify: `build.sbt` (both `lucene-core` and `lucene-test-framework` to `10.6.1`), `CLAUDE.md` and `docs/Design.md`
  wherever 10.6.0 appears
- Modify: `src/main/scala/io/github/aspen_ddp/lucene/AspenDirectory.scala:267`

**Interfaces:**
- Produces: `AspenDirectory.stopLeaseRenewal(): Unit` becomes public. Its scaladoc: for tests and fault injection,
  this instance stops renewing its leases, so it behaves as a crashed process's would once they expire.

- [ ] **Step 1:** Bump Lucene, make `stopLeaseRenewal` public with that scaladoc, and note it in `docs/Design.md`
  where leases are described.
- [ ] **Step 2:** Run `sbt test conformance/test`. Expected: all pass.
- [ ] **Step 3:** Commit (lucene-aspen: `build: Lucene 10.6.1; stopLeaseRenewal is public for fault injection`), then run
  `sbt publishLocal`.

### Task 3: A read-only view of a log

**Files (in `../lucene-aspen`):**
- Modify: `src/main/protobuf/*.proto` (`LogSegmentHeaderRecord`), `impl/LogFrames.scala` (`layout`, the header case
  class), `impl/LogStore.scala` (a fence-free state read)
- Create: `src/main/scala/io/github/aspen_ddp/lucene/AspenLogReader.scala`
- Test: `src/test/scala/io/github/aspen_ddp/lucene/AspenLogReaderSuite.scala`
- Modify: `docs/Design.md` ("Logs" storage model, "Durable operation log")

**Interfaces:**
- Produces:
  ```scala
  final class AspenLogReader private (...):   // a snapshot of the log as of open
    def historyId: String
    def start: LogPosition
    def end: LogPosition
    def read(from: LogPosition): LogCursor                // settled reads, up to `end`
    def readAt(position: LogPosition): Array[Byte]
    def firstRecordIn(segment: Long): Option[LogPosition]  // first frame starting in `segment`, None if none does
  object AspenLogReader:
    /** None if the index has no log `name`. Needs no write.lock; works on writer- and reader-mode directories */
    def open(directory: AspenDirectory, name: String): Option[AspenLogReader]
  ```

**Approach:**
- `LogSegmentHeaderRecord` gains `uint32 first_frame = 4`: the offset of the first frame that starts in the segment,
  or 0 if none does. A record continues to the segment's end, or the segment is left short because fewer than 8
  bytes remained. `format_version` goes to 2.
- `LogFrames.layout` knows this value when it starts a segment: header length plus the length of the record
  continuing into the segment. It is 0 if that continuation reaches the segment's end, or if the room left after it is
  under `FrameHeaderBytes` and no frame can start. `decode` keeps validating headers as now. A version-1 segment
  reads as "unknown", and `firstRecordIn` then fails `IOException`, since no stored logs predate this.
- `open` reads the state key with a settled reader and no fence (`logs(settled()).get(stateKey)`). It returns `None` if
  the tree or the key is absent. It then reads the last segment from `start.segment` and its append position, as the
  bind does, to fix `end`. `read` and `readAt` reuse the same streaming as `AspenLog`; factor the streaming code into a
  shared `impl` helper rather than duplicating it. `firstRecordIn` reads only the segment's header.

- [ ] **Step 1: Write the failing tests** in `AspenLogReaderSuite` (extends `LuceneAspenSuite`; writer setup as in
  `AspenLogSuite`, chunkSize 4096):
  - `"a log that does not exist opens as None"`: `AspenLogReader.open(dir, "nolog") shouldBe None`
  - `"a reader sees the writer's history, start, end and records, without write.lock"`: append 50 records under the
    lock on directory `a`, then open the reader on a second directory `b` that holds no lock:
    `historyId == "h1"`, `start == logA.start`, `end == logA.end`, and `read(start)` gives the same positions and bytes
    as `logA.read(start)`
  - `"records appended after open are not seen"`: open, append one more, then `read(start).size` is unchanged
  - `"firstRecordIn gives the first frame starting in each segment"`: append records of 1000, 6000 (spanning) and 300
    bytes. For each segment, `firstRecordIn(n)` equals the first position that `logA.read` yields with
    `position.segment == n`, or is `None` when a record covers the whole segment
  - `"a reset history is seen as the new history"`: rebind with `"h2"`. The reader's `historyId == "h2"` and
    `read(start)` is empty
  - `"a trim moves the reader's start"`: `trimBefore(p)` then open: `start == p`
  - `"a reader-mode directory can open the reader"`: the same as the second test, on a directory opened read-only
- [ ] **Step 2:** Run `sbt 'testOnly *AspenLogReaderSuite'`. Expected: compile failure (no `AspenLogReader`).
- [ ] **Step 3:** Implement the header field, `layout`, the state read and `AspenLogReader`, as above.
- [ ] **Step 4:** Run `sbt test`. Expected: all pass, including `AspenLogSuite` unchanged.
- [ ] **Step 5:** Update `docs/Design.md`: segment header v2 with `first_frame`, and the reader's guarantees (a snapshot
  as of open, settled, no fence, never writes).
- [ ] **Step 6:** Commit (lucene-aspen: `feat: AspenLogReader, a read-only view of a log; segment headers record their
  first frame`), then `sbt publishLocal`.

## Phase 3: OpenSearch (branch `lucene-on-aspen`)

### Task 4: The translog provider API, default provider, and engine wiring

**Files (in `../OpenSearch/server/src/main/java/org/opensearch/`):**
- Create: `index/translog/TranslogProvider.java`, `index/translog/ShardTranslogContext.java`,
  `index/translog/TranslogManagerContext.java`, `index/translog/LocalTranslogProvider.java`
- Modify: `plugins/EnginePlugin.java`, `index/engine/EngineConfigFactory.java`, `index/engine/EngineConfig.java`,
  `index/engine/InternalEngine.java:432-450`
- Test: `server/src/test/java/org/opensearch/index/engine/EngineConfigFactoryTests.java`,
  `server/src/test/java/org/opensearch/index/engine/InternalEngineTests.java`

**Interfaces:**
- Produces:
  ```java
  @ExperimentalApi public interface TranslogProvider {
      TranslogManager newTranslogManager(TranslogManagerContext context) throws IOException;
      long readLastSyncedGlobalCheckpoint(ShardTranslogContext shard, String translogUUID) throws IOException;
      String createNewHistory(ShardTranslogContext shard, long initialGlobalCheckpoint, long primaryTerm,
                              @Nullable String translogUUID) throws IOException;
  }
  @ExperimentalApi public record ShardTranslogContext(ShardId shardId, IndexSettings indexSettings,
                                                      TranslogConfig translogConfig, Store store) {
      public static ShardTranslogContext of(EngineConfig config);
  }
  @ExperimentalApi public record TranslogManagerContext(EngineConfig engineConfig, String translogUUID,
      TranslogDeletionPolicy deletionPolicy, TranslogEventListener translogEventListener, ReleasableLock readLock,
      LifecycleAware lifecycle, LongConsumer persistedSequenceNumberConsumer) {}
  public final class LocalTranslogProvider implements TranslogProvider { public static final LocalTranslogProvider INSTANCE; }
  // EnginePlugin:
  @ExperimentalApi default Optional<TranslogProvider> getTranslogProvider(IndexSettings indexSettings) { return Optional.empty(); }
  // EngineConfigFactory:
  public TranslogProvider getTranslogProvider();   // the plugin's, else LocalTranslogProvider.INSTANCE
  // EngineConfig + Builder:
  public TranslogProvider getTranslogProvider();   // never null; Builder.translogProvider(TranslogProvider), default INSTANCE
  ```

**Approach:**
- `LocalTranslogProvider.newTranslogManager` builds the same `InternalTranslogManager` that
  `InternalEngine.createTranslogManager` builds today, from the context's `engineConfig`. It passes the context's
  consumer where today's lambda calls the tracker. `InternalTranslogManager` therefore gets a constructor taking a
  `LongConsumer` instead of `Supplier<LocalCheckpointTracker>`. Keep the old constructor, delegating, so
  `WriteOnlyTranslogManager` and the other engines are untouched.
- `readLastSyncedGlobalCheckpoint` is `Translog.readGlobalCheckpoint(translogConfig.getTranslogPath(), uuid)`.
- `createNewHistory` is `Translog.createEmptyTranslog(path, gcp, shardId, term)` when no UUID is given, else the
  variant with the given UUID and `FileChannel::open`.
- `EngineConfigFactory` resolves the provider in its constructor loop, as it resolves `TranslogDeletionPolicyFactory`.
  Two plugins supplying one fail with `IllegalStateException("existing TranslogProvider is already provided by: <a>
  attempting to provide again by: <b>")`. `newEngineConfig` passes it to the builder.
- `InternalEngine.createTranslogManager` stays `protected` and overridable. Its body becomes
  `engineConfig.getTranslogProvider().newTranslogManager(new TranslogManagerContext(..., seqNo -> {...}))`, keeping
  today's lambda's lazy tracker lookup and its assertion.

- [ ] **Step 1: Write the failing tests**
  - `EngineConfigFactoryTests.testTranslogProviderFromPlugin`: one plugin returning a provider, and
    `factory.getTranslogProvider()` is that instance. A config built by `newEngineConfig` returns it too.
  - `EngineConfigFactoryTests.testTwoTranslogProvidersFail`: `expectThrows(IllegalStateException.class, ...)`, and the
    message names both plugin classes.
  - `EngineConfigFactoryTests.testDefaultTranslogProvider`: no plugin gives `LocalTranslogProvider.INSTANCE`.
  - `InternalEngineTests.testEngineUsesPluginTranslogProvider`: a test provider wraps `LocalTranslogProvider`, records
    each `newTranslogManager` call, and counts the consumer's invocations. Build an engine with
    `config.toBuilder().translogProvider(p)`, index 3 docs, `syncTranslog()`. Assert one manager was created, the
    consumer saw seqNos 0, 1 and 2, and `engine.getProcessedLocalCheckpoint() == 2` and
    `getPersistedLocalCheckpoint() == 2`.
- [ ] **Step 2:** Run `./gradlew :server:test --tests "*EngineConfigFactoryTests" --tests "*InternalEngineTests.testEngineUsesPluginTranslogProvider"`.
  Expected: compile failure.
- [ ] **Step 3:** Implement as above, with javadoc on every new public type and method.
- [ ] **Step 4:** Run the same tests, then `./gradlew :server:test --tests "org.opensearch.index.engine.*"`.
  Expected: all pass.
- [ ] **Step 5:** Run `./gradlew spotlessApply precommit -p server`. Expected: passes.
- [ ] **Step 6:** Commit (OpenSearch: `Add a pluggable TranslogProvider to EnginePlugin`).

### Task 5: Route global-checkpoint reads and new histories through the provider

**Files (in `../OpenSearch/server/src/main/java/org/opensearch/`):**
- Modify: `index/store/Store.java:2225` (`trimUnsafeCommits(long lastSyncedGlobalCheckpoint)`),
  `index/engine/InternalEngine.java:289`, `index/engine/exec/commit/SafeBootstrapCommitter.java`
  (`discoverAndTrimUnsafeCommits(Store store, long lastSyncedGlobalCheckpoint)`, with the checkpoint read through
  `engineConfig.getTranslogProvider()`), `sandbox/plugins/analytics-backend-lucene/.../LuceneCommitter.java`
- Modify: `index/shard/IndexShard.java:3213, 3469, 3714`, `indices/recovery/PeerRecoveryTargetService.java:370`,
  `index/shard/StoreRecovery.java:771, 865, 1000, 1015`, `indices/recovery/RecoveryTarget.java:387, 396`
- Test: adapt `InternalEngineTests` (line ~7729), `StoreTests`, `SafeBootstrapCommitterTests`,
  `DataFormatAwareReplicaResilienceIT` to the new signatures. Add `IndexShardTests.testRecoveryUsesTranslogProvider`.

**Interfaces:**
- Consumes: Task 4's `TranslogProvider`, `ShardTranslogContext`, `EngineConfigFactory.getTranslogProvider()`.
- Produces: public `IndexShard.translogProvider()` and `IndexShard.shardTranslogContext()` (the recovery classes are in
  `org.opensearch.indices.recovery`, another package). `IndexShard` builds the context from `shardId`, `indexSettings`,
  `translogConfig` and `store`.

**Approach:** each call keeps its own arguments. The `StoreRecovery` and `RecoveryTarget` sites become
`indexShard.translogProvider().createNewHistory(indexShard.shardTranslogContext(), gcp, term, uuidOrNull)`. The
`IndexShard` and `PeerRecoveryTargetService` reads become `readLastSyncedGlobalCheckpoint(ctx, uuid)`. `InternalEngine`
reads the checkpoint with the last commit's `TRANSLOG_UUID_KEY` and passes it to `store.trimUnsafeCommits`. Leave
`TruncateTranslogAction` alone (spec non-goal). Leave the remote-store steps around the sites unchanged.

- [ ] **Step 1: Write the failing test** `IndexShardTests.testRecoveryUsesTranslogProvider`. Build a shard whose
  `EngineConfigFactory` carries a counting provider that wraps `LocalTranslogProvider`, using a test `EnginePlugin`.
  Recover it from an empty store (`recoverShardFromStore`), index one doc, then close and reopen it with
  `reinitShard` and `recoverShardFromStore`. Assert `createNewHistory` was called once (empty store) and
  `readLastSyncedGlobalCheckpoint` at least twice (the tracker load and `trimUnsafeCommits` on reopen).
- [ ] **Step 2:** Run it. Expected: FAIL (counts are 0).
- [ ] **Step 3:** Route every listed site, change the two signatures, and adapt callers and tests.
- [ ] **Step 4:** Run `./gradlew :server:test --tests "org.opensearch.index.*" --tests "org.opensearch.indices.recovery.*"`
  and `./gradlew :sandbox:plugins:analytics-backend-lucene:test`. Expected: all pass.
- [ ] **Step 5:** Run `./gradlew spotlessApply precommit -p server`.
- [ ] **Step 6:** Commit (OpenSearch: `Read the global checkpoint and start translog histories through the TranslogProvider`).

### Task 6: Compatibility checks, then publish

**Files:** Modify `index/engine/EngineConfigFactory.java`. Test: `EngineConfigFactoryTests`.

**Interfaces:** Produces the refusal `IllegalArgumentException("translog provider of plugin [<class>] cannot be used
with <feature>")`, where `<feature>` is one of: `remote translog`, `segment replication`, `pluggable data formats`,
`an ingestion source`.

- [ ] **Step 1: Write the failing tests** `EngineConfigFactoryTests.testTranslogProviderRefused{RemoteTranslog,SegRep,PluggableDataFormat,IngestionSource}`.
  Each builds index settings enabling the feature, with a plugin provider, and expects `IllegalArgumentException`
  whose message names the feature. Add `testTranslogProviderAllowedForDocRep` for the allowed case.
- [ ] **Step 2:** Run them. Expected: FAIL.
- [ ] **Step 3:** In the constructor, after resolution, check `idxSettings.isRemoteTranslogStoreEnabled()`,
  `isSegRepEnabledOrRemoteNode()`, `isPluggableDataFormatEnabled()` and `getIndexMetadata().useIngestionSource()`
  (guard against null metadata).
- [ ] **Step 4:** Run `./gradlew :server:test --tests "*EngineConfigFactoryTests"`. Expected: PASS.
- [ ] **Step 5:** Run `./gradlew spotlessApply precommit -p server`, then
  `./gradlew publishToMavenLocal localDistro`. Expected: `BUILD SUCCESSFUL`.
- [ ] **Step 6:** Commit (OpenSearch: `Refuse plugin translog providers where their use is not yet defined`).

## Phase 4: this project

All suites extend `AspenOpenSearchSuite` (Task 7), a copy of lucene-aspen's `LuceneAspenSuite`: it extends
`IntegrationTestSuite`, sets `TestLoggingConfig`, `testIda = RandomAccessReedSolomon(5, 3, 4, 64)`, and has
`blockingly` and `newIndex`. Directory options in tests: `leaseRenewInterval = 100.millis, leaseExpiry = 1500.millis`
where a test waits out a lease, as `AspenLogSuite`'s `fast` does.

### Task 7: Records and locations

**Files:**
- Create: `src/main/scala/io/github/aspen_ddp/lucene/opensearch/TranslogRecords.scala`
- Create: `src/test/scala/io/github/aspen_ddp/lucene/opensearch/AspenOpenSearchSuite.scala`,
  `src/test/scala/io/github/aspen_ddp/lucene/opensearch/TranslogRecordsSuite.scala`

**Interfaces:**
- Produces:
  ```scala
  sealed trait TranslogRecord
  final case class OpRecord(op: Translog.Operation) extends TranslogRecord
  final case class TrimRecord(belowTerm: Long, aboveSeqNo: Long, appliesBefore: LogPosition) extends TranslogRecord
  final case class GlobalCheckpointRecord(globalCheckpoint: Long, primaryTerm: Long) extends TranslogRecord
  object TranslogRecords:
    val FormatVersion: Byte = 1
    def encode(r: TranslogRecord): Array[Byte]
    def decode(bytes: Array[Byte]): TranslogRecord          // IOException for an unknown version or type
    def location(p: LogPosition, size: Int): Translog.Location   // generation = segment, translogLocation = offset
    def position(l: Translog.Location): LogPosition
  ```
- Format: byte 0 is the version, byte 1 the type (1 op, 2 trim, 3 global checkpoint), then a `BytesStreamOutput`
  body. Ops use the public `Translog.writeOperations(out, List.of(op))` and `Translog.readOperations(in, "aspen")`.
  Trim and global-checkpoint records use `writeZLong` / `writeVLong`.

- [ ] **Step 1: Write the failing tests:** round-trips of an `Index`, a `Delete` and a `NoOp` op (equal by
  `Translog.Operation.equals`), a trim record and a global-checkpoint record. `decode` of version 9 fails
  `IOException`. `position(location(p, 10)) == p`.
- [ ] **Step 2:** Run `sbt 'testOnly *TranslogRecordsSuite'`. Expected: compile failure.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Run the suite. Expected: PASS.
- [ ] **Step 5:** Commit (`feat: translog records and locations over AspenLog positions`).

### Task 8: `AspenTranslogProvider`: global checkpoint and new histories

**Files:**
- Create: `src/main/scala/io/github/aspen_ddp/lucene/opensearch/AspenTranslogProvider.scala`
- Create: `src/test/scala/io/github/aspen_ddp/lucene/opensearch/ShardFixture.scala`,
  `src/test/scala/io/github/aspen_ddp/lucene/opensearch/AspenTranslogProviderSuite.scala`

**Interfaces:**
- Consumes: `AspenLogReader` (Task 3), `TranslogRecords` (Task 7), `TranslogProvider` / `ShardTranslogContext`
  (Task 4).
- Produces:
  ```scala
  final class AspenTranslogProvider(logOptions: LogOptions = LogOptions(), readWindowBytes: Long = 16L * 1024 * 1024)
      extends TranslogProvider
  object AspenTranslogProvider:
    val LogName = "translog"
    def aspenDirectoryOf(store: Store): AspenDirectory   // FilterDirectory.unwrap; IllegalStateException naming index.aspen.enabled otherwise
  // test fixture
  final class ShardFixture(dir: AspenDirectory, threadPool: ThreadPool):
    val shardId: ShardId; val indexSettings: IndexSettings; val store: Store
    def context: ShardTranslogContext
  ```
  `newTranslogManager` is added in Task 9.
- `ShardFixture` builds `IndexSettingsModule.newIndexSettings` for an index with `index.aspen.enabled=true` and
  `index.soft_deletes.enabled=true`, a `Store(shardId, indexSettings, dir, new DummyShardLock(shardId))`, and a
  `TranslogConfig` over a scratch path that must stay empty.

**Approach:** as in the spec's "`AspenTranslogProvider`" section. `createNewHistory`:
1. `obtainLock(write.lock)`.
2. `new AspenLog(dir, LogName, uuid)`, then `append(encode(GlobalCheckpointRecord(gcp, term)))`, awaited, then
   `trimBefore(thatPosition)`.
3. Close the lock in `finally`.

`readLastSyncedGlobalCheckpoint` walks `firstRecordIn` backward from `end.segment` to `start.segment`. It reads records
from each found position up to `end`, keeping the last global-checkpoint record, and stops at the first segment that
yields one. A missing log, another history, or no record at all throws `TranslogCorruptedException`, with the source
`aspen log translog of <index>`.

- [ ] **Step 1: Write the failing tests:**
  - `"a new history reads back its initial global checkpoint"`: `createNewHistory(ctx, 5, 1, null)` returns a UUID `u`.
    Then `readLastSyncedGlobalCheckpoint(ctx, u) == 5`, and the scratch translog path holds no files.
  - `"a given UUID already stored starts empty at the given checkpoint"`: write a history `u` holding 20 records,
    including a global-checkpoint record of 40. Then `createNewHistory(ctx, 7, 2, u)`. The read gives 7, and
    `AspenLogReader.open(...).get` holds exactly one record.
  - `"the newest global checkpoint is found behind a record spanning segments"` (chunkSize 4096): append
    global-checkpoint 3, then 9, then an op record of 10 000 bytes. The read gives 9.
  - `"a lock held by a crashed writer fails, then succeeds once its lease expires"`: directory `a` takes the lock and
    calls `stopLeaseRenewal()`. On `b`, `createNewHistory` fails with `LockObtainFailedException` and the log is
    unchanged. After 2 s it succeeds.
  - `"no log, another history, or no record fails TranslogCorruptedException"`: three cases.
  - `"a store not over an AspenDirectory fails naming the setting"`: a `ByteBuffersDirectory` store.
- [ ] **Step 2:** Run `sbt 'testOnly *AspenTranslogProviderSuite'`. Expected: compile failure.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Run the suite. Expected: PASS.
- [ ] **Step 5:** Commit (`feat: AspenTranslogProvider reads the global checkpoint and starts histories in Aspen`).

### Task 9: `AspenTranslogManager`: add, sync, persist, read, stats

**Files:**
- Create: `src/main/scala/io/github/aspen_ddp/lucene/opensearch/AspenTranslogManager.scala`,
  `src/main/scala/io/github/aspen_ddp/lucene/opensearch/OpIndex.scala`
- Modify: `AspenTranslogProvider.scala` (`newTranslogManager`)
- Create: `src/test/scala/io/github/aspen_ddp/lucene/opensearch/EngineFixture.scala`,
  `src/test/scala/io/github/aspen_ddp/lucene/opensearch/AspenTranslogManagerSuite.scala`

**Interfaces:**
- Produces:
  ```scala
  final class AspenTranslogManager(directory: AspenDirectory, context: TranslogManagerContext, logOptions: LogOptions,
                                   readWindowBytes: Long) extends TranslogManager
  /** In-memory index of the retained log, guarded by the manager */
  final class OpIndex:
    def add(p: LogPosition, seqNo: Long, term: Long, size: Int): Unit
    def addTrim(t: TrimRecord, at: LogPosition): Unit
    def winners(fromSeqNo: Long, toSeqNo: Long): java.util.TreeMap[LogPosition, Long]  // position -> seqNo, after trims and dedup
    def firstPositionAbove(seqNo: Long): Option[LogPosition]
    def trimmedBefore(p: LogPosition): Unit
    def opCount: Int; def bytes: Long; def opsAbove(seqNo: Long): (Int, Long); def maxSeqNo: Long
  // test fixture: an InternalEngine over an AspenDirectory with AspenTranslogProvider
  final class EngineFixture(dir: AspenDirectory, threadPool: ThreadPool, durability: Translog.Durability):
    def bootstrap(): Unit       // store.createEmpty, provider.createNewHistory(ctx, NO_OPS_PERFORMED, 1, null), store.associateIndexWithNewTranslog
    def openEngine(): InternalEngine   // EngineConfig.Builder as EngineTestCase.config, .translogProvider(provider), then recoverFromTranslog via TranslogHandler
    var globalCheckpoint: AtomicLong
  ```

**Approach:** follow the 12-12 spec's manager section and `InternalTranslogManager`, with the 2026-12-13 changes.
These decisions are fixed:
- **Lazy bind.** The `AspenLog` is created in the constructor (it touches nothing in Aspen). The `OpIndex` is loaded
  on the first call that needs it, by scanning `log.read(log.start)`; by then `IndexWriter` holds `write.lock`. The
  initial `lastSyncedGlobalCheckpoint` comes from `AspenLogReader` at construction, so `CombinedDeletionPolicy`'s calls
  never bind early.
- **add** takes `context.readLock`, encodes, and calls `enqueue(Seq(bytes))`. It records the entry in `OpIndex` and the
  bytes in a read window holding the most recent `readWindowBytes` of ops, then returns `location(position,
  bytes.length)`. On the durability future, each seqNo goes to `persistedSequenceNumberConsumer`. An encoded op over
  `maxRecordBytes` throws `IllegalArgumentException` before joining a batch.
- **ensureTranslogSynced / syncTranslog** enqueue one `GlobalCheckpointRecord(gcpSupplier, termSupplier)` and wait,
  bounded by `ioTimeout`, for the futures of the given locations (all pending ones, for `syncTranslog`) and of that
  record. `lastSyncedGlobalCheckpoint` is updated when that record is durable. `ensureTranslogSynced` returns whether
  it had to wait. A failure fires `translogEventListener.onFailure` and rethrows.
- **readOperation** looks in the window first, else `log.readAt`. A non-op record there is `null`.
- **Broken log.** `getTragicExceptionIfClosed` returns the broken log's cause. Afterwards every call throws
  `AlreadyClosedException` with that cause, so the engine fails the shard.
- **Stats.** `getTranslogStats` builds `TranslogStats.Builder` from `OpIndex`, with uncommitted counted above the
  deletion policy's `getLocalCheckpointOfSafeCommit()`. `getTranslogLastWriteLocation`, `getMaxSeqNo`,
  `getTranslogUUID` and `getTranslogGeneration` (generation = end segment) are as the spec says.
  `isTranslogSyncNeeded` is true when any enqueued op is not yet durable. `shouldRollTranslogGeneration` is false,
  and `rollTranslogGeneration` does nothing. `drainSync` returns a `Releasable` that blocks new syncs until released.

- [ ] **Step 1: Write the failing tests** (on `EngineFixture`, `Durability.REQUEST` unless noted):
  - `"an acknowledged index is durable in Aspen and marks its seqNo persisted"`: index 10 docs. Then
    `getPersistedLocalCheckpoint == 9` and `AspenLogReader` holds 10 op records plus global-checkpoint records.
  - `"readOperation returns the op at its location from the window and from Aspen"`: once with the default window and
    once with `readWindowBytes = 0`.
  - `"an operation over maxRecordBytes fails alone and the log stays usable"`: with `LogOptions(maxRecordBytes = 64 *
    1024)`, a 100 KiB doc throws `IllegalArgumentException`, and the next small doc succeeds.
  - `"stats count total and uncommitted ops"`: index 5, flush, index 3. Then `estimatedNumberOfOperations == 3` and
    `getUncommittedOperations == 3`.
  - `"async durability syncs on syncTranslog"`: with `Durability.ASYNC`, after indexing 5 `isTranslogSyncNeeded` is
    true. After `syncTranslog()` it is false and the persisted checkpoint is 4.
  - `"the last synced global checkpoint follows each sync"`: set the fixture's `globalCheckpoint` to 3 and sync. Then
    `getLastSyncedGlobalCheckpoint == 3`, and the provider's `readLastSyncedGlobalCheckpoint == 3`.
  - `"no local translog files are written"`: the scratch translog path holds no files after all of the above.
- [ ] **Step 2:** Run `sbt 'testOnly *AspenTranslogManagerSuite'`. Expected: compile failure.
- [ ] **Step 3:** Implement `OpIndex` (add/stats parts), the manager's parts above, and `newTranslogManager`.
- [ ] **Step 4:** Run the suite. Expected: PASS.
- [ ] **Step 5:** Commit (`feat: AspenTranslogManager adds, syncs and reads operations in an AspenLog`).

### Task 10: Recovery, snapshots and trim markers

**Files:** Modify `AspenTranslogManager.scala`, `OpIndex.scala`. Test: `AspenTranslogSnapshotSuite.scala`.

**Interfaces:** Produces `recoverFromTranslog`, `restoreLocalHistoryFromTranslog`, `newChangesSnapshot`,
`trimOperationsFromTranslog`, `skipTranslogRecovery` and `ensureCanFlush`, with `InternalTranslogManager`'s semantics
(the pending-recovery flag, the runner, `onAfterTranslogRecovery`).

**Approach:** a snapshot computes `OpIndex.winners(from, to)`: per seqNo the op of the highest term, and on a tie the
later position, after dropping ops that a trim marker covers (`term < belowTerm && seqNo > aboveSeqNo &&
position < appliesBefore`). It then streams `log.read(firstWinner)`, yielding only winning positions, and is lazy.
`totalOperations` is the winners' count. `requiredFullRange` throws `IllegalStateException` naming the first missing
seqNo, as `Translog.newSnapshot` does. While open, a snapshot registers its first position with the manager, which
trimming respects (Task 11). `trimOperationsFromTranslog` appends a `TrimRecord(belowTerm, aboveSeqNo, appliesBefore =
its own position)` and waits for it.

- [ ] **Step 1: Write the failing tests:**
  - `"recovery replays ops above the local checkpoint up to the bound"`: index seqNos 0..9 and commit with local
    checkpoint 4. A recovery runner given `localCheckpoint = 4` and `recoverUpToSeqNo = 7` sees exactly seqNos 5, 6, 7.
  - `"duplicates resolve to the highest term, then the later op"`: add seqNo 3 at term 1, seqNo 3 at term 2, and seqNo 3
    at term 2 again. The snapshot yields one op, the third.
  - `"a trim marker drops older-term ops above the seqNo, only before it"`: term-1 ops 0..5, then
    `trimOperationsFromTranslog(2, 2)`, then a term-1 op 6 added after the marker. The snapshot yields 0, 1, 2 and 6.
  - `"requiredFullRange fails on a gap"`: seqNos 0, 1, 3. `newChangesSnapshot(0, 3, true)` throws
    `IllegalStateException` mentioning 2.
  - `"skipTranslogRecovery clears the pending flag"`, and `ensureCanFlush` throws while recovery is pending.
- [ ] **Step 2:** Run `sbt 'testOnly *AspenTranslogSnapshotSuite'`. Expected: FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Run `sbt test`. Expected: all pass.
- [ ] **Step 5:** Commit (`feat: AspenTranslogManager recovery, snapshots and trim markers`).

### Task 11: Trimming

**Files:** Modify `AspenTranslogManager.scala`, `OpIndex.scala`. Test: `AspenTranslogTrimSuite.scala`.

**Interfaces:** Produces `trimUnreferencedTranslogFiles`, `trimUnreferencedReaders`, `setMinSeqNoToKeep`, `onDelete`.

**Approach:**
1. The target is `OpIndex.firstPositionAbove(min(deletionPolicy.getLocalCheckpointOfSafeCommit, minSeqNoToKeep))`, or
   the log's end if no op is above.
2. Lower it to the oldest position an open snapshot holds.
3. If the target passes the newest global-checkpoint record, or a trim marker that still matches a retained op,
   re-append them first in one batch, and wait. A re-appended marker keeps its original `appliesBefore`.
4. Then `trimBefore(target)` and `OpIndex.trimmedBefore(target)`.

Size and age retention are not applied (spec, "Retention"). `onDelete` does nothing to Aspen; the store deletes the
index in item 2.

- [ ] **Step 1: Write the failing tests:**
  - `"a flush trims ops at or below the safe commit's local checkpoint"`: index 0..9, flush (safe commit local
    checkpoint 9 with global checkpoint 9), then trim. `AspenLogReader` holds no op records and
    `readLastSyncedGlobalCheckpoint == 9`.
  - `"setMinSeqNoToKeep holds ops back"`: `setMinSeqNoToKeep(3)`, flush, trim. Ops 4..9 remain.
  - `"an open snapshot holds the log"`: open `newChangesSnapshot(0, 9, false)`, flush and trim, then drain the
    snapshot. It yields 10 ops. Close it, trim again, and the ops are gone.
  - `"a trim marker that still applies survives the trim"`: term-1 ops 0..5, marker (2, 2), term-2 ops 3..8, then
    `setMinSeqNoToKeep(1)` and trim. A snapshot of 0..8 yields 0, 1, 2 at term 1 and 3..8 at term 2.
- [ ] **Step 2:** Run `sbt 'testOnly *AspenTranslogTrimSuite'`. Expected: FAIL.
- [ ] **Step 3:** Implement.
- [ ] **Step 4:** Run `sbt test`. Expected: all pass.
- [ ] **Step 5:** Commit (`feat: AspenTranslogManager trims by the deletion policy and keeps markers and the global checkpoint`).

### Task 12: `AspenEnginePlugin`, its setting and refusals

**Files:** Modify `AspenEnginePlugin.scala`. Test: `AspenEnginePluginSuite.scala` (plain ScalaTest, no Aspen system).

**Interfaces:**
- Produces:
  ```scala
  object AspenEnginePlugin:
    val Enabled: Setting[java.lang.Boolean]   // "index.aspen.enabled", default false, IndexScope, Final, with a validator
  class AspenEnginePlugin extends Plugin with EnginePlugin:
    override def getSettings: java.util.List[Setting[?]]          // Enabled
    override def getTranslogProvider(s: IndexSettings): Optional[TranslogProvider]  // AspenTranslogProvider when Enabled
  ```
- The validator depends on `IndexMetadata.INDEX_NUMBER_OF_REPLICAS_SETTING` and
  `IndexMetadata.INDEX_RESIZE_SOURCE_UUID`. When enabled, it refuses replicas above 0 with
  `"index.aspen.enabled requires index.number_of_replicas = 0: replicas of Aspen indices are not supported yet"`, and a
  resize source with `"an index.aspen.enabled index cannot be the target of shrink, split or clone yet"`.

- [ ] **Step 1: Write the failing tests:**
  - `Enabled.get` passes for replicas 0.
  - It throws `IllegalArgumentException` with the replicas message for replicas 1, and with the resize message when
    `index.resize.source.uuid` is set.
  - The setting has the `Final` and `IndexScope` properties.
  - `getTranslogProvider` is empty when disabled and an `AspenTranslogProvider` when enabled.
  - `IndexScopedSettings` built from the built-ins plus `getSettings`, given `Settings` with `index.aspen.enabled=true`
    and `index.number_of_replicas=1`, fails `validate(settings, true)`.
- [ ] **Step 2:** Run `sbt 'testOnly *AspenEnginePluginSuite'`. Expected: FAIL.
- [ ] **Step 3:** Implement, and remove the Task 1 skeleton's class-reference logging.
- [ ] **Step 4:** Run the suite, then `sbt pluginZip && scripts/check-plugin-loads.sh ../OpenSearch`.
  Expected: PASS, and the script exits 0.
- [ ] **Step 5:** Commit (`feat: AspenEnginePlugin supplies the Aspen translog for index.aspen.enabled indices`).

### Task 13: Crash and recovery at the engine level; docs

**Files:**
- Test: `src/test/scala/io/github/aspen_ddp/lucene/opensearch/AspenEngineCrashSuite.scala`
- Modify: `docs/Design.md`, `Todo.txt`, `CLAUDE.md` if anything changed

- [ ] **Step 1: Write the tests** (two directories `a` and `b` on one index, fast leases):
  - `"every acknowledged operation survives a crash without a flush"`, run for `REQUEST`:
    1. Engine on `a`: index 200 docs from 8 threads, then flush once at 100, keeping each acknowledged id.
    2. Call `a.stopLeaseRenewal()` without closing the engine.
    3. Wait 2 s, then open an engine on `b` with `openEngine()` (which recovers from the translog).
    4. Every acknowledged id is found by `engine.get`.
    5. The persisted local checkpoint equals the max seqNo.
    6. `getLastSyncedGlobalCheckpoint` equals the last value synced on `a`.
  - `"async: everything synced before the crash survives"`: as above with `ASYNC`. Call `syncTranslog()` after 150
    docs, record ids, index 50 more, crash. Every id recorded before the sync survives.
  - `"the old engine can neither append nor commit after the takeover"`: after the takeover above, an `index` on the
    old engine fails. Its log is broken (`WriterFenced`, so the engine is failed with a tragic exception), and
    `flush(true, true)` on it fails. A reader on `b` sees none of the failed doc.
- [ ] **Step 2:** Run `sbt 'testOnly *AspenEngineCrashSuite'`. Expected: PASS (all parts exist). A failure is a bug in
  Tasks 8 to 11: fix it there, with a test in that task's suite.
- [ ] **Step 3:** Run `sbt test`. Expected: all pass.
- [ ] **Step 4: Docs.**
  - `docs/Design.md`: mark the translog provider and the translog implemented. Describe them as built: records format
    v1, retention, the read window size, the refusals, shading list and the load check. Status line updated.
  - `Todo.txt`: remove item 1 and renumber the rest; update every "item N" reference in `Todo.txt`, `docs/Design.md`
    and the 2026-12-13 spec's non-goals to the new numbers.
- [ ] **Step 5:** Commit (`test: engine crash and recovery over the Aspen translog; docs: translog implemented`).
