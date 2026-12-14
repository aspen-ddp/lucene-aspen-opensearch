# Copy-free replicas, promotion and relocation Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Replicas of `index.aspen.enabled` indices that read the primary's Aspen index in place, serve searches as fresh as the primary's last refresh, become primary by taking `write.lock`, and shards that move as a copy-free handoff.

**Architecture:** One lucene-aspen change (user data on published checkpoints), then a `SHARED_STORE` replication type in the OpenSearch fork: replicas read-only and off the write path, recovery with no copy, promotion through the engine reset, relocation releasing `write.lock` before the target takes it, no local disk size for remote-data shards. Then the plugin: a primary engine (`InternalEngine` subclass) publishing each refresh, a read-only replica engine over `AspenNrtReaderManager` polling at the refresh interval, settings that select the mode, and in-process cluster tests.

**Tech Stack:** Scala 3.7.3, sbt, ScalaTest 3.2.18; OpenSearch fork 3.11.0-SNAPSHOT (Java 21, Gradle); Lucene 10.6.1; lucene-aspen 0.1-SNAPSHOT; Aspen 0.6-SNAPSHOT.

**Spec:** `docs/superpowers/specs/2026-12-14-copy-free-replicas-design.md`

## Global Constraints

- Plugin code under `io.github.aspen_ddp.lucene.opensearch`; never under `io.github.aspen_ddp.aspen`. Scala 3 quiet syntax, indented if/then/else.
- lucene-aspen changes are general (nothing OpenSearch-specific, in code or docs), with its tests and `docs/Design.md`; then `sbt publishLocal` in `../lucene-aspen`.
- OpenSearch changes on `../OpenSearch` branch `lucene-on-aspen` only: general extension points, unchanged behaviour for every index not in `SHARED_STORE`, spotless, javadoc, `@ExperimentalApi` on new API, tests in OpenSearch's own suites, commits signed off (`git commit -s`), one extension point per commit. Per commit: `./gradlew :server:spotlessApply :server:precommit :server:japicmp` and the touched classes' suites under JDK 21; sandbox modules under `JAVA_HOME=/usr/lib/jvm/java-25-openjdk-amd64` with `-Dsandbox.enabled=true` when touched. Whole `:server:test` before Task 7's publish.
- After any fork change used by the plugin: `JAVA_HOME=<JDK 21 with javac> ./gradlew publishToMavenLocal localDistro` in `../OpenSearch`.
- Nothing on a replica, recovery target or relocation target deletes, commits to or rewrites the shared index or translog.
- Crash-only: nothing depends on a clean close.
- Replication type name: `SHARED_STORE` (`index.replication.type`). Store method: `DirectoryFactory.isStoreShared(IndexSettings)`, default false.
- User-data key for the primary term: `aspen.primary_term`. Sequence-number keys: OpenSearch's `SequenceNumbers.MAX_SEQ_NO` and `SequenceNumbers.LOCAL_CHECKPOINT_KEY`.
- Refusal message for an Aspen index of another replication type: `index.aspen.enabled requires index.replication.type = SHARED_STORE; indices created before copy-free replicas must be reindexed`.
- `docs/Design.md` updated in the same task as the behaviour it describes (`CLAUDE.md`); Task 13 writes the operator-facing sections.
- Rerun `sbt pluginZip` and `scripts/check-plugin-loads.sh ../OpenSearch` after the dependency changes (Task 13).

## Review Focus

1. A node holding a replica restarts (cleanly or crashed): the replica comes back by recovering as a replica, with nothing copied and nothing written to the index (Task 10 pins it).
2. A primary force-merges or merges heavily while replicas search: replica searches keep succeeding (lucene-aspen keeps files alive under readers) and converge on the merged point (Task 10 pins it).
3. Searches on the surviving replicas while a crashed primary's lease runs out: they keep succeeding on the last shown point, never erroring (Task 11 pins it).
4. Deleting an index with open replicas: every Aspen index of it is deleted and its entry removed, replicas close without error (Task 10 pins it).
5. `auto_expand_replicas: 0-all` with a node added: a replica appears on it and the index goes green without any copy (Task 10 pins it).

---

## File Structure

lucene-aspen (`../lucene-aspen`):
- Modify `src/main/scala/io/github/aspen_ddp/lucene/AspenNrtPublisher.scala`: optional user-data function.
- Modify `src/main/scala/io/github/aspen_ddp/lucene/AspenNrtReaderManager.scala`: `segmentInfos(reader)` helper.
- Test `src/test/scala/io/github/aspen_ddp/lucene/NrtPublisherSuite.scala`, `NrtReaderManagerSuite.scala`, `NrtMirrorSuite.scala`.
- Modify `docs/Design.md` (Near-real-time visibility).

OpenSearch (`../OpenSearch/server/src/main/java/org/opensearch/`):
- `indices/replication/common/ReplicationType.java`, `plugins/IndexStorePlugin.java`, `index/store/Store.java`, `index/IndexSettings.java`, `cluster/metadata/Metadata.java`, `index/IndexModule.java` (validation), `index/engine/EngineConfig.java`, `index/engine/EngineConfigFactory.java`, `index/engine/Engine.java`, `index/engine/EngineBackedIndexer.java`, `index/shard/IndexShard.java`.
- `action/support/replication/TransportReplicationAction.java`, `ReplicationModeAwareProxy.java`, `action/bulk/TransportShardBulkAction.java`, `action/get/TransportGetAction.java`, `TransportMultiGetAction.java`, `action/termvectors/TransportTermVectorsAction.java`, `index/seqno/ReplicationTracker.java`, engine strategy planners (`InternalEngine.java:826`, `IndexingStrategyPlanner.java:186`, `DeletionStrategyPlanner.java:129`).
- Create `indices/recovery/SharedStorePeerRecoverySourceHandler.java`; modify `RecoverySourceHandlerFactory.java`, `RecoverySourceHandler.java`, `PeerRecoveryTargetService.java`, `RecoveryTarget.java`, `indices/replication/SegmentReplicationTargetService.java` (forced-sync handler).
- Disk: the store stats or cluster-info shard size path (Task 6 locates it).
- Tests in the matching `server/src/test/java/...` suites named per task.

This project (`src/main/scala/io/github/aspen_ddp/lucene/opensearch/`):
- Create `AspenEngineFactory.scala` (chooses the engine), `AspenPrimaryEngine.scala`, `AspenReplicaEngine.scala`, `CheckpointUserData.scala` (the keys and their encoding/decoding, shared by both engines).
- Modify `AspenStoreSettings.scala` (replication type), `AspenEnginePlugin.scala` (engine factory, validator, deciders), `AspenDirectoryFactory.scala` (`isStoreShared`).
- Delete `AspenRelocationDecider.scala` and `AspenRelocationSuite.scala`.
- Tests: `AspenReplicaEngineSuite`, `AspenPrimaryEngineSuite`, `AspenReplicaClusterSuite`, `AspenPromotionSuite`, `AspenRelocationSuite` (new content), updates to `AspenStoreSettingsSuite`, `AspenEnginePluginSuite`.
- Modify `README.md`, `docs/Design.md`, `Todo.txt`, `scripts/check-plugin-aspen.sh`.

---

### Task 1: lucene-aspen: user data on published checkpoints

**Files:**
- Modify: `../lucene-aspen/src/main/scala/io/github/aspen_ddp/lucene/AspenNrtPublisher.scala:27-133`
- Modify: `../lucene-aspen/src/main/scala/io/github/aspen_ddp/lucene/AspenNrtReaderManager.scala`
- Test: `../lucene-aspen/src/test/scala/io/github/aspen_ddp/lucene/NrtPublisherSuite.scala`, `NrtReaderManagerSuite.scala`, `NrtMirrorSuite.scala`
- Modify: `../lucene-aspen/docs/Design.md` (Publisher, Reader manager)

**Interfaces:**
- Produces: `AspenNrtPublisher(writer: IndexWriter, directory: AspenDirectory, userData: Option[SegmentInfos => java.util.Map[String, String]] = None)`. With `Some(f)`, the record's `segmentInfos` bytes are a clone of the point's infos with `setUserData(writerUserData ++ f(infos), false)` (version unchanged); file list and `incRefDeleter` use the original infos. An exception from `f` fails that `publish()` and releases the point (as a failure before the record is written). `object AspenNrtReaderManager { def segmentInfos(reader: DirectoryReader): SegmentInfos }`: unwraps `FilterDirectoryReader`s to the `StandardDirectoryReader` and returns its infos; `IllegalArgumentException` for any other reader.

- [ ] **Step 1: Write the failing tests:**
  - `NrtPublisherSuite` `"publish with userData: a reader manager on another instance shows the function's entries"`: writer commits with user data `{"a" -> "1"}`, adds a doc, publisher with `f = _ => Map("k" -> "v1")`, publish; a manager on a second instance: `segmentInfos(acquire()).getUserData` contains `"a" -> "1"` and `"k" -> "v1"`; add a doc, `f` now returns `"v2"`, publish, `maybeRefreshBlocking`: `"k" -> "v2"`, and `getVersion` equals the writer's NRT reader's version.
  - `"publish with a failing userData function fails that publish and keeps the previous checkpoint"`: `f` throws `IllegalStateException` on the second publish; `publish()` throws it; the manager still shows the first point; a third publish (f fixed) succeeds.
  - `"a commit after a checkpoint shows the commit's user data"`: after a published checkpoint with `"k" -> "v1"`, `writer.setLiveCommitData({"k" -> "c"})` and commit; manager refresh shows `"k" -> "c"`.
  - `NrtReaderManagerSuite` `"segmentInfos unwraps a FilterDirectoryReader and refuses others"`.
  - `NrtReaderManagerSuite` `"one instance serving readers takes write.lock after a crashed writer's lease expires, readers still readable"`: instance A writes, commits, publishes, `stopLeaseRenewal()`. Instance B opens an `AspenNrtReaderManager` and a plain `DirectoryReader.open(b)`; after A's lease expires, `new IndexWriter(b, ...)` succeeds (B's `lockWait` covers the expiry); both readers still return A's doc counts; B's writer adds a doc and commits; the manager refreshes to it. Skip writing it if an existing test already covers the same instance (record which in the commit message).
  - `NrtMirrorSuite` `"publish with userData round-trips in mirror mode"`: the first test's assertions with a mirror reader.
- [ ] **Step 2: Run** `cd ../lucene-aspen && sbt 'testOnly *NrtPublisherSuite *NrtReaderManagerSuite *NrtMirrorSuite -- -z userData'` (and `-z segmentInfos`, `-z "takes write.lock"`). Expected: compile errors.
- [ ] **Step 3: Implement** in `recordOf`: clone with `infos.clone()` before `setUserData`; never mutate the reader's infos.
- [ ] **Step 4: Run** the new tests, then the full `sbt test` of lucene-aspen. Expected: PASS.
- [ ] **Step 5: Update** lucene-aspen `docs/Design.md`: the publisher's user-data function (no format change: user data travels in the `SegmentInfos` bytes), `segmentInfos(reader)`, and that one instance serving readers can take `write.lock`.
- [ ] **Step 6: Commit** in `../lucene-aspen`: `feat: AspenNrtPublisher can add user data to each published point`; then `sbt publishLocal`.

### Task 2: Fork: the `SHARED_STORE` replication type and replica engine selection

**Files:**
- Modify: `indices/replication/common/ReplicationType.java`, `plugins/IndexStorePlugin.java`, `index/store/Store.java:306`, `index/IndexSettings.java:1716-1760`, `cluster/metadata/Metadata.java` (beside `isSegmentReplicationEnabled`), `index/IndexModule.java` (where the store type's factory is resolved), `index/engine/EngineConfig.java:281,590`, `index/engine/EngineConfigFactory.java:334-350`, `index/engine/Engine.java`, `index/engine/EngineBackedIndexer.java:63-65`, `index/shard/IndexShard.java:2259-2270,5286-5293`
- Test: `IndexSettingsTests`, `IndexModuleTests`, `StoreTests`, `EngineConfigFactoryTests`, `EngineConfigTests`, `IndexShardTests`

**Interfaces:**
- Produces (Java, all new API `@ExperimentalApi`):
  - `ReplicationType.SHARED_STORE`.
  - `IndexStorePlugin.DirectoryFactory`: `default boolean isStoreShared(IndexSettings s) { return false; }`; javadoc: every copy of a shard opened through this factory is the same index; implies `isDataRemote`.
  - `Store.isStoreShared()`: `directoryFactory != null && directoryFactory.isStoreShared(indexSettings)`.
  - `IndexSettings.isSharedStore()`: replication type is `SHARED_STORE`. `Metadata.isSharedStoreEnabled(String index)`.
  - Validation when the index module resolves the store factory: `SHARED_STORE` without a shared factory → `IllegalArgumentException("index.replication.type SHARED_STORE requires a store type whose directory factory is shared, not [<type>]")`; a shared factory without `SHARED_STORE` → `IllegalArgumentException("store type [<type>] is shared and requires index.replication.type SHARED_STORE")`; shared but not remote → `IllegalStateException` naming the factory; `SHARED_STORE` with remote store, remote translog, pluggable data format or ingestion source → `IllegalArgumentException` naming the combination.
  - `EngineConfig`: `isReadOnlyReplica` accepted and returned for `isSegRepEnabledOrRemoteNode() || isSharedStore()`. `IndexShard.newEngineConfig`: `isReadOnlyReplica` true for a shared-store copy that is not primary, or is a relocation target before `FINALIZE` (as segment replication).
  - `EngineConfigFactory.checkTranslogProviderSupported`: a plugin provider is allowed with `SHARED_STORE`.
  - `Engine.isReadOnlyReplica()`: default false; `NRTReplicationEngine` true. `EngineBackedIndexer.isReplicaIndexer()` uses it. Callers of `IndexShard.getReplicationEngine()` that only ask "is this a replica engine" switch to it; segment-replication calls (`finalizeReplication`, `updateSegments`) stay NRT-only.
- [ ] **Step 1: Write the failing tests:** `IndexSettingsTests.testSharedStoreReplicationType` (parse, `isSharedStore`, `isSegRepEnabledOrRemoteNode` false); `IndexModuleTests.testSharedStoreRequiresSharedFactory`, `testSharedFactoryRequiresSharedStore`, `testSharedStoreRefusedWithRemoteStore` (exact messages above); `StoreTests.testIsStoreSharedFollowsDirectoryFactory`; `EngineConfigTests.testReadOnlyReplicaAllowedForSharedStore`; `EngineConfigFactoryTests.testPluginTranslogProviderAllowedWithSharedStore`; `IndexShardTests.testSharedStoreReplicaGetsReadOnlyReplicaConfig` (a replica shard of a shared-store index, built with a test factory declaring shared over a test directory, gets `config.isReadOnlyReplica() == true`; a primary false).
- [ ] **Step 2: Run** them (`./gradlew :server:test --tests ...`). Expected: compile failure.
- [ ] **Step 3: Implement** as in Interfaces.
- [ ] **Step 4: Run** the new tests and the touched suites in full, plus spotless/precommit/japicmp. Expected: PASS.
- [ ] **Step 5: Commit** signed off: `Add a SHARED_STORE replication type for stores whose copies share one index` (body: what it means, the store declaration, refused combinations, unchanged for other types).

### Task 3: Fork: shared-store replicas off the write path

**Files:**
- Modify: `action/support/replication/TransportReplicationAction.java:369-373,656-664`, `ReplicationModeAwareProxy.java:72-94`, `action/bulk/TransportShardBulkAction.java:456-472`, `index/seqno/ReplicationTracker.java:288-295,1117-1123,1427,1580-1609`, `index/shard/IndexShard.java:4777-4786,5677,5971-5982`, `action/get/TransportGetAction.java:97`, `TransportMultiGetAction.java:86`, `action/termvectors/TransportTermVectorsAction.java:96`, the stale-op skip in `InternalEngine.java:826`, `IndexingStrategyPlanner.java:186`, `DeletionStrategyPlanner.java:129`, `index/SegmentReplicationPressureService.java:149,270` (opt out), `GlobalCheckpointSyncAction.java:137-141`
- Test: `TransportShardBulkActionTests`, `TransportReplicationActionTests`, `ReplicationModeAwareProxyTests`, `ReplicationTrackerTests`, `IndexShardTests`, `TransportGetActionTests` (or the existing get-routing test), `InternalEngineTests`

**Interfaces:**
- Produces:
  - Replication mode for `isSharedStore()`: bulk → `NO_REPLICATION` under `Durability.REQUEST`, `PRIMARY_TERM_VALIDATION` under `ASYNC`; the base `getReplicationMode` → `NO_REPLICATION`. `TransportReplicationAction` uses `ReplicationModeAwareProxy` for shared store with `remoteIndexSettingsEnabled = true`; the proxy treats a primary relocation target of a shared-store index as any replica (no `FULL_REPLICATION`). `TransportShardRefreshAction` keeps `FULL_REPLICATION` for shared store (a refresh reaches replicas).
  - `ReplicationTracker`: shared-store copies other than the primary and its relocation target are `replicated = false`; only the primary's peer-recovery retention lease is current; the replicated-copies assertion and missing-lease assertions relaxed for shared store; on activating primary mode, missing peer-recovery leases are created (`ensurePeerRecoveryRetentionLeasesExist`) as for remote store.
  - `IndexShard`: `updateGlobalCheckpointOnReplica`'s assertion relaxed for shared store; a primary-term bump on a shared-store replica neither resets the engine nor rolls the translog; `isSearchIdleSupported` false for shared store.
  - Realtime get, mget and term vectors on a shared-store index route to the primary (as segment replication).
  - Stale-op skip (`processButSkipEngine`) applies to shared store as to segment replication.
  - `SegmentReplicationPressureService` and segment-replication stats skip shared store.
- [ ] **Step 1: Write the failing tests:** `TransportShardBulkActionTests.testSharedStoreReplicationMode` (REQUEST → `NO_REPLICATION`, ASYNC → `PRIMARY_TERM_VALIDATION`); `ReplicationModeAwareProxyTests.testSharedStoreRelocationTargetNotFullyReplicated`; `TransportReplicationActionTests.testSharedStoreUsesModeAwareProxy`; `ReplicationTrackerTests.testSharedStoreReplicasAreNotReplicated` (global checkpoint advances with the primary's local checkpoint alone; `markAllocationIdAsInSync` of a shared replica returns at once with its local checkpoint far below); `ReplicationTrackerTests.testSharedStorePromotionCreatesMissingLeases`; `IndexShardTests.testSharedStoreReplicaTermBumpKeepsEngine`; `IndexShardTests.testSharedStoreNotSearchIdle`; `TransportGetActionTests.testRealtimeGetOnSharedStoreRoutesToPrimary`; `TransportShardRefreshActionTests.testSharedStoreRefreshReachesReplicas` (the refresh action's mode is `FULL_REPLICATION` for shared store); `InternalEngineTests.testSharedStoreStaleOpSkipped` (a replayed op already in Lucene above the local checkpoint is skipped, not re-indexed).
- [ ] **Step 2: Run** them. Expected: FAIL.
- [ ] **Step 3: Implement** as in Interfaces; each change keyed on `isSharedStore()` so other types are untouched.
- [ ] **Step 4: Run** the new tests and the touched suites in full, plus spotless/precommit/japicmp. Expected: PASS.
- [ ] **Step 5: Commit** signed off: `Keep shared-store replicas off the write path`.

### Task 4: Fork: copy-free recovery for shared-store copies

**Files:**
- Create: `indices/recovery/SharedStorePeerRecoverySourceHandler.java`
- Modify: `indices/recovery/RecoverySourceHandlerFactory.java:26-47`, `RecoverySourceHandler.java:880-940`, `PeerRecoveryTargetService.java:229-420`, `RecoveryTarget.java:210-263,361-438`, `indices/replication/SegmentReplicationTargetService.java:630-684`, `index/shard/IndexShard.java:3208-3305,3570-3596`
- Test: `SharedStorePeerRecoverySourceHandlerTests` (new), `RecoverySourceHandlerFactoryTests` (or the factory's existing test), `PeerRecoveryTargetServiceTests`, `RecoveryTargetTests`

**Interfaces:**
- Consumes: `IndexSettings.isSharedStore()` (Task 2).
- Produces:
  - `SharedStorePeerRecoverySourceHandler extends RecoverySourceHandler`, chosen by the factory for any shared-store recovery (replica and primary relocation): no phase 1, no phase 2, no retention-lease creation for the target; runs `prepareTargetForTranslog(0)`, `initiateTracking`, `finalizeRecovery` (which, for shared store, sends a forced refresh to a replica target and runs `shard.relocated(...)` for a relocation; Task 5 changes `relocated`).
  - Target: for shared store, `doRecovery` skips local recovery and remote syncs; `getStartRecoveryRequest` sends `Store.MetadataSnapshot.EMPTY` without calling `snapshotStoreMetadata`; `RecoveryTarget.cleanFiles`, `writeFileChunk`, `receiveFileInfo`, `indexTranslogOperations` throw `IllegalStateException("shared-store recovery must not <copy files|send operations>")`; `prepareForTranslogOperations` opens the engine (`openEngineAndSkipTranslogRecovery`) without `createNewHistory` or `associateIndexWithNewTranslog`; `finalizeRecovery` neither flushes nor rolls/trims the translog.
  - The forced-sync request on a shared-store target refreshes the replica engine (`maybeRefreshBlocking`) instead of a replication round; for a primary relocation target it then calls `resetToWriteableEngine` as today.
- [ ] **Step 1: Write the failing tests:** `RecoverySourceHandlerFactoryTests.testSharedStoreChoosesSharedHandler`; `SharedStorePeerRecoverySourceHandlerTests.testRecoverySendsNoFilesNoOps` (a recording `RecoveryTargetHandler` sees `prepareForTranslogOperations(0)` and `finalizeRecovery` and never `receiveFileInfo`, `writeFileChunk`, `cleanFiles`, `indexTranslogOperations`); `RecoveryTargetTests.testSharedStoreRefusesCleanFiles` (exact message); `PeerRecoveryTargetServiceTests.testSharedStoreStartRequestDoesNotLockStore` (a store whose directory fails any `obtainLock(write.lock)` and any `deleteFile`: building the start request succeeds with an empty snapshot); `IndexShardTests.testSharedStoreReplicaRecoveryWritesNothing` (recover a replica over a directory wrapper that fails any delete, rename, `createOutput` or `write.lock`: recovery completes, replica started).
- [ ] **Step 2: Run** them. Expected: FAIL.
- [ ] **Step 3: Implement** as in Interfaces.
- [ ] **Step 4: Run** the new tests and the recovery and segment-replication suites in full, plus spotless/precommit/japicmp. Expected: PASS.
- [ ] **Step 5: Commit** signed off: `Recover shared-store copies without copying files or replaying operations`.

### Task 5: Fork: promotion and relocation handoff for shared stores

**Files:**
- Modify: `index/shard/IndexShard.java:930-1000` (promotion), `1132-1229` (`relocated`), `6186-6397` (`resetEngineToGlobalCheckpoint`)
- Test: `IndexShardTests`

**Interfaces:**
- Consumes: Tasks 2-4.
- Produces:
  - Promotion of a shared-store replica takes the segment-replication branch (`resetEngineToGlobalCheckpoint`), which for shared store: skips `sync()` and `flush()` of the replica engine; reads the global checkpoint through the translog provider; relaxes the last-known-equals-last-synced assertion; `recoverUpto = Long.MAX_VALUE`; does not call `updateReplicationCheckpoint` or publish a segment-replication checkpoint.
  - `relocated(...)` for shared store, after the drains and before `performSegRep`: flush, then swap the engine for a `ReadOnlyEngine` (`obtainLock = false`), closing the `IndexWriter` (releasing `write.lock`). On abort after that swap: reopen a writeable engine (`resetEngineToGlobalCheckpoint` path); if that fails, `failShard` with the cause.
- [ ] **Step 1: Write the failing tests** in `IndexShardTests`, with a test shared-store factory whose two shards (primary and replica, or source and target) open directories over one shared test index with an exclusive cross-directory `write.lock` (an in-JVM lock map keyed by path) and a plugin-style translog provider over a shared translog path, enough for these tests:
  - `testSharedStorePromotionDoesNotCommitOnReplica`: the replica's directory records writes; promotion's reset does no write to the directory before the new engine holds `write.lock`; the promoted primary has every op the old primary acknowledged.
  - `testSharedStoreRelocationReleasesLockBeforeTargetTakesIt`: the lock map records the order: source release precedes target obtain; the target never waits.
  - `testSharedStoreRelocationAbortReopensWriter`: handoff fails after the source's swap; the source holds `write.lock` again and indexes.
- [ ] **Step 2: Run** them. Expected: FAIL.
- [ ] **Step 3: Implement** as in Interfaces.
- [ ] **Step 4: Run** the new tests and `IndexShardTests` in full, plus spotless/precommit/japicmp. Expected: PASS.
- [ ] **Step 5: Commit** signed off: `Promote and hand off shared-store shards without a second writer`.

### Task 6: Fork: no local disk size for remote-data shards; publish

**Files:**
- Modify: the path from `Store` stats to `ClusterInfo.getShardSize` (start at `index/store/Store.java` `stats` and `cluster/InternalClusterInfoService.java:387-404`)
- Test: `DiskThresholdDeciderTests` or `InternalClusterInfoServiceTests`, `StoreTests`

**Interfaces:**
- Produces: a shard whose `Store.isDataRemote()` is true reports 0 bytes as its local size to cluster info (so `DiskThresholdDecider` charges a relocation target nothing); its full size stays visible in index stats. Node-level watermark checks unchanged.
- [ ] **Step 1: Write the failing tests:** `StoreTests.testRemoteDataStoreReportsNoLocalSize` (or the cluster-info level equivalent, depending on where the size is taken); `DiskThresholdDeciderTests.testRemoteDataShardNotChargedToTarget` (a node with headroom below the shard's full size but above the low watermark accepts a relocating remote-data shard).
- [ ] **Step 2: Run** them. Expected: FAIL.
- [ ] **Step 3: Implement** at the narrowest point that feeds `ClusterInfo` shard sizes; index stats keep the full size.
- [ ] **Step 4: Run** the new tests and the allocation suites in full, plus spotless/precommit/japicmp. Expected: PASS.
- [ ] **Step 5: Commit** signed off: `Do not charge local disk for shards whose data is remote`.
- [ ] **Step 6: Run** the whole `./gradlew :server:test` under JDK 21. Expected: PASS (or only failures that also fail on the branch before Task 2: record them).
- [ ] **Step 7: Publish** `JAVA_HOME=<JDK 21> ./gradlew publishToMavenLocal localDistro` in `../OpenSearch`.
- [ ] **Step 8: Update** this project's `docs/Design.md` "OpenSearch fork" section: the shared-store mode and the disk change (implemented). Commit here: `docs: the fork's shared-store mode`.

### Task 7: Plugin: Aspen indices select `SHARED_STORE`; replicas allowed

**Files:**
- Modify: `src/main/scala/io/github/aspen_ddp/lucene/opensearch/AspenStoreSettings.scala`, `AspenEnginePlugin.scala:155-220`, `AspenDirectoryFactory.scala`
- Test: `AspenStoreSettingsSuite`, `AspenEnginePluginSuite`, `AspenDirectoryFactorySuite`

**Interfaces:**
- Produces: `AspenStoreSettings.provider` also returns `index.replication.type: SHARED_STORE` when enabled and the request names no replication type; it refuses an enabled request naming another type (`IllegalArgumentException("index.aspen.enabled requires index.replication.type = SHARED_STORE (or unset), not <type>")`). `check` refuses enabled with another type (the Global Constraints' reindex message) and `SHARED_STORE` without enabled. `AspenDirectoryFactory.isStoreShared` = true. The replicas and auto-expand refusals and their messages are removed.
- [ ] **Step 1: Write the failing tests:** provider adds both settings when enabled; refuses an explicit `DOCUMENT` with the message; `check` refuses (enabled, `DOCUMENT`) with the reindex message; an index with `number_of_replicas: 2` and one with `auto_expand_replicas: 0-all` are accepted by the setting's validator; `isStoreShared` true. Verify the order against the cluster default replication setting (`cluster.indices.replication.strategy: SEGMENT`): an Aspen index still gets `SHARED_STORE` (test through `TestCluster` with that cluster setting, in `AspenClusterSuite`).
- [ ] **Step 2: Run** `sbt 'testOnly *AspenStoreSettingsSuite *AspenEnginePluginSuite *AspenDirectoryFactorySuite'`. Expected: FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** them and `sbt test`. Expected: PASS (existing suites use 0 replicas; primaries still run `InternalEngine` until Task 8).
- [ ] **Step 5: Commit** `feat: Aspen indices use the SHARED_STORE replication type; replicas allowed`.

### Task 8: Plugin: the primary publishes each refresh

**Files:**
- Create: `CheckpointUserData.scala`, `AspenPrimaryEngine.scala`, `AspenEngineFactory.scala`
- Modify: `AspenEnginePlugin.scala` (`getEngineFactory`)
- Test: `AspenPrimaryEngineSuite` (uses `EngineFixture`)

**Interfaces:**
- Consumes: Task 1's `AspenNrtPublisher(writer, directory, Some(f))`, `AspenNrtReaderManager.segmentInfos`.
- Produces:
  - `object CheckpointUserData { val PrimaryTermKey = "aspen.primary_term"; def encode(localCheckpoint: Long, primaryTerm: Long): java.util.Map[String, String]; final case class Decoded(localCheckpoint: Long, maxSeqNo: Long, primaryTerm: Option[Long]); def decode(userData: java.util.Map[String, String]): Decoded }`. `encode` sets `MAX_SEQ_NO` and `LOCAL_CHECKPOINT_KEY` to `localCheckpoint` and `PrimaryTermKey`. `decode` reads a commit's user data too (no term key → `None`).
  - `final class AspenPrimaryEngine(config: EngineConfig) extends InternalEngine(config)`: creates the publisher after `super`, registers an internal refresh listener (capture processed checkpoint in `beforeRefresh`; `publish()` in `afterRefresh(true)` with `encode(captured, config.getPrimaryTermSupplier.getAsLong)`); `WriterFenced` → `failEngine`; other exceptions → warn log; publisher closed in `closeNoLock`. `def releaseForHandoff(): Unit` closes the publisher first (used when the fork swaps the engine on relocation; a `WriterFenced` after it is ignored).
  - `final class AspenEngineFactory extends EngineFactory`: `if config.isReadOnlyReplica then AspenReplicaEngine(config) else AspenPrimaryEngine(config)`; refuses (`IllegalArgumentException`, the reindex message) when the index is not `SHARED_STORE`. `AspenEnginePlugin.getEngineFactory` returns it for enabled indices. (`AspenReplicaEngine` comes in Task 9; until then the factory throws `UnsupportedOperationException` for replicas.)
- [ ] **Step 1: Write the failing tests** in `AspenPrimaryEngineSuite`:
  - `"each refresh publishes a checkpoint carrying the refreshed local checkpoint and term"`: index 3 docs, refresh; an `AspenNrtReaderManager` on a second directory over the index shows 3 docs and `decode(...)` gives `localCheckpoint = 2`, `primaryTerm = Some(term)`.
  - `"deletes and updates reach the published point"`: update doc 1, delete doc 2, refresh; the second directory's manager shows doc 1's new version and no doc 2.
  - `"a publish failure other than WriterFenced leaves the refresh successful"`: a directory wrapper failing the checkpoint publish once (or a user-data function throwing once); refresh succeeds; next refresh publishes.
  - `"WriterFenced on publish fails the engine"`: another directory takes `write.lock` after the first's lease is stopped and expires; next refresh fails the engine (`isClosed` / failure recorded).
  - `CheckpointUserData` round trip, and decode of a commit's user data.
- [ ] **Step 2: Run** `sbt 'testOnly *AspenPrimaryEngineSuite'`. Expected: compile error.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** it, then `sbt test`. Expected: PASS (existing engine and cluster suites now run `AspenPrimaryEngine`).
- [ ] **Step 5: Update** `docs/Design.md`: the primary's publishing (in the copy-free replicas section, still planned as a whole until Task 12). Commit `feat: the primary engine publishes each refresh to Aspen`.

### Task 9: Plugin: the replica engine

**Files:**
- Create: `AspenReplicaEngine.scala`
- Modify: `AspenEngineFactory.scala`
- Test: `AspenReplicaEngineSuite`

**Interfaces:**
- Consumes: Task 8's `CheckpointUserData.decode`, Task 1's manager and helper, Task 2's `Engine.isReadOnlyReplica()`.
- Produces: `final class AspenReplicaEngine(config: EngineConfig) extends Engine(config)`: `isReadOnlyReplica = true`; an `AspenNrtReaderManager` on the store's `AspenDirectory` (found as `AspenTranslogProvider` finds it); readers wrapped with `OpenSearchDirectoryReader.wrap` and the soft-deletes wrapper as `ReadOnlyEngine` wraps them; `refreshNeeded = true`; `refresh`/`maybeRefresh` → the manager's blocking/non-blocking refresh, then fast-forward a `LocalCheckpointTracker`'s processed checkpoint to `decode(...).localCheckpoint` (never backwards); internal refresh listeners wired; `translogManager` a `NoOpTranslogManager`; `flush`, `forceMerge`, `writeIndexingBuffer`, `fillSeqNoGaps` no-ops; `index`/`delete`/`noOp` throw `UnsupportedOperationException("a shared-store replica receives no operations")`; `getLastSyncedGlobalCheckpoint` from the translog provider's read-only read at open and each refresh; `acquireLastIndexCommit`/`acquireSafeIndexCommit` the newest commit, read-only; close closes the manager only.
- [ ] **Step 1: Write the failing tests** in `AspenReplicaEngineSuite` (primary `AspenPrimaryEngine` on directory A, replica engine on directory B over the same index):
  - `"the replica shows each refreshed point of the primary"`: index, primary refresh, replica `refresh("test")`, search count matches, three rounds; processed checkpoint follows.
  - `"the replica sees updates and deletes"`.
  - `"the replica sees a primary commit, then a newer checkpoint"`.
  - `"closing the replica leaves the index unchanged"`: Aspen file table listing (names and file ids) identical before open and after close; no `write.lock` taken by B (B's directory never obtains it: wrapper assertion).
  - `"operations on the replica are refused"` (the exact message).
  - `"the replica keeps its reader when the primary stops"`: primary's lease stopped; replica refresh succeeds or keeps the reader, searches succeed.
- [ ] **Step 2: Run** `sbt 'testOnly *AspenReplicaEngineSuite'`. Expected: compile error.
- [ ] **Step 3: Implement**, and have `AspenEngineFactory` create it for replicas.
- [ ] **Step 4: Run** it, then `sbt test`. Expected: PASS.
- [ ] **Step 5: Commit** `feat: a read-only replica engine over AspenNrtReaderManager`.

### Task 10: Plugin cluster: replicas serve searches

**Files:**
- Create: `src/test/scala/io/github/aspen_ddp/lucene/opensearch/AspenReplicaClusterSuite.scala`
- Modify: `TestCluster.scala` only if a helper is missing (e.g. `searchCount(index, preference)`)

**Interfaces:**
- Consumes: Tasks 6-9; `TestCluster` (`waitForGreen`, `crashNode`, `stopNode`, `startNode`, `addNode`, `nodeOf`, `shardPaths`).

- [ ] **Step 1: Write the tests** (three data nodes, 3 s leases, `refresh_interval: 1s`):
  - `"an index with replicas goes green and every replica sees each refresh"`: `number_of_replicas: 2`; index 100 docs; for 2 s rounds, `preference=_replica` and `_primary` counts converge within 2 s of the primary's refresh; no `index` or `translog` directory under any node's shard paths.
  - `"a refresh=true write is visible on the primary at once and on replicas within two refresh intervals"`.
  - `"a realtime get on a replica's node returns a just-indexed document"` (routed to the primary).
  - `"a replica node restart recovers the replica without writing"` (Review Focus 1): stop and start, then crash and start, the replica's node; green again; the shard's Aspen file table unchanged across the replica's recovery (compare listings with no indexing in between).
  - `"replica searches keep succeeding through a force merge"` (Review Focus 2): concurrent searcher thread on `_replica` while the primary indexes and `_forcemerge?max_num_segments=1`; zero search failures; final counts equal.
  - `"deleting an index with replicas deletes its Aspen indexes"` (Review Focus 4).
  - `"auto_expand_replicas 0-all adds a replica on a new node"` (Review Focus 5): `addNode()`, green, the new node holds a started replica.
  - `"a non-Aspen index with replicas behaves as before"` (document replication, files on disk).
- [ ] **Step 2: Run** `sbt 'testOnly *AspenReplicaClusterSuite'`. Expected: PASS (if not, fix the owning task's code and add the missing unit test there).
- [ ] **Step 3: Commit** `test: replicas of Aspen indices serve searches on an in-process cluster`.

### Task 11: Plugin cluster: promotion after a primary crash

**Files:**
- Create: `src/test/scala/io/github/aspen_ddp/lucene/opensearch/AspenPromotionSuite.scala`

- [ ] **Step 1: Write the tests** (three data nodes, one not cluster manager holding the primary, 3 s leases):
  - `"a replica is promoted after the primary's node crashes, with every acknowledged write"`: `Durability.REQUEST`, indexing threads record acknowledged ids; `crashNode(primaryNode)`; a replica becomes primary (routing table), the index goes yellow then green after the node returns; every acknowledged id found by get on the new primary; indexing continues; the remaining replica follows the new primary (count converges).
  - `"searches on surviving replicas keep succeeding while the old primary's lease runs out"` (Review Focus 3): searcher thread on `_replica` from before the crash until promotion: zero failures.
  - `"no failed allocation across the promotion"`: the routing table never shows a failed allocation for the index (as `AspenRestartSuite` checks).
- [ ] **Step 2: Run** `sbt 'testOnly *AspenPromotionSuite'`. Expected: PASS.
- [ ] **Step 3: Commit** `test: promotion of an Aspen replica after its primary crashes`.

### Task 12: Plugin cluster: relocation and draining; remove the refusal

**Files:**
- Delete: `src/main/scala/io/github/aspen_ddp/lucene/opensearch/AspenRelocationDecider.scala`
- Modify: `AspenEnginePlugin.scala` (no `createAllocationDeciders`)
- Replace: `src/test/scala/io/github/aspen_ddp/lucene/opensearch/AspenRelocationSuite.scala`
- Modify: `docs/Design.md` (replace "Relocation refused"; mark copy-free replicas, promotion and relocation implemented)

- [ ] **Step 1: Rewrite the tests:**
  - `"moving a primary under indexing loses no acknowledged write and the target never waits for write.lock"`: reroute `move` of the primary; indexing threads; every acknowledged id present after; the target's `obtainLock` (wrapper in `TestAspenPlugin`) took under 1 s.
  - `"moving a replica copies nothing"`: Aspen file table unchanged by the move (no indexing during it).
  - `"an exclude filter drains a node of its Aspen shards"`: `cluster.routing.allocation.exclude._name`; the node ends with none; green.
- [ ] **Step 2: Run** `sbt 'testOnly *AspenRelocationSuite'`. Expected: FAIL (the decider refuses).
- [ ] **Step 3: Delete** the decider and its registration.
- [ ] **Step 4: Run** it, then `sbt test`. Expected: PASS.
- [ ] **Step 5: Update** `docs/Design.md`: replicas, promotion and relocation implemented (engines, polling, lag, the fork's mode, refresh semantics, failure modes, trade-offs: one listing and one object read per replica shard per refresh interval; failover still waits for the lease until item 2); remove the "Relocation refused" part and `AspenRelocationDecider`. Commit `feat: Aspen shards relocate as a copy-free handoff`.

### Task 13: Operator documentation, a real Aspen system, packaging

**Files:**
- Modify: `README.md`, `docs/Design.md`, `Todo.txt`, `scripts/check-plugin-aspen.sh`

- [ ] **Step 1: Write** README's "How this differs from OpenSearch's replication model" section after the status (the spec's table rows: copies of the data; `number_of_replicas`; write acknowledged; how a replica catches up; when a refresh=true write is visible on replicas; losing nodes; moving a shard; disk watermarks; backups) and the one-sentence guidance (size replicas for search load and failover, not durability; protect data with Aspen's redundancy and snapshots). Update the status paragraph (replicas and relocation implemented). Say "copy-free shards", never "route B".
- [ ] **Step 2: Write** Design.md's "A different replication model" section beside "Route B: copy-free shards": each difference, why Aspen allows it, where OpenSearch's behaviour still applies (allocation, awareness, same-shard rule, snapshots, cluster health colours). Update the Status line and the route B table rows (replicas, promotion).
- [ ] **Step 3: Update** `Todo.txt`: remove item 1, renumber, keep item 2's promotion sentence pointing at the shared-store promotion; note in the lucene-aspen needs that item 1's was done without a format change.
- [ ] **Step 4: Extend** `scripts/check-plugin-aspen.sh` to start two nodes, create the index with `number_of_replicas: 1`, and search with `preference=_primary` and `_replica`, requiring equal counts after a refresh wait.
- [ ] **Step 5: Run** `sbt pluginZip`, `scripts/check-plugin-loads.sh ../OpenSearch`, `scripts/check-plugin-aspen.sh ../OpenSearch ../aspen`. Expected: all pass, no `Denied` in the logs.
- [ ] **Step 6: Run** `sbt test`. Expected: PASS.
- [ ] **Step 7: Commit** `docs: how copy-free shards differ from OpenSearch's replication model`.
