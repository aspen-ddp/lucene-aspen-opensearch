# OpenSearch store plugin Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Give every shard of an `index.aspen.enabled` index an `AspenDirectory` on a running OpenSearch cluster: created at first allocation, reopened on node restart, deleted with the index, relocation refused.

**Architecture:** Two library-side changes first (lucene-aspen: a lock-wait option and a shared lease timer; the OpenSearch fork: a "data is remote" extension point on `DirectoryFactory`), each published locally. Then the plugin: node settings and one `AspenClient` per node, an `IndexSettingProvider` setting `index.store.type: aspen`, an `AspenDirectoryFactory`, an allocation decider refusing relocation, and a cluster-manager deletion service backed by a `Metadata.Custom`. End-to-end tests run a few `MockNode`s in one JVM over the in-memory Aspen system.

**Tech Stack:** Scala 3.7.3, sbt, ScalaTest 3.2.18; OpenSearch fork 3.11.0-SNAPSHOT (Java 21, Gradle); Lucene 10.6.1; lucene-aspen 0.1-SNAPSHOT; Aspen 0.6-SNAPSHOT.

**Spec:** `docs/superpowers/specs/2026-12-13-store-plugin-design.md`

## Global Constraints

- Plugin code under `io.github.aspen_ddp.lucene.opensearch`; never under `io.github.aspen_ddp.aspen`. Scala 3 quiet syntax, indented if/then/else.
- lucene-aspen changes are general library features (nothing OpenSearch-specific, in code or docs), with its tests and its `docs/Design.md`; then `sbt publishLocal` in `../lucene-aspen`.
- OpenSearch changes go on `../OpenSearch` branch `lucene-on-aspen` only: general extension points, unchanged behaviour for indices that do not use them, spotless, javadoc, `@ExperimentalApi` on new API, tests in OpenSearch's own suites, commits signed off (`git commit -s`) as the branch's existing commits are. Then `JAVA_HOME=<JDK 21 with javac> ./gradlew publishToMavenLocal localDistro`.
- Crash-only: nothing may depend on a clean close; a shard never needs a local file holding shard data to recover.
- Aspen index name for a shard: `opensearch/<index UUID>/<shard number>`.
- Store type name: `aspen`. Enabling setting stays `index.aspen.enabled` (IndexScope, Final, default false).
- `lockWait` set by the plugin: `leaseExpiry + leaseRenewInterval`. `DirectoryOptions.holder`: the node id.
- Relocation refusal message: `shards of index.aspen.enabled indices cannot be relocated yet`.
- `docs/Design.md` is updated in the same task as the behaviour it describes (`CLAUDE.md`).
- Rerun `sbt pluginZip` and `scripts/check-plugin-loads.sh ../OpenSearch` after any dependency change (Task 10 does it last).

## Review Focus

1. A shard's node restarts within `leaseExpiry` of a crash: the shard must come back by itself, without `reroute?retry_failed` (Task 8 pins it).
2. An index deleted while one of its shards is unassigned, or while the cluster manager fails over: its Aspen indexes are still deleted (Task 9 pins both).
3. A node without `aspen.client.config` gets an Aspen shard: the shard fails with a message naming the setting, never a NullPointerException or a hang (Task 5 pins it).
4. An operator exclude filter or `_cluster/reroute` move on an Aspen shard: the shard stays put and `allocation/explain` gives the refusal message (Task 7 pins it).
5. A request setting `index.store.type` explicitly (to `aspen` without the flag, or to `fs` with the flag): refused with both settings named (Task 4 pins it).

---

## File Structure

lucene-aspen (`../lucene-aspen`):
- Modify `src/main/scala/io/github/aspen_ddp/lucene/DirectoryOptions.scala`: `lockWait` field.
- Modify `src/main/scala/io/github/aspen_ddp/lucene/AspenDirectory.scala`: `obtainLock` waits.
- Modify `src/main/scala/io/github/aspen_ddp/lucene/impl/LeaseManager.scala`: shared timer.
- Test `src/test/scala/io/github/aspen_ddp/lucene/AspenDirectorySuite.scala`, `src/test/scala/io/github/aspen_ddp/lucene/impl/LeaseManagerSuite.scala` (create if absent; else the suite holding lease tests).
- Modify `docs/Design.md`.

OpenSearch (`../OpenSearch`):
- Modify `server/src/main/java/org/opensearch/plugins/IndexStorePlugin.java`, `server/src/main/java/org/opensearch/index/store/Store.java`, `server/src/main/java/org/opensearch/index/shard/IndexShard.java`.
- Test `server/src/test/java/org/opensearch/index/store/StoreTests.java`, `server/src/test/java/org/opensearch/index/shard/IndexShardTests.java`, `server/src/test/java/org/opensearch/gateway/` (the helper's existing test if one exists, else a new `TransportNodesGatewayStartedShardHelperTests.java`).

This project (`src/main/scala/io/github/aspen_ddp/lucene/opensearch/`):
- `AspenNodeSettings.scala`: node settings and their parsing.
- `AspenNode.scala`: the node's client, options and index config, created in `createComponents`.
- `AspenStoreSettings.scala`: the `IndexSettingProvider` and the store-type validation.
- `AspenDirectoryFactory.scala`: the `DirectoryFactory`.
- `AspenRelocationDecider.scala`: the `AllocationDecider`.
- `AspenDeletions.scala`: the `Metadata.Custom`.
- `AspenIndexCleaner.scala`: the cluster-manager deletion service.
- Modify `AspenEnginePlugin.scala` (now also `IndexStorePlugin`, `ClusterPlugin`), `src/main/resources/plugin-security.policy`.
- Tests in `src/test/scala/io/github/aspen_ddp/lucene/opensearch/`: `AspenNodeSettingsSuite`, `AspenStoreSettingsSuite`, `AspenDirectoryFactorySuite`, `TestCluster.scala` (harness), `TestAspenPlugin.scala`, `AspenClusterSuite` (create/index/search), `AspenRestartSuite`, `AspenRelocationSuite`, `AspenDeletionSuite`.

---

### Task 1: lucene-aspen: `lockWait` on `obtainLock`

**Files:**
- Modify: `../lucene-aspen/src/main/scala/io/github/aspen_ddp/lucene/DirectoryOptions.scala`
- Modify: `../lucene-aspen/src/main/scala/io/github/aspen_ddp/lucene/AspenDirectory.scala:126-171`
- Test: `../lucene-aspen/src/test/scala/io/github/aspen_ddp/lucene/AspenDirectorySuite.scala`
- Modify: `../lucene-aspen/docs/Design.md` (the writer fence / locks section)

**Interfaces:**
- Produces: `DirectoryOptions(..., lockWait: FiniteDuration = Duration.Zero)`, `require(lockWait >= Duration.Zero)`. `AspenDirectory.obtainLock(name)` retries a `LockObtainFailedException` caused by another instance holding the fence, with backoff (start 100 ms, double, cap 1 s), until `lockWait` has passed since the call began; then throws the last `LockObtainFailedException`. Not retried: "already held by this directory", "this instance's lease is lost", `AlreadyClosedException`, other `IOException`s.

- [ ] **Step 1: Write the failing tests** in `AspenDirectorySuite`, following its `atest` style and its two-instance setup (see the existing test "obtainLock(write.lock) twice from two instances fails LockObtainFailedException"):
  - `"obtainLock with lockWait takes write.lock once a crashed holder's lease expires"`: instance A (leaseRenewInterval 50 ms, leaseExpiry 500 ms) takes `write.lock`, then `stopLeaseRenewal()` without closing. Instance B with `lockWait = 2.seconds` calls `obtainLock`; assert it succeeds, and that elapsed time ≥ 400 ms.
  - `"obtainLock with lockWait fails after lockWait while the holder renews"`: A holds and keeps renewing; B with `lockWait = 300.millis` fails `LockObtainFailedException`, elapsed ≥ 300 ms and < 3 s.
  - `"obtainLock with zero lockWait still fails at once"`: same as the existing two-instance test, elapsed < the leaseExpiry.
  - `"obtainLock with lockWait does not wait on a lock this directory holds"`: second `obtainLock` on the same instance fails at once.
- [ ] **Step 2: Run** `cd ../lucene-aspen && sbt 'testOnly *AspenDirectorySuite -- -z lockWait'`. Expected: compile error (no `lockWait`).
- [ ] **Step 3: Implement** the field and the retry loop in `obtainLock`, around the `Fence.obtain` await (the `heldNames` reservation stays held across retries, and is freed on final failure as now). Distinguish "held by another" by a dedicated subclass or flag, not by message text: add `private[lucene] final class LockHeldElsewhere(msg: String) extends LockObtainFailedException(msg)` in `Errors.scala` and throw it from `Fence.obtain`'s `!allowed` branch.
- [ ] **Step 4: Run** the four tests and the whole `AspenDirectorySuite`. Expected: PASS.
- [ ] **Step 5: Update** lucene-aspen's `docs/Design.md` (the lock section: `lockWait`, default zero, what it retries and what it does not).
- [ ] **Step 6: Commit** in `../lucene-aspen`: `feat: DirectoryOptions.lockWait: obtainLock waits out a lock held under another instance's lease`.

### Task 2: lucene-aspen: lease renewal on one shared timer

**Files:**
- Modify: `../lucene-aspen/src/main/scala/io/github/aspen_ddp/lucene/impl/LeaseManager.scala:61,85-145`
- Test: the suite with `LeaseManager` tests (find with `grep -rl LeaseManager ../lucene-aspen/src/test`)
- Modify: `../lucene-aspen/docs/Design.md` (leases section)

**Interfaces:**
- Produces: no API change. `LeaseManager` schedules on a private static `ScheduledExecutorService` (one daemon thread, named `lucene-aspen-lease-renewal`), holding its `ScheduledFuture`; `stopRenewing()` cancels it. The `renewing` guard stays.

- [ ] **Step 1: Write the failing test** `"leases of many directories renew on one shared thread"`: open 50 directories on one index (leaseRenewInterval 50 ms), wait 300 ms, assert every lease's stored expiry advanced, and that live threads named `lease-renewal-*` number 0 and `lucene-aspen-lease-renewal` number 1 (`Thread.getAllStackTraces.keySet`). Then close all and assert their leases are gone.
- [ ] **Step 2: Run** it. Expected: FAIL (50 `lease-renewal-*` threads).
- [ ] **Step 3: Implement** the shared timer (mirror `Reclaimer.timer`).
- [ ] **Step 4: Run** the new test and the full `sbt test` of lucene-aspen. Expected: PASS.
- [ ] **Step 5: Update** lucene-aspen `docs/Design.md`: leases renew on one shared timer per process.
- [ ] **Step 6: Commit** `refactor: lease renewal runs on one shared timer`, then `sbt publishLocal` in `../lucene-aspen`.
- [ ] **Step 7: Correct** this project's `Todo.txt` item 1 "Needs from lucene-aspen" paragraph to say what was done (lockWait; shared lease timer; the reclaimer was already shared). Commit here: `docs: Todo item 1's lucene-aspen needs, as done`.

### Task 3: OpenSearch fork: `DirectoryFactory.isDataRemote`

**Files:**
- Modify: `../OpenSearch/server/src/main/java/org/opensearch/plugins/IndexStorePlugin.java` (`DirectoryFactory`)
- Modify: `../OpenSearch/server/src/main/java/org/opensearch/index/store/Store.java:194-290`
- Modify: `../OpenSearch/server/src/main/java/org/opensearch/index/shard/IndexShard.java:587,865,5180-5212`
- Test: `StoreTests.java`, `IndexShardTests.java`, the gateway helper's test

**Interfaces:**
- Produces (Java): in `IndexStorePlugin.DirectoryFactory`, `@ExperimentalApi default boolean isDataRemote(IndexSettings indexSettings) { return false; }` with javadoc: true when the directories it creates keep the shard's data off the node's local disk, so OpenSearch does not look for local index files to validate a copy. `Store.isDataRemote()`: `directoryFactory != null && directoryFactory.isDataRemote(indexSettings)`. `IndexShard.persistMetadata` takes a `boolean dataRemote` (from `store.isDataRemote()`); location is `REMOTE` if the searchable-snapshot setting exists or `dataRemote`.

- [ ] **Step 1: Write the failing tests** (JUnit, OpenSearch style):
  - `StoreTests.testIsDataRemoteFollowsDirectoryFactory`: a `Store` built with a factory overriding `isDataRemote` → true; with `FsDirectoryFactory` → false; with a null factory → false.
  - `IndexShardTests.testShardStateIsRemoteWhenDirectoryFactoryIsDataRemote`: a shard created with such a factory writes `ShardStateMetadata` whose `indexDataLocation == REMOTE` (read back with `ShardStateMetadata.FORMAT.loadLatestState`); the default factory writes `LOCAL`.
  - Gateway helper test `testRemoteDataLocationSkipsLocalIndexCheck`: shard state `REMOTE` on disk with no Lucene files under the shard path → the helper returns the allocation id with no store exception. (If the existing tests already cover `REMOTE` via searchable snapshots, note that and skip this one.)
- [ ] **Step 2: Run** `./gradlew :server:test --tests '*StoreTests.testIsDataRemote*' --tests '*IndexShardTests.testShardStateIsRemote*'`. Expected: compile failure.
- [ ] **Step 3: Implement** as in Interfaces. Pass `store.isDataRemote()` at both `persistMetadata` call sites.
- [ ] **Step 4: Run** the new tests, then `./gradlew :server:spotlessApply :server:precommit :server:japicmp` and the touched suites in full. Expected: PASS, no API break.
- [ ] **Step 5: Commit** on `lucene-on-aspen`, signed off: `Let a DirectoryFactory declare its data remote`, body explaining the gateway's local check, the searchable-snapshot precedent, unchanged default. Trailer `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.
- [ ] **Step 6: Publish** `JAVA_HOME=<JDK 21> ./gradlew publishToMavenLocal localDistro` in `../OpenSearch`.
- [ ] **Step 7: Update** this project's `docs/Design.md` "OpenSearch fork" section: the data-location extension point (implemented). Commit here.

### Task 4: Plugin: store type selection and validation

**Files:**
- Create: `src/main/scala/io/github/aspen_ddp/lucene/opensearch/AspenStoreSettings.scala`
- Modify: `src/main/scala/io/github/aspen_ddp/lucene/opensearch/AspenEnginePlugin.scala`
- Test: `src/test/scala/io/github/aspen_ddp/lucene/opensearch/AspenStoreSettingsSuite.scala`

**Interfaces:**
- Produces: `object AspenStoreSettings { val StoreType = "aspen"; val provider: IndexSettingProvider; def check(settings: Settings): Unit; val EnabledWithOtherStoreMessage, StoreWithoutEnabledMessage: String }`. `provider.getAdditionalIndexSettings(name, isDataStream, s)` returns `index.store.type: aspen` iff `index.aspen.enabled` is true in `s` and `index.store.type` is absent from `s`; else `Settings.EMPTY`. `check` throws `IllegalArgumentException` for enabled with a store type other than `aspen` (message: `index.aspen.enabled requires index.store.type = aspen (or unset), not <type>`) and for `aspen` without enabled (`index.store.type = aspen requires index.aspen.enabled = true`). `AspenEnginePlugin.getAdditionalIndexSettingProviders` returns `provider`; `onIndexModule` calls `check(indexModule.getSettings)` (it sees final settings, provider value included, as the resize check does).

- [ ] **Step 1: Write the failing tests**: provider adds the type when enabled and absent; adds nothing when disabled, or when a type is given; `check` accepts (enabled, aspen) and (disabled, unset) and (disabled, fs); refuses (enabled, fs) and (disabled, aspen) with the exact messages. One test through `onIndexModule` with an `IndexModule` built as `AspenEnginePluginSuite` builds one (follow that suite).
- [ ] **Step 2: Run** `sbt 'testOnly *AspenStoreSettingsSuite'`. Expected: compile error.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** it and `sbt 'testOnly *AspenEnginePluginSuite'`. Expected: PASS.
- [ ] **Step 5: Commit** `feat: index.aspen.enabled selects index.store.type aspen`.

### Task 5: Plugin: node settings, the node's client, and `AspenDirectoryFactory`

**Files:**
- Create: `AspenNodeSettings.scala`, `AspenNode.scala`, `AspenDirectoryFactory.scala`
- Modify: `AspenEnginePlugin.scala` (`IndexStorePlugin`, `getSettings`, `createComponents`, `close`, `getDirectoryFactories`)
- Test: `AspenNodeSettingsSuite.scala`, `AspenDirectoryFactorySuite.scala` (extends `AspenOpenSearchSuite`)

**Interfaces:**
- Produces:
  - `object AspenNodeSettings`: `ClientConfig: Setting[String]` (`aspen.client.config`, default `""`), `MetadataAllocator`, `ContentAllocator: Setting[String]` (`aspen.index.metadata_allocator`, `aspen.index.content_allocator`, default `""`), `ChunkSize: Setting[ByteSizeValue]` (`aspen.index.chunk_size`, default 8mb); all `NodeScope`. `def parseAllocator(key: String, value: String): ObjectAllocatorId` accepting `pool:<uuid>` / `group:<uuid>`, else `IllegalArgumentException` naming the key. `def all: Seq[Setting[?]]`.
  - `final class AspenNode(val client: AspenClient, val config: IndexConfig, val options: DirectoryOptions)(using ExecutionContext)`.
  - In `AspenEnginePlugin`: `protected def newAspenNode(settings: Settings, environment: Environment, nodeId: String): Option[AspenNode]` — `None` when `aspen.client.config` is empty; otherwise opens the client with Aspen's `ClientSession.open(path, None)` + `ClientSession.createAspenClient(session)` (path resolved against `environment.configDir()`), builds `IndexConfig` from the allocator settings, and `DirectoryOptions(holder = nodeId, lockWait = leaseExpiry + leaseRenewInterval)` from defaults. Called once in `createComponents`; held in a field `aspenNode: Option[AspenNode]`. `close()` closes the client best-effort.
  - `final class AspenDirectoryFactory(node: () => Option[AspenNode]) extends IndexStorePlugin.DirectoryFactory`: `newDirectory(indexSettings, shardPath)`: `AspenDirectoryFactory.indexName(indexSettings.getUUID, shardPath.getShardId.id)` = `s"opensearch/$uuid/$shard"`; open, on `NoSuchIndex` create, on `IndexNameInUse` open; returns `AspenDirectory.open(index, options)`. Failures as `IOException`. With no node: `IllegalStateException("index.aspen.enabled shards need the node setting aspen.client.config: ...")`. `newFSDirectory`: `UnsupportedOperationException` naming the store type. `isDataRemote(_) = true`.
  - `AspenEnginePlugin.getDirectoryFactories = Map("aspen" -> AspenDirectoryFactory(() => aspenNode))`.

- [ ] **Step 1: Write the failing tests**:
  - `AspenNodeSettingsSuite`: `parseAllocator("k", "pool:<uuid>") == PoolObjectAllocatorId(uuid)`; `group:` likewise; `"nope"`, `"pool:not-a-uuid"` fail naming `k`.
  - `AspenDirectoryFactorySuite`, with an `AspenNode` over the test client and pool (`poolAllocatorId`): `"newDirectory creates the shard's Aspen index under opensearch/<uuid>/<n>"` (then `AspenIndex.open(client, "opensearch/u1/3")` succeeds); `"newDirectory reopens an existing index without wiping it"` (write a file through the first directory, close, reopen, `listAll` contains it); `"two racing newDirectory calls both succeed on one index"`; `"newDirectory without a node fails naming aspen.client.config"`; `"isDataRemote is true"`; `"the directory's options carry the node id as holder and lockWait = leaseExpiry + leaseRenewInterval"`. Build `IndexSettings` with `IndexSettingsModule.newIndexSettings` and a `ShardPath` over a temp dir, as `ShardFixture` does.
- [ ] **Step 2: Run** `sbt 'testOnly *AspenNodeSettingsSuite *AspenDirectoryFactorySuite'`. Expected: compile errors.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** both suites and full `sbt test`. Expected: PASS.
- [ ] **Step 5: Update** `docs/Design.md` "The store plugin": settings, naming, open-or-create, holder, lockWait (mark these parts implemented).
- [ ] **Step 6: Commit** `feat: AspenDirectoryFactory: an AspenDirectory per shard over the node's AspenClient`.

### Task 6: Test harness: an in-process cluster, and create/index/search end to end

`EngineTestCase` and `OpenSearchIntegTestCase` cannot run outside OpenSearch's randomized runner (see `EngineFixture`'s doc), so the cluster is `MockNode`s started from ScalaTest.

**Files:**
- Create: `src/test/scala/io/github/aspen_ddp/lucene/opensearch/TestAspenPlugin.scala`, `TestCluster.scala`, `AspenClusterSuite.scala`

**Interfaces:**
- Produces:
  - `class TestAspenPlugin extends AspenEnginePlugin`: overrides `newAspenNode` to return an `AspenNode` built from `TestAspenSystems.get(settings.get("aspen.test.system"))` (a test-only registry object in the same file: `register(client, config, options): String`, `get(id): (AspenClient, IndexConfig, DirectoryOptions)`), with `holder = nodeId`. Registers the test-only node setting `aspen.test.system` through its own `getSettings` (plus the parent's).
  - `final class TestCluster(systemId: String, dataNodes: Int, baseDir: Path) extends AutoCloseable`: starts `dataNodes` nodes (each cluster-manager-eligible and data), plugins `TestAspenPlugin` and `MockNioTransportPlugin`, `discovery.seed_hosts` over their transport ports, `cluster.initial_cluster_manager_nodes` all names, per-node `path.home`/`path.data` under `baseDir`, `cluster.routing.allocation.disk.threshold_enabled: false`. Methods: `client(i: Int = 0): Client`, `nodeName(i)`, `waitForGreen(index)`, `waitForStatus(index, ClusterHealthStatus)`, `stopNode(i)` (clean close), `crashNode(i)` (Task 8), `startNode(i)` (same name and data path), `nodeOf(index, shard): Int`, `clusterManager: Int`, `close()`.
- `AspenClusterSuite` tests (3 nodes):
  - `"an index.aspen.enabled index gets index.store.type aspen and a shard Aspen index each"`: create with `number_of_shards: 3, number_of_replicas: 0, index.aspen.enabled: true`; green; get-settings shows `index.store.type: aspen`; `AspenIndex.open` succeeds for `opensearch/<uuid>/0..2`; each shard's local `index/` path holds no files (find the path under the owning node's data dir).
  - `"documents indexed into an Aspen index are found by search and get after a refresh"`: bulk 200 docs, refresh, `match_all` count 200, a term query hit, `get` by id.
  - `"an index without index.aspen.enabled is unaffected"`: no `index.store.type: aspen`, no Aspen index under its UUID.

- [ ] **Step 1: Write** `TestAspenPlugin`, `TestCluster` and the three tests.
- [ ] **Step 2: Run** `sbt 'testOnly *AspenClusterSuite'`. Expected: PASS if Tasks 3–5 are right; if the harness itself fails to form a cluster, fix the harness before anything else (log the node startup errors). If `MockNode` cannot start without OpenSearch's Java agent either, stop and report: the plan's test strategy needs revisiting.
- [ ] **Step 3: Commit** `test: an in-process cluster over the in-memory Aspen system; create, index, search`.

### Task 7: Refuse relocation

**Files:**
- Create: `AspenRelocationDecider.scala`
- Modify: `AspenEnginePlugin.scala` (`ClusterPlugin.createAllocationDeciders`)
- Test: `AspenRelocationSuite.scala`

**Interfaces:**
- Produces: `final class AspenRelocationDecider extends AllocationDecider`, `NAME = "aspen_relocation"`. For a shard whose index has `index.aspen.enabled`: `canRebalance(shard, alloc) = NO`; `canMoveAway(shard, alloc) = NO`; `canAllocate(shard, node, alloc) = NO` when `shard.started()` (a move target), else `YES`; `canRemain = YES`; `canForceAllocatePrimary` not overridden. Every `NO` uses the message `shards of index.aspen.enabled indices cannot be relocated yet`. Other indices: `YES` everywhere.

- [ ] **Step 1: Write the failing tests** (3 nodes, 3 shards):
  - `"an exclude filter on a node leaves its Aspen shards in place"`: set `cluster.routing.allocation.exclude._name` to a node holding a shard; after a reroute and settle, the shard is still there, and `_cluster/allocation/explain` for it contains the message.
  - `"a reroute move command on an Aspen shard is refused"`: `MoveAllocationCommand` fails or is a no-op with the message in the explanation (assert whichever OpenSearch does, with the message present).
  - `"adding a node does not rebalance Aspen shards onto it"`: start a 4th node, wait, assignments unchanged.
  - `"initial allocation of a new Aspen index still places every shard"`: green.
- [ ] **Step 2: Run** `sbt 'testOnly *AspenRelocationSuite'`. Expected: FAIL (shards move).
- [ ] **Step 3: Implement**; confirm in OpenSearch's `BalancedShardsAllocator` / `MoveAllocationCommand` which methods the move and rebalance paths consult, and that `canMoveAway` + `canAllocate(started)` + `canRebalance` cover them.
- [ ] **Step 4: Run** it and `AspenClusterSuite`. Expected: PASS.
- [ ] **Step 5: Update** Design.md (relocation refused until item 2); commit `feat: refuse relocating shards of Aspen indices until replicas land`.

### Task 8: Restart, clean and after a crash

**Files:**
- Modify: `TestAspenPlugin.scala` (crash mode), `TestCluster.scala` (`crashNode`)
- Test: `AspenRestartSuite.scala`

**Interfaces:**
- Produces: `TestAspenPlugin`'s `AspenDirectoryFactory` is wrapped so each directory it returns is a `FilterDirectory` over the `AspenDirectory`, registered in `TestAspenSystems` under the node name. `TestAspenSystems.crash(nodeName)`: calls `stopLeaseRenewal()` on each of the node's directories and makes the wrappers' `close()` (and their locks' `close()`, by wrapping `obtainLock`'s result) do nothing from then on. `TestCluster.crashNode(i)` = `TestAspenSystems.crash(nodeName(i))` then a node close. (The translog provider unwraps to the `AspenDirectory`, whose own lock is then never released: that is the crash being simulated, as the fence stays held; the provider's `AspenLog` stays bound and fenced by the next taker's epoch.)
- The test system's `DirectoryOptions` for this suite: `leaseRenewInterval = 200.millis, leaseExpiry = 3.seconds` (so `lockWait` = 3.2 s).

- [ ] **Step 1: Write the failing tests** (2 nodes, 2 shards):
  - `"a node restarted cleanly gets its Aspen shards back with every document"`: index 100 docs (`refresh=wait_for` on the last), stop the node holding shard 0, start it again, green, count 100, its shard is on it again.
  - `"a node restarted after a crash recovers its shards once the lease expires, without retry_failed"`: index 100 docs with `index.translog.durability: request`, `crashNode`, `startNode` at once; green within 30 s with no reroute call; count 100; the time from start to green ≥ 2.5 s (it waited on the lease).
  - `"after a crash, unflushed documents come back from the Aspen translog"`: index without flushing (`index.translog.flush_threshold_size: 1gb`), crash, restart, count matches.
- [ ] **Step 2: Run** `sbt 'testOnly *AspenRestartSuite'`. Expected: these pass only with Tasks 1 and 3 in place; if the restarted copy is reported corrupt, the fork change is not reaching `persistMetadata`; if allocation gives up after 5 tries, `lockWait` is not reaching the directory.
- [ ] **Step 3: Check** no applier-thread path takes `write.lock` on an Aspen store: add a temporary assertion in the test wrapper's `obtainLock` that the current thread name does not contain `clusterApplierService`, run the suite, remove it, and record the result in Design.md.
- [ ] **Step 4: Run** the full `sbt test`. Expected: PASS.
- [ ] **Step 5: Update** Design.md (restart path: `REMOTE` data location, the lease wait, `EMPTY_STORE`/`allocate_empty_primary` discards Aspen data); commit `test: Aspen shards come back after a clean or crash restart`.

### Task 9: Deleting Aspen indexes from the cluster manager

**Files:**
- Create: `AspenDeletions.scala`, `AspenIndexCleaner.scala`
- Modify: `AspenEnginePlugin.scala` (`getNamedWriteables`, `getNamedXContent`, `createComponents` registers the cleaner as a `ClusterStateListener`)
- Test: `AspenDeletionsSuite.scala` (serialization), `AspenDeletionSuite.scala` (cluster)

**Interfaces:**
- Produces:
  - `final case class AspenDeletions(pending: Map[String, Int]) extends AbstractNamedDiffable[Metadata.Custom] with Metadata.Custom` (index UUID → shard count), `TYPE = "aspen_deletions"`, context `EnumSet.of(Metadata.XContentContext.GATEWAY)` (persisted across full restarts, not in snapshots), stream and x-content round trip, `minimalSupportedVersion = Version.V_3_0_0` (or the fork's current minimum for plugin customs; follow `WeightedRoutingMetadata`). `def get(state: ClusterState): AspenDeletions` (empty when absent).
  - `final class AspenIndexCleaner(clusterService: ClusterService, threadPool: ThreadPool, node: () => Option[AspenNode]) extends ClusterStateListener`: acts only when `event.localNodeClusterManager()`. On `event.indicesDeleted()`: for each deleted index whose previous `IndexMetadata` has `index.aspen.enabled`, submit one cluster-state task adding `uuid -> numberOfShards` to `AspenDeletions`. For each pending entry not already in flight on this node (an in-memory set, cleared when it stops being cluster manager): on the `generic` pool, delete `AspenDirectoryFactory.indexName(uuid, n)` for each `n` (`NoSuchIndex` = done) — unforced until `leaseExpiry + 5 s` since the entry was first seen by this node, then `force = true`; any other failure retried with backoff 1 s doubling to 30 s, logged at warn; when all shards are done, submit a task removing the entry. Without a node: warn once per entry naming `aspen.client.config`, retry on the next cluster state change.
- Gap handling (spec "Known gap"): left open; Design.md open work notes it with an orphan sweep as the remedy.

- [ ] **Step 1: Write the failing tests**:
  - `AspenDeletionsSuite`: stream round trip, x-content round trip, diff apply.
  - `AspenDeletionSuite` (3 nodes, short leases as Task 8):
    - `"deleting an index deletes every shard's Aspen index and clears the entry"`: create (3 shards), index a few docs, delete; eventually `AspenIndex.open` fails `NoSuchIndex` for all three, and `AspenDeletions.get(state).pending` is empty.
    - `"deleting an index with an unassigned shard still deletes its Aspen indexes"`: stop the node of shard 0 (index goes red), delete the index, then all Aspen indexes gone (shard 0's after its lease expires and the forced delete).
    - `"a cluster manager failover during deletion still completes it"`: make deletions slow (the test system's client wraps `AspenIndex.delete`? simpler: crash the node holding a shard first so deletion waits for the lease), delete, then stop the elected cluster manager right after the entry appears in cluster state; the new cluster manager completes it.
    - `"deleting a non-Aspen index adds no entry"`.
- [ ] **Step 2: Run** `sbt 'testOnly *AspenDeletionsSuite *AspenDeletionSuite'`. Expected: compile errors, then FAIL.
- [ ] **Step 3: Implement.**
- [ ] **Step 4: Run** them and the full `sbt test`. Expected: PASS.
- [ ] **Step 5: Update** Design.md (deletion, the custom, the gap under open work); commit `feat: the cluster manager deletes the Aspen indexes of deleted indices`.

### Task 10: Permissions, packaging, a real Aspen system, docs

**Files:**
- Modify: `src/main/resources/plugin-security.policy`, `scripts/check-plugin-loads.sh` (only if needed), `docs/Design.md`, `Todo.txt`
- Create (if chosen): `scripts/check-plugin-aspen.sh`

- [ ] **Step 1: Build** `sbt pluginZip`, run `scripts/check-plugin-loads.sh ../OpenSearch`. Expected: PASS (no `aspen.client.config`: the plugin loads, no client).
- [ ] **Step 2: Run against an Aspen system.** Start a local Aspen system from `../aspen` (its README / scripts describe a local cluster; use them), write an Aspen client config for it, start the fork's distribution with the plugin and `aspen.client.config` plus allocator settings, create an `index.aspen.enabled` index, index and search a document, delete the index. Script it as `scripts/check-plugin-aspen.sh <opensearch-checkout> <aspen-checkout>` if it can be made repeatable; otherwise record the manual steps in Design.md.
- [ ] **Step 3: Grant** in `plugin-security.policy` exactly what Step 2's denials name (expected: `java.net.SocketPermission "*", "connect,resolve"`, `java.io.FilePermission` read of the client config and its certificate files, write of the config file if granted; `java.lang.RuntimePermission` for Netty's native transport if asked). Rerun Step 2 until it passes. Record in Design.md whether Netty's native transport and zstd-jni loaded.
- [ ] **Step 4: Update** `docs/Design.md`: status line (store plugin implemented), route-B table row "one AspenDirectory per shard" no longer planned, "The store plugin" fully as built (operational requirement: every node that may host Aspen shards or be elected cluster manager needs `aspen.client.config` and the allocator settings, with the same values), permissions, open work (deletion gap). Update `Todo.txt`: remove item 1, renumber; item 2 gains "lift the relocation refusal"; item 2 or 3 gains "allocate a lost primary on any node".
- [ ] **Step 5: Run** full `sbt test`, `sbt pluginZip`, `scripts/check-plugin-loads.sh ../OpenSearch`. Expected: all PASS.
- [ ] **Step 6: Commit** `feat: Aspen client permissions; Design.md and Todo.txt for the store plugin`.
