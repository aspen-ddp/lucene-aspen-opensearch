# Node cache settings and primary warming Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** Node settings size the block cache and an optional disk tier, and set the warming limits; the primary warms
its new segments before searches see them, as replicas already do.

**Architecture:** A pure builder (`AspenNodeCache`) turns node settings into `Option[BlockCache]` (`None`: keep
`BlockCache.shared`). `AspenEnginePlugin.createComponents` builds it once per node and every `AspenNode` the
connection builds puts it, with the prewarm options, into its `DirectoryOptions`. `AspenPrimaryEngine` adds a refresh
listener on its INTERNAL reference manager that calls lucene-aspen's `Prewarm.warm` on the unwrapped readers. No
change to lucene-aspen or the OpenSearch fork.

**Tech Stack:** Scala 3, sbt, ScalaTest over the in-memory Aspen system (`AspenOpenSearchSuite`), lucene-aspen
(`BlockCache`, `DiskCacheOptions`, `PrewarmOptions`, `Prewarm`), OpenSearch 3.11.0-SNAPSHOT (fork).

**Spec:** `docs/superpowers/specs/2026-12-14-caches-and-prewarming-design.md`

## Global Constraints

- Setting keys, types and defaults exactly: `aspen.cache.memory_size` (byte size, > 0, default `256mb` =
  `BlockCache.DefaultMaxBytes`), `aspen.cache.disk_size` (byte size, ≥ 0, default `0b`), `aspen.prewarm.max_bytes`
  (byte size, ≥ 0, default `64mb`), `aspen.prewarm.timeout` (time, ≥ 0, default `5s`). All `NodeScope`, static.
  Defaults taken from lucene-aspen's constants (`BlockCache.DefaultMaxBytes`, `PrewarmOptions()`) where possible.
- Neither cache setting set explicitly (`Setting.exists`): `BlockCache.shared`, exactly as today.
- Disk tier at `<nodeEnvironment.nodeDataPaths()(0)>/aspen-cache`, only on data nodes (`DiscoveryNode.isDataNode`).
- No `plugin-security.policy` change.
- Crash-only: nothing depends on `close`.
- Code under `io.github.aspen_ddp.lucene.opensearch`; Scala 3 quiet syntax; indented if/then/else; 120-column lines.
- `docs/Design.md` and `Todo.txt` updated in the same change (Task 4).
- Commits end with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`.

## Review Focus

- A connection attempt that fails and is retried must reuse the node's one cache, never open the disk tier twice
  (`DiskCacheInUse`). Test in Task 2 (`a connection retry reuses the node's cache`).
- A node closed and started again on the same home reopens its disk tier (the first plugin's close, or its death,
  released the lock). Test in Task 2 (`a new plugin on the same home reopens the disk tier`).
- A dedicated cluster-manager node with `aspen.cache.disk_size` set creates no `aspen-cache` folder. Test in Task 2.
- A JVM whose direct-memory limit reads as 0 (unknown) starts with any memory size. Test in Task 1.
- An engine closing while its refresh warms: `AlreadyClosedException` propagates, the readers the listener acquired
  are released, and the engine closes cleanly. Test in Task 3 (`a warm failing AlreadyClosedException releases ...`).

---

### Task 1: Settings and the node cache builder

**Files:**
- Modify: `src/main/scala/io/github/aspen_ddp/lucene/opensearch/AspenNodeSettings.scala`
- Create: `src/main/scala/io/github/aspen_ddp/lucene/opensearch/AspenNodeCache.scala`
- Test: `src/test/scala/io/github/aspen_ddp/lucene/opensearch/AspenNodeSettingsSuite.scala`
- Test: `src/test/scala/io/github/aspen_ddp/lucene/opensearch/AspenNodeCacheSuite.scala` (new, `AnyFunSuite`)

**Interfaces:**
- Produces, in `AspenNodeSettings`: `CacheMemorySize: Setting[ByteSizeValue]`, `CacheDiskSize: Setting[ByteSizeValue]`,
  `PrewarmMaxBytes: Setting[ByteSizeValue]`, `PrewarmTimeout: Setting[TimeValue]`, all appended to `all` in that order;
  `def prewarmOptions(settings: Settings): PrewarmOptions` (extensions: `PrewarmOptions()`'s).
- Produces, in `object AspenNodeCache`: `val DiskFolder = "aspen-cache"`;
  `def build(settings: Settings, dataPath: Path, dataNode: Boolean, directMemoryMax: Long): Option[BlockCache]`.

- [ ] **Step 1: Write the failing tests**

In `AspenNodeSettingsSuite`: extend `the settings are node-scoped ...` so `all.map(_.getKey)` ends with
`"aspen.cache.memory_size", "aspen.cache.disk_size", "aspen.prewarm.max_bytes", "aspen.prewarm.timeout"`, and the
defaults are `256L * 1024 * 1024`, `0`, `64L * 1024 * 1024` bytes and 5 s. Add:
- `the cache memory size must be positive`: `CacheMemorySize.get` of `0b` throws `IllegalArgumentException`.
- `negative disk size and prewarm limits are refused`: `-1` for each of the other three throws.
- `prewarmOptions reads the limits`: `max_bytes 1mb, timeout 2s` gives `PrewarmOptions(1024 * 1024, 2.seconds)`;
  `max_bytes 0b` gives `enabled == false`.

In `AspenNodeCacheSuite` (`dataPath` a fresh temp directory per test, each cache built is closed in `finally`):
- `no cache setting keeps the shared cache`: `build(Settings.EMPTY, dataPath, true, 1L << 40) == None`, and
  `dataPath/aspen-cache` does not exist.
- `a memory size gives the node its own memory-only cache`: `memory_size 32mb` → `Some(c)`, `c ne BlockCache.shared`,
  `c.memoryStats.capacity == 32L * 1024 * 1024`, no `aspen-cache` folder.
- `a disk size adds a disk tier under the data path`: `disk_size 10mb` (memory unset) → `Some(c)` with capacity
  256 MiB, and `dataPath/aspen-cache` is a directory.
- `a disk size on a node without the data role builds no tier`: `dataNode = false` → `Some(c)`, no folder.
- `a memory size over the direct memory limit fails, naming the setting`: `memory_size 64mb`, limit `32mb` →
  `IllegalArgumentException` whose message contains `aspen.cache.memory_size`.
- `an unknown direct memory limit skips the check`: `memory_size 64mb`, limit `0` → `Some(_)`.
- `a disk tier in use fails, naming the setting`: two builds with `disk_size 10mb` on one path: the second throws
  `IllegalArgumentException` containing `aspen.cache.disk_size`, its cause a `DiskCacheInUse`.

- [ ] **Step 2: Run them to verify they fail**

Run: `sbt 'testOnly *AspenNodeSettingsSuite *AspenNodeCacheSuite'`
Expected: compilation fails (`CacheMemorySize`, `AspenNodeCache` not found).

- [ ] **Step 3: Add the four settings and `prewarmOptions` to `AspenNodeSettings`**

`Setting.byteSizeSetting(key, default, min, max, NodeScope)` as `ChunkSize` does (memory min 1 byte, the others 0);
`Setting.timeSetting(key, default, TimeValue.ZERO, NodeScope)` for the timeout. Scaladoc each with its meaning from the
spec's table.

- [ ] **Step 4: Implement `AspenNodeCache.build`**

`None` unless `CacheMemorySize.exists(settings) || CacheDiskSize.exists(settings)`. Otherwise: if
`directMemoryMax > 0` and memory size > it, throw naming `aspen.cache.memory_size`, both sizes and
`-XX:MaxDirectMemorySize`; if over half of it, log warn (log4j `LogManager`); if `directMemoryMax <= 0` log debug that
the check is skipped. Disk tier `Some(DiskCacheOptions(os.Path(dataPath.resolve(DiskFolder)), diskBytes))` when
disk size > 0 and `dataNode`; when disk size > 0 and not `dataNode`, log info that it is ignored. Construct
`new BlockCache(memoryBytes, disk)`; a `DiskCacheInUse` or `IOException` from it becomes an
`IllegalArgumentException` naming `aspen.cache.disk_size` and the path, with the cause.

- [ ] **Step 5: Run the tests to verify they pass**

Run: `sbt 'testOnly *AspenNodeSettingsSuite *AspenNodeCacheSuite'`
Expected: all pass.

- [ ] **Step 6: Commit**

```bash
git add src/main/scala/io/github/aspen_ddp/lucene/opensearch/AspenNodeSettings.scala \
  src/main/scala/io/github/aspen_ddp/lucene/opensearch/AspenNodeCache.scala \
  src/test/scala/io/github/aspen_ddp/lucene/opensearch/AspenNodeSettingsSuite.scala \
  src/test/scala/io/github/aspen_ddp/lucene/opensearch/AspenNodeCacheSuite.scala
git commit -m "feat: node settings for the block cache, its disk tier and warming limits"
```

### Task 2: One cache per node, in every shard's directory options

**Files:**
- Modify: `src/main/scala/io/github/aspen_ddp/lucene/opensearch/AspenNode.scala` (`directoryOptions`)
- Modify: `src/main/scala/io/github/aspen_ddp/lucene/opensearch/AspenEnginePlugin.scala` (`createComponents`,
  `newAspenNode`, `close`)
- Modify: `src/test/scala/io/github/aspen_ddp/lucene/opensearch/AspenNodeConnectionSuite.scala` (its `TestPlugin` uses
  `nodeDirectoryOptions`)
- Test: `src/test/scala/io/github/aspen_ddp/lucene/opensearch/AspenNodeConnectionSuite.scala` (the new tests use its
  `withPlugin` and `TestPlugin`)

**Interfaces:**
- Consumes: `AspenNodeCache.build`, `AspenNodeCache.DiskFolder`, `AspenNodeSettings.prewarmOptions` (Task 1).
- Produces: `AspenNode.directoryOptions(nodeId: String, blockCache: BlockCache = BlockCache.shared,
  prewarm: PrewarmOptions = PrewarmOptions()): DirectoryOptions`;
  in `AspenEnginePlugin`: `protected final def nodeDirectoryOptions(nodeId: String): DirectoryOptions` (the node's
  cache, or `BlockCache.shared`, and its prewarm options; fails `IllegalStateException` before `createComponents`).

- [ ] **Step 1: Write the failing tests** (in `AspenNodeConnectionSuite`, home and data path from `withPlugin`'s
  `NodeEnvironment`; expose its data path to `body`, or read `nodeEnv.nodeDataPaths()(0)` there)

- `without cache settings shard directories use the shared cache`: `withPlugin(TestPlugin(...))`, open a directory
  through the factory (`newDirectory`) → `dir.options.blockCache eq BlockCache.shared`, `dir.options.prewarm ==
  PrewarmOptions()`.
- `cache settings give shard directories the node's cache and warming limits`: `configured` plus
  `memory_size 16mb, disk_size 8mb, prewarm.max_bytes 1mb, prewarm.timeout 1s` → `dir.options.blockCache` has capacity
  16 MiB and `<data path>/aspen-cache` exists; `dir.options.prewarm == PrewarmOptions(1024 * 1024, 1.second)`.
- `a connection retry reuses the node's cache`: with `disk_size 8mb` and `failing` set, demand the node (fails), clear
  `failing`, wait past the retry floor, open a directory → succeeds (no `DiskCacheInUse`), and two directories opened
  across the retry have `eq` caches.
- `a new plugin on the same home reopens the disk tier`: run `createComponents` on one plugin with `disk_size 8mb`,
  `close` it, run a second plugin on the same home and data path → `createComponents` succeeds. (Needs `withPlugin`
  to take an optional existing home; add the parameter.)
- `a cluster-manager-only node builds no disk tier`: `node.roles: [cluster_manager]` plus `disk_size 8mb` →
  `createComponents` succeeds and no `aspen-cache` folder exists.

- [ ] **Step 2: Run them to verify they fail**

Run: `sbt 'testOnly *AspenNodeConnectionSuite'`
Expected: compilation fails (`nodeDirectoryOptions` not found).

- [ ] **Step 3: Implement**

- `AspenNode.directoryOptions` gains the two parameters and sets them on the copy.
- `AspenEnginePlugin`: `@volatile private var nodeCache: Option[Option[BlockCache]]` (outer `None`: not yet built);
  `createComponents`, when `aspen.client.config` is set and before the connection starts, builds it with
  `AspenNodeCache.build(settings, nodeEnvironment.nodeDataPaths()(0), DiscoveryNode.isDataNode(settings),
  JvmInfo.jvmInfo().getMem.getDirectMemoryMax.getBytes)`, and keeps the prewarm options. `newAspenNode` uses
  `nodeDirectoryOptions(nodeId)`. `close` closes the node's own cache best-effort after the connection, never
  `BlockCache.shared`. Update the scaladoc of `createComponents` and `newAspenNode` (startup checks, one cache per node,
  built here so retries do not reopen the disk tier).
- `AspenNodeConnectionSuite.TestPlugin.newAspenNode` uses `nodeDirectoryOptions(nodeId)` instead of
  `AspenNode.directoryOptions(nodeId)`. `TestAspenPlugin` is unchanged (its options come from the registered system).

- [ ] **Step 4: Confirm OpenSearch ignores the folder**

Read `NodeEnvironment` (`ensureNoShardData`, `ensureNoIndexMetadata`) and `NodeRepurposeCommand` in `../OpenSearch`:
confirm they look only at the `indices` and `_state` folders of a node path, so an `aspen-cache` folder never fails a
node's start-up checks nor is it removed by `opensearch-node repurpose`. Note the finding for Task 4's Design.md
section; if either does touch it, stop and report.

- [ ] **Step 5: Run the tests to verify they pass**

Run: `sbt 'testOnly *AspenNodeConnectionSuite *AspenDirectoryFactorySuite *AspenEnginePluginSuite'`
Expected: all pass.

- [ ] **Step 6: Commit**

```bash
git add src/main/scala/io/github/aspen_ddp/lucene/opensearch/AspenNode.scala \
  src/main/scala/io/github/aspen_ddp/lucene/opensearch/AspenEnginePlugin.scala \
  src/test/scala/io/github/aspen_ddp/lucene/opensearch/AspenNodeConnectionSuite.scala
git commit -m "feat: one block cache per node, from its settings, in every shard directory's options"
```

### Task 3: The primary warms its new segments

**Files:**
- Modify: `src/main/scala/io/github/aspen_ddp/lucene/opensearch/AspenPrimaryEngine.scala`
- Test: `src/test/scala/io/github/aspen_ddp/lucene/opensearch/AspenPrimaryEngineSuite.scala`
- Modify (if needed for the warm parameter): `src/test/scala/io/github/aspen_ddp/lucene/opensearch/EngineFixture.scala`

**Interfaces:**
- Produces: `AspenPrimaryEngine(config, translogEventListener = NOOP, warm: (DirectoryReader, Option[DirectoryReader],
  PrewarmOptions) => Unit = Prewarm.warm)`; `EngineFixture.openEngine(listener = NOOP, warm = Prewarm.warm)` passes it
  through. `AspenEngineFactory` is unchanged (defaults).

- [ ] **Step 1: Write the failing tests** (in `AspenPrimaryEngineSuite`; a recording `warm` that appends
  `(reader, previous, options)` summaries — leaf classes, segment names, `previous` segment names — to a list;
  `withPrimary` gains the `warm` and `DirectoryOptions` it opens directory `a` with)

- `the first refresh after recovery warms the whole index, unwrapped to segment readers`: index 2 docs, refresh →
  one call, `previous == None`, every leaf `SegmentReader`, `FilterDirectory.unwrap(leaf.directory())` is an
  `AspenDirectory`, options `== a.options.prewarm`.
- `later refreshes warm against the previous reader`: index, refresh, index, refresh → second call's `previous` holds
  the first call's reader's segments.
- `a refresh that finds nothing new does not warm`: refresh twice with no indexing between → one call fewer than
  refreshes that changed the reader.
- `refreshes during translog recovery do not warm`: index docs, close engine without flush, open a new engine via
  `new AspenPrimaryEngine(fixture.config, warm = recording)` and run `recoverFromTranslog` → no calls; then index and
  refresh → one call with `previous == None`.
- `warming disabled warms nothing`: directory options `prewarm = PrewarmOptions(maxBytes = 0)` → index and refresh,
  no calls.
- `a warm failing AlreadyClosedException releases its readers`: `warm` throws `AlreadyClosedException` → the refresh
  throws it; `engine.close()` then succeeds and `fixture.shard.store` closes with no outstanding reader references
  (`store.refCount` back to its baseline before the engine opened).
- `a refresh fills the block cache with the new segment's warmed files`: real `Prewarm.warm`, directory options with
  `blockCache = new BlockCache(64L * 1024 * 1024, None, 1024)`, `blockSize = 1024`, `readAheadBlocks = 0`; index 500
  docs with distinct 20-character terms in one field, refresh; then `cache.memoryStats.used` ≥ the summed
  `fileLength` of the new segment's `.tim` files; with `prewarm.maxBytes = 0` it is below that sum. (If the second
  assertion proves to depend on Lucene's open-time reads, keep the first and report it.)

- [ ] **Step 2: Run them to verify they fail**

Run: `sbt 'testOnly *AspenPrimaryEngineSuite'`
Expected: compilation fails (`warm` parameter not found).

- [ ] **Step 3: Implement the warm listener in `AspenPrimaryEngine`**

Registered after the publishing listener, only if `aspenDirectory.options.prewarm.enabled`. State, guarded by the
refresh lock the listener runs under: `previous: OpenSearchDirectoryReader` (acquired in `beforeRefresh` via the
INTERNAL manager's `acquire`, skipped while `stopping` or `recoveryPending`) and `warmedOnce: Boolean`. In
`afterRefresh`: if a previous was acquired and `didRefresh`, acquire the new reader and call
`warm(FilterDirectoryReader.unwrap(newReader), if warmedOnce then Some(FilterDirectoryReader.unwrap(previous)) else
None, aspenDirectory.options.prewarm)`, then set `warmedOnce`; release every reader acquired in `finally`. Other
exceptions are `Prewarm`'s to log; `AlreadyClosedException` propagates. Scaladoc: why the internal manager (warm
completes before the external manager swaps), publish-then-warm order, the first warm covering the index, the cost
(up to `prewarm.timeout` on any internal refresh with new segments).

- [ ] **Step 4: Run the tests to verify they pass**

Run: `sbt 'testOnly *AspenPrimaryEngineSuite *AspenEngineCrashSuite *AspenPromotionSuite'`
Expected: all pass.

- [ ] **Step 5: Commit**

```bash
git add src/main/scala/io/github/aspen_ddp/lucene/opensearch/AspenPrimaryEngine.scala \
  src/test/scala/io/github/aspen_ddp/lucene/opensearch/AspenPrimaryEngineSuite.scala \
  src/test/scala/io/github/aspen_ddp/lucene/opensearch/EngineFixture.scala
git commit -m "feat: the primary warms its new segments before searches see them"
```

### Task 4: Real-system check, docs and Todo

**Files:**
- Modify: `scripts/check-plugin-aspen.sh`
- Modify: `docs/Design.md`, `Todo.txt`
- Modify: `docs/superpowers/specs/2026-12-14-caches-and-prewarming-design.md` (Status: implemented)

- [ ] **Step 1: Extend `check-plugin-aspen.sh`**

Start the data-only node `check-node-2` with `-Easpen.cache.disk_size=64mb -Easpen.cache.memory_size=32mb`. After the
bulk indexing and the replica count check, search on `preference=_replica` and `_primary` again, then fail unless
`$scratch/os2/data/nodes/0/aspen-cache/blocks` holds at least one file (`find ... -type f | grep -q .`, polling up to
10 s: disk writes are asynchronous) and `$scratch/os2/logs` has no `Denied` file access line for it.

- [ ] **Step 2: Run the full suite, build the zip, run both scripts**

Run: `sbt test pluginZip && scripts/check-plugin-loads.sh ../OpenSearch && scripts/check-plugin-aspen.sh ../OpenSearch`
Expected: all tests pass; both scripts end in their success line.

- [ ] **Step 3: Update `docs/Design.md`**

- Route B table: warm-tier row → "lucene-aspen's remote mode with the block cache's disk tier (`aspen.cache.disk_size`)";
  hot-tier row → mirror mode not used (see Open work).
- A "Caches and warming (implemented)" section after "The store plugin": the four settings and defaults, `BlockCache.shared`
  when neither cache setting is set, one cache per node built in `createComponents` (why not per connection attempt),
  the disk tier's path, data nodes only, no policy grant (`OpenSearchPolicy`'s data path permission), the
  direct-memory check and the skipped unknown limit, primary warming (internal manager, order after publish, first
  warm, no warm during recovery, unwrapping, cost), and that replicas warm through `AspenNrtReaderManager` with the
  same options.
- Operational requirements / Constraints: direct memory covers `aspen.cache.memory_size` plus Netty's use; disk for
  `aspen.cache.disk_size` under the first data path; the folder is a cache and may be deleted while the node is down.
- Open work: remove caches and prewarming; record mirror mode (hot tier) as possible later, with the spec's three
  reasons.

- [ ] **Step 4: Update `Todo.txt`**

Remove item 1 and renumber item 2 as 1. In the introduction, add caches and warming to what is built (node cache
settings with an optional disk tier, and warming on primaries as on replicas; docs/Design.md, "Caches and warming"),
and drop "Items 1 and 2 are performance and long-term cleanup" for "Item 1 is long-term cleanup".

- [ ] **Step 5: Mark the spec implemented and commit**

```bash
git add scripts/check-plugin-aspen.sh docs/Design.md Todo.txt \
  docs/superpowers/specs/2026-12-14-caches-and-prewarming-design.md
git commit -m "docs: caches and warming in Design.md; Todo item 1 done; check the disk tier on a real system"
```
