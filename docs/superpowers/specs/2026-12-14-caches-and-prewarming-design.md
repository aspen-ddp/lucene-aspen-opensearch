# Caches and prewarming: design

Status: implemented (Todo.txt item 1, now removed)

## Intent

Close Todo.txt item 1 with what lucene-aspen now provides. There is no measured latency problem: the aim is to put
lucene-aspen's finished cache and warming features to work in the plugin, with defaults that keep today's behaviour,
and to retire the item. The item was written before lucene-aspen built them; since then it has shipped prewarming
(`Prewarm`, run by `AspenNrtReaderManager` on every reader it opens), cancellation of superseded mirror downloads, an
on-disk tier below the block cache (`DiskCacheOptions`), and an off-heap block cache. It decided against a size-limited
mirror: where local disk cannot hold the index, remote mode with the disk tier serves.

## Today

- Every Aspen shard reads in remote mode through `BlockCache.shared`: 256 MiB off-heap per JVM, memory only. The plugin
  has no cache settings; `AspenNode.directoryOptions(nodeId)` sets only the lease holder and `lockWait`.
- Replicas already warm each refresh: `AspenReplicaEngine` reads through `AspenNrtReaderManager`, which warms new
  segments with the directory's `PrewarmOptions` (lucene-aspen defaults: 64 MiB, 5 s, `tip kdi nvd tim`).
- The primary does not warm. Its readers come from `InternalEngine`'s reader managers; a newly flushed or merged
  segment was written to Aspen, not into the block cache, so the primary's first searches on it read Aspen.

## Goals

- Node settings for the block cache's memory size and an optional disk tier, and for warming's limits.
- The primary warms its new segments before searches see them, as replicas do.
- Defaults that change nothing an operator sees: 256 MiB in memory, no disk tier, lucene-aspen's warming limits.
- Design.md maps OpenSearch's warm tier onto the disk tier, and records the hot tier (mirror mode) as possible later.

## Non-goals

- Mirror mode (OpenSearch's hot tier), per index or per node. It needs work that has no measured need behind it: a
  mirror directory's open blocks until its newest commit is local, but `newDirectory` runs on the cluster applier
  thread with a 10 s limit; nothing would remove a mirror's local copy when its index is deleted or its shard moves;
  and mirror replicas lag further, as they download each checkpoint before showing it. Recorded in Design.md's open
  work, with these reasons.
- Cache statistics in OpenSearch's node stats API.
- Dynamic (runtime-updatable) settings: all are static node settings.
- Changes to lucene-aspen or to the OpenSearch fork.

## Anti-goals

- A node without the new settings behaving differently from today.
- A misconfigured cache discovered at the first search rather than at node startup.
- A primary refresh blocked on warming for longer than the warming time limit.

## Approaches considered

- **A. Node cache settings and primary warming (chosen).** One `BlockCache` per node built from node settings, with an
  optional disk tier under the node's data path; the primary warms its new segments with lucene-aspen's `Prewarm`.
  Small; maps OpenSearch's warm tier; closes the one warming gap.
- **B. A plus a per-index choice of mirror mode.** Adds OpenSearch's hot tier, at the cost of the applier-thread,
  cleanup and replica-lag work under Non-goals. Rejected for now: no measured need.
- **C. Defaults only.** No code; record that replicas already warm. Rejected: the cache stays fixed at 256 MiB and the
  primary's new segments stay cold.

## Design

### Node settings

Read in `AspenNodeSettings`, registered with the others, all `NodeScope`, static:

| Setting | Type | Default | Meaning |
|---|---|---|---|
| `aspen.cache.memory_size` | byte size, > 0 | `256mb` | the block cache's off-heap memory tier (`BlockCache` `maxBytes`) |
| `aspen.cache.disk_size` | byte size, ≥ 0 | `0b` | the disk tier's bound (`DiskCacheOptions.maxBytes`); `0b`: no disk tier |
| `aspen.prewarm.max_bytes` | byte size, ≥ 0 | `64mb` | `PrewarmOptions.maxBytes` per warm |
| `aspen.prewarm.timeout` | time, ≥ 0 | `5s` | `PrewarmOptions.timeout`; either at zero disables warming |

The prewarm extensions stay lucene-aspen's default list. A memory size of zero is refused (my call): a cache that
holds nothing would make every warm pointless and every read an Aspen read; a node that wants no warming sets
`aspen.prewarm.max_bytes` or `aspen.prewarm.timeout` to zero. The defaults are lucene-aspen's own
(`BlockCache.DefaultMaxBytes`, `PrewarmOptions()`), referenced rather than copied where the setting API allows.

### One block cache per node

- **No cache setting set explicitly: `BlockCache.shared`, exactly as today** (my call). Several nodes in one JVM (test
  clusters) then share one 256 MiB cache, as they do now, instead of each allocating its own. Either cache setting set
  explicitly (`Setting.exists`) gives the node its own `BlockCache`.
- That cache is built once, in `AspenEnginePlugin.createComponents`, on a node with `aspen.client.config` set, before
  the connection starts; not in `newAspenNode`, which reruns on each connection retry and would find the disk tier's lock held by the
  previous attempt's cache (`DiskCacheInUse`). Every `AspenNode` the connection builds receives it, and
  `AspenNode.directoryOptions` puts it and the prewarm options into the `DirectoryOptions` every shard directory uses.
- Disk tier path: `<first node data path>/aspen-cache` (`nodeEnvironment.nodeDataPaths()(0)`), beside OpenSearch's own
  `cache` folder of its file cache. One tier per node, on the first data path when several are configured.
- The disk tier is built only on nodes with the data role (`DiscoveryNode.isDataNode(settings)`; my call): other nodes
  (a dedicated cluster manager has a client for index deletion) read no blocks, so they get the memory tier alone, and
  `aspen.cache.disk_size` on them is logged at info as ignored. The plan checks that `NodeEnvironment`'s start-up checks
  and `opensearch-node repurpose` ignore an `aspen-cache` folder.
- No `plugin-security.policy` grant is needed: OpenSearch's policy lets all code read, write and delete under
  `path.data` (`OpenSearchPolicy`'s `dataPathPermission`). `scripts/check-plugin-aspen.sh` confirms it by running with
  a disk tier (below).
- Startup checks, failing node startup with an `IllegalArgumentException` naming the setting:
  - `aspen.cache.memory_size` larger than the JVM's direct memory limit
    (`JvmInfo.jvmInfo().getMem().getDirectMemoryMax()`): the off-heap cache counts against it, and OpenSearch derives
    that limit from the heap size (`JvmErgonomics` sets `-XX:MaxDirectMemorySize` to half the heap), with Netty sharing
    it. A size within the limit but over half of it is logged at warn. If the limit reads as 0 (unknown: `JvmInfo`'s
    reflective lookup failed), the check is skipped with a debug log (my call). Checked only when the node builds its
    own cache.
  - Opening the disk tier failing (`DiskCacheInUse`, an `IOException`) fails startup too, with that cause.
- Lifecycle: the plugin holds the cache as an `Option`, set by `createComponents`; its `close` closes it best-effort,
  after the connection, and does nothing if `createComponents` never ran or the node uses `BlockCache.shared` (which is
  never closed). Crash-only: nothing depends on
  it; the OS drops the tier's lock when the process dies, and its next open rescans the directory.

### Primary warming

Revised in the final review (docs/Design.md, "Caches and warming", is current): the primary warms only within
refreshes of the external reference manager, so flushes, realtime gets, recovery and close never wait for a warm; and
the first, whole-index warm runs in the background, as the fork's shared-store engine swap refreshes inside a
promotion's or hand-off's pause. The text below is the design as first approved.


- `AspenPrimaryEngine` registers a second `RefreshListener` on its INTERNAL reference manager, after the publishing
  listener, so a refresh publishes its checkpoint to replicas before it warms. It is not registered at all when the
  directory's `prewarm.enabled` is false (my call), so a node with warming off has today's refresh path.
  `beforeRefresh` acquires the current internal reader as the previous one; `afterRefresh(didRefresh = true)` acquires
  the new reader and calls `Prewarm.warm(newReader, previous, options)`, then releases both references (also when
  `didRefresh` is false, or warming throws).
- **Unwrapping.** The internal manager's readers are `OpenSearchDirectoryReader`s over a
  `SoftDeletesDirectoryReaderWrapper`, whose leaves are `FilterLeafReader`s; `Prewarm` recognises only
  `SegmentReader` leaves and would warm nothing. The listener passes `FilterDirectoryReader.unwrap(reader)` for both
  readers; the inner reader lives as long as the wrapper's reference the listener holds. The writer's segments'
  directory must unwrap (`FilterDirectory.unwrap`) to the `AspenDirectory`, so warming takes the remote path; the
  warming test proves both on a real `AspenPrimaryEngine`.
- **The first warm warms the whole index** (my call), as `AspenNrtReaderManager`'s constructor does for replicas: the
  first refresh after the engine opens (so after a restart, promotion or relocation) passes `previous = None`, warming
  the existing segments within the byte and time budget; later refreshes pass the previous reader. Refreshes while
  translog recovery is pending (`recoveryPending`, as `publish` uses) do not warm, so replay is not slowed; the first
  refresh after recovery is the first warm. On a promoted replica most of those blocks are already cached, which makes
  the warm cheap.
- Why the internal manager: `InternalEngine`'s external manager refreshes by refreshing the internal one, then swaps
  in its reader, so a warm inside the internal refresh completes before searches see the reader, as replicas' warms
  do. The config's `Engine.Warmer` is not used: it receives no previous reader, and replacing it would mean rebuilding
  the `EngineConfig`.
- Cost: every internal refresh that finds new segments warms them, including ones that a realtime get or a flush
  triggers, delaying that refresh by up to `aspen.prewarm.timeout` (the warm then finishes in the background, as
  lucene-aspen specifies). Accepted, with the same timeout as replicas (my call): a refresh's new segments are small,
  so a warm normally costs a few Aspen round trips (milliseconds); the full timeout is reached only when Aspen itself
  is slow, when the refresh's own reads would be slow too. Segments already warmed are not warmed again, since each warm compares against the previous
  reader.
- Failures are lucene-aspen's: `Prewarm` logs them and returns; nothing fails the refresh, except
  `AlreadyClosedException` from a closing directory, which the listener lets propagate as a refresh would.

### Docs

- `docs/Design.md`: the route B table's warm-tier row names the disk tier; the hot-tier row says mirror mode is not
  used, pointing to open work. A section (or store-plugin subsection) for caches and warming: the settings, the one
  cache per node, the disk tier's location and permissions, the direct-memory check, primary warming and its cost.
  Operational requirements gain direct memory and disk-tier disk use. Open work records mirror mode with the reasons
  under Non-goals.
- `Todo.txt`: item 1 removed (renumbering item 2), and the introduction updated to say caches and warming are built.
- README, if it lists node settings: the four new ones.

## Tests

- Settings: defaults, parsing, negative values refused; `0b` disk size gives no tier.
- Plugin: with the settings set, the `AspenNode`'s `DirectoryOptions` carry one `BlockCache` of the configured size,
  with its disk tier under `<data path>/aspen-cache`, the same instance across connection retries; a memory size over
  the direct memory limit fails startup.
- Primary warming, on a real `AspenPrimaryEngine` (so through OpenSearch's reader wrappers): after a primary indexes and
  refreshes, the new segment's warmed files' blocks are in the block cache (`BlockCache.contains`, or `stats`) before a
  search; with warming disabled they are not and no listener is registered; a refresh that adds no segment warms
  nothing; the first refresh after an engine opens on an existing index warms its existing segments; refreshes during
  translog recovery warm nothing.
- No cache setting: shard directories use `BlockCache.shared`.
- `scripts/check-plugin-aspen.sh`: runs with `aspen.cache.disk_size` set and checks that the tier directory gets block
  files (the agent allows the writes).

## Left to the builder

- Where in `AspenPrimaryEngine` the listener lives, and how the previous reader is held between `beforeRefresh` and
  `afterRefresh`.
- How the cache reaches `newAspenNode` (a constructor parameter of `AspenNode`, or an argument of `directoryOptions`),
  and the matching change to the tests' override of `newAspenNode`.
- The exact warn threshold wording, and test fixtures.
