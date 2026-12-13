# lucene-aspen-opensearch Design

This document describes lucene-aspen-opensearch: an OpenSearch plugin that stores each shard's Lucene index and
translog in Aspen through lucene-aspen. It is kept up to date with the code (see `CLAUDE.md`); parts designed but not
yet built are marked **planned**. The dated specs in `docs/superpowers/specs/` record how each part was decided;
where they and this document differ, this document and the code are current.

**Status:** designed, nothing built yet. The translog is specified
(`docs/superpowers/specs/2026-12-13-translog-provider-design.md`, revising
`2026-12-12-opensearch-translog-design.md`); the store plugin, copy-free replicas and fast failover are outlined below
and in `Todo.txt`.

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
| local translog, or remote translog in an object store | `AspenTranslogManager` over an `AspenLog` (planned) |
| shard files on the node's disk, copied to replicas | one `AspenDirectory` per shard on a shared Aspen index (planned) |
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
item 6). The plugin builds against the branch's 3.11.0-SNAPSHOT jars, published to the local Maven repository.

- **Translog provider (planned):** `EnginePlugin.getTranslogProvider(IndexSettings)` returns a provider that creates a
  shard's `TranslogManager` (handed a persisted-sequence-number consumer), reads its last synced global checkpoint, and
  starts a new history. Every place OpenSearch read or created local translog files goes through it; OpenSearch's own
  behaviour is the default provider. Plugin providers are allowed only for document-replication `InternalEngine`
  indices on a local store until item 3.
- **A store shared with the primary (planned, item 3):** a replica mode in which replicas neither commit nor copy files.
  Needs its own spec.

## The translog (planned)

Specified in `docs/superpowers/specs/2026-12-13-translog-provider-design.md`. In short:

- The engine is OpenSearch's own `InternalEngine`. `AspenEnginePlugin` returns an `AspenTranslogProvider` when the final
  index setting enabling Aspen is set; the provider creates an `AspenTranslogManager` for the shard's `AspenDirectory`,
  reads the global checkpoint through a read-only view of the log (no `write.lock` needed), and starts a new history by
  taking `write.lock` briefly, writing a global-checkpoint record and trimming everything before it. Until items 2 and
  3, the plugin refuses replicas and resize for these indices.
- **Implemented:** `AspenTranslogProvider`'s shard-level calls. It finds the `AspenDirectory` under the store's
  wrappers (any other store fails, naming `index.aspen.enabled`). `readLastSyncedGlobalCheckpoint` reads the tail of
  the read-only view segment by segment, from the last segment in which a record starts back towards the start,
  stopping at the first that holds a global-checkpoint record; a missing log, another history or no such record fails
  `TranslogCorruptedException` (source `aspen log translog of <index>`). `createNewHistory` fails
  `LockObtainFailedException` at once while a crashed writer's lease holds `write.lock`. `newTranslogManager` is still
  planned (with `AspenTranslogManager`).
- `AspenTranslogManager` implements OpenSearch's `TranslogManager` over one `AspenLog` named `translog`, whose history
  id is the translog UUID. It keeps no local files: it adds operations without waiting (`AspenLog.enqueue`), syncs by
  waiting for durability, marks sequence numbers persisted, replays and snapshots by sequence number from an
  in-memory index of the retained log, writes trim markers and a global-checkpoint record per sync as records of its
  own, and trims by OpenSearch's deletion policy (`AspenLog.trimBefore`). `Translog.Location` is the log position
  (generation = segment, location = offset); rolling a generation does nothing. Both durability modes keep OpenSearch's
  semantics.
- The log is fenced by the shard's `write.lock`, which the engine's `IndexWriter` holds; a primary that was taken over
  can append nothing, and its successor replays every operation it acknowledged.
- No work-arounds: no reflection and no local translog files, through the fork's translog provider.

## The store plugin (planned)

An `IndexStorePlugin` whose directory factory returns an `AspenDirectory` per shard, enabled by the same index setting
as the engine; one `AspenClient` per node from node settings; a fixed mapping from shard (index UUID, shard number) to
Aspen index, created at the shard's first allocation and deleted with the OpenSearch index. Relocation and restarts
reopen the index and replay the translog instead of copying files. See `Todo.txt` item 2.

## Copy-free replicas and promotion (planned)

Replica shards open the primary's index read-only through `AspenNrtReaderManager`; the primary publishes each refresh
with `AspenNrtPublisher`. Promotion takes `write.lock` on the replica's own directory, replays the translog from the
last commit's position and switches engines. Needs a spec first. See `Todo.txt` items 3 and 4.

## Constraints

- **Versions.** The fork's `lucene-on-aspen` branch (3.11.0-SNAPSHOT) runs Lucene 10.6.1, and a plugin cannot bundle
  its own Lucene, so lucene-aspen builds against Lucene 10.6.1 too. Both projects keep their Lucene version in step
  with the fork's. The plugin zip installs only into a distribution built from that branch.
- **Packaging.** The plugin zip carries lucene-aspen, Aspen and their dependencies, but not OpenSearch's or Lucene's
  jars (lucene-aspen's Lucene dependency is excluded). OpenSearch refuses a plugin whose jars duplicate classes in its
  `lib/`. Decided by running the load check (below) against the fork's distribution:
  - Shaded, under `io.github.aspen_ddp.lucene.opensearch.shaded`: `com.google.protobuf`, `reactor` and
    `org.reactivestreams`, which clash with protobuf-java, reactor-core and reactive-streams in OpenSearch's `lib/`.
  - zstd-jni is left out of the zip and taken from OpenSearch's `lib/`: its JNI methods are bound by class name, so it
    cannot be shaded.
  - Netty is bundled unshaded: OpenSearch keeps Netty in its `modules/`, not `lib/`, so it does not clash.
  The list is in `build.sbt`. `scripts/check-plugin-loads.sh <opensearch-checkout>` installs the zip into a copy of the
  local distribution, starts a node and checks for jar hell, OpenSearch's `loaded plugin` line and the plugin's
  `LinkageCheck` line (which loads classes of each bundled library at start). Rerun it after any dependency bump.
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
- **Failover waits for the lease** until `Todo.txt` item 4 lands: a crashed primary's `write.lock` can be taken only
  once its lease expires (30 s by default).
- **Oversized operations are refused.** An operation larger than `AspenLog`'s record limit (16 MiB by default) fails
  rather than being split across transactions.

## Open work

See `Todo.txt`, in priority order: the translog (plan 2), the store plugin, copy-free replicas and promotion, failover
in seconds, caches and prewarming, and upstream OpenSearch changes. Each item lists what it needs from lucene-aspen.
