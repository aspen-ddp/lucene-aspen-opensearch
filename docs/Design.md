# lucene-aspen-opensearch Design

This document describes lucene-aspen-opensearch: an OpenSearch plugin that stores each shard's Lucene index and
translog in Aspen through lucene-aspen. It is kept up to date with the code (see `CLAUDE.md`); parts designed but not
yet built are marked **planned**. The dated specs in `docs/superpowers/specs/` record how each part was decided;
where they and this document differ, this document and the code are current.

**Status:** designed, nothing built yet. The translog is specified
(`docs/superpowers/specs/2026-12-12-opensearch-translog-design.md`); the store plugin, copy-free replicas and fast
failover are outlined below and in `Todo.txt`.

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

## The translog (planned)

Specified in `docs/superpowers/specs/2026-12-12-opensearch-translog-design.md`. In short:

- `AspenEngine extends InternalEngine` and overrides `createTranslogManager` to return an `AspenTranslogManager` for
  the shard's `AspenDirectory`; `AspenEnginePlugin` registers the engine when an index setting enables it.
- `AspenTranslogManager` implements OpenSearch's `TranslogManager` over one `AspenLog` named `translog`, whose history
  id is the translog UUID. It keeps no local files: it adds operations without waiting (`AspenLog.enqueue`), syncs by
  waiting for durability, marks sequence numbers persisted, replays and snapshots by sequence number from an
  in-memory index of the retained log, writes trim markers and a global-checkpoint record per sync as records of its
  own, and trims by OpenSearch's deletion policy (`AspenLog.trimBefore`). `Translog.Location` is the log position
  (generation = segment, location = offset).
- The log is fenced by the shard's `write.lock`, which the engine's `IndexWriter` holds; a primary that was taken over
  can append nothing, and its successor replays every operation it acknowledged.
- **Work-arounds** for internals OpenSearch keeps from plugins: the engine's `LocalCheckpointTracker` is reached by
  reflection, and a scratch local translog is written before each engine starts because `Store.trimUnsafeCommits`
  reads the global checkpoint from a local file. The scratch translog is regenerated every time and never a source of
  truth. Changing OpenSearch upstream is the right long-term fix (`Todo.txt` item 6).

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

- **Versions.** OpenSearch 3.10.1 (`../OpenSearch` is the reference checkout) runs Lucene 10.6.0, and a plugin cannot
  bundle its own Lucene, so lucene-aspen builds against Lucene 10.6.0 too. Both projects keep their Lucene version in
  step with OpenSearch's.
- **Packaging.** The plugin zip carries lucene-aspen, Aspen and their dependencies, but not OpenSearch's or Lucene's
  jars. OpenSearch refuses a plugin whose jars duplicate classes on its own classpath; Aspen's protobuf-java and
  Netty overlap with OpenSearch's, so clashing packages are shaded in the zip (to be confirmed first, `Todo.txt`
  item 1).
- **Classloaders.** A plugin's classes are in their own classloader, so nothing package-private in OpenSearch can be
  implemented or called from here without reflection; OpenSearch's `Translog` cannot be subclassed.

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
