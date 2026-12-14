# OpenSearch store plugin: an AspenDirectory per shard: design

Date: 2026-12-13. `Todo.txt` item 1. Status: designed, not built.

## Intent

The Aspen translog works, but only in engine-level tests: nothing gives a real OpenSearch shard an `AspenDirectory`,
so no running cluster can keep an index in Aspen. This item makes `index.aspen.enabled` mean what it says on a running
cluster: each shard's Lucene index and translog live in one Aspen index, created when the shard is first allocated,
reopened when its node restarts, and deleted when the OpenSearch index is deleted. It is the step from "the parts work"
to "a cluster can use it", and the base items 2 (copy-free replicas) and 3 (fast failover) build on.

## Goals

- A store plugin that gives every shard of an `index.aspen.enabled` index an `AspenDirectory`, set by that one flag.
- One `AspenClient` per node, from node settings, shared by every shard.
- A fixed mapping from shard to Aspen index; the Aspen index created at first allocation, deleted with the OpenSearch
  index (never when a shard merely closes on a node).
- A node restart reopens its shards' Aspen indexes and recovers from them, with no local Lucene files.
- Runtime permissions for the client, tested by the plugin running against an Aspen system.
- Tested on a small in-process cluster over an in-memory Aspen system: create, index, refresh, search, restart a node,
  delete.

## Non-goals (this item)

- **Relocation.** Moving a shard is replica work in disguise: the target starts while the source is still primary,
  receives live operations, and takes over at handoff, i.e. two engines on one shared Aspen index, which is item 2's
  replica mode. Peer recovery's target would also delete files the source does not list, which on a shared index would
  destroy live data. Relocation is refused (below) until item 2.
- **Allocating a lost primary on another node.** With 0 replicas, losing a node leaves its shards red, as in stock
  OpenSearch: the primary allocator only places a primary where a copy is recorded. Route B could open the index
  anywhere; that goes with item 2 or 3.
- Replicas (still refused by the setting's validator), shrink/split/clone (still refused), snapshots and restore
  (not tested here; not refused).
- Mirror mode, prewarming, cache tiers: item 4. Shards use lucene-aspen's remote mode with its shared block cache.

## Anti-goals

- Anything that can delete or overwrite a live Aspen index because a node dropped a shard. Deletion is driven only by
  OpenSearch deleting the index.
- Recovery that needs a local file holding shard data. OpenSearch's own local shard-state file (allocation id, primary
  flag) stays: it is allocation metadata, not data, and route B's any-node allocation (later item) removes the need.
- Work-arounds for OpenSearch internals: what the plugin cannot do through OpenSearch's API is changed in the fork as a
  general extension point (`CLAUDE.md`).

## Approaches considered

Scope (decided with the user): **A**, create/index/search/delete and restart on the same node, relocation refused.
Rejected: **B**, adding relocation now as a close-then-open handoff, needs peer-recovery changes in the fork that item
2's replica mode would mostly redo; **C**, any-node primary allocation now, belongs with promotion.

Three how-choices, all decided with the user:

1. **Selecting the directory.** OpenSearch picks a shard's directory by `index.store.type`. Chosen: the plugin
   supplies an `IndexSettingProvider` (`Plugin.getAdditionalIndexSettingProviders`) that adds `index.store.type: aspen`
   when `index.aspen.enabled` is true, and validation refuses a mismatch. One flag for users, no OpenSearch change.
   Rejected: users set both (error-prone); a fork hook selecting directories by setting (an upstream change we do not
   need).
2. **Deleting Aspen indexes.** Chosen: the elected cluster manager, driven by OpenSearch's index deletions, retrying
   until it succeeds, and catching up after a cluster-manager failover. Rejected: per-node `IndexEventListener` on
   deletion (an index whose shards are all unassigned is never cleaned), and `IndexStoreListener.beforeIndexPathDeleted`
   (fires when a node merely drops its local copy: dangerous on a shared store).
3. **Restart without local Lucene files.** Chosen: a fork change generalising the `REMOTE` data-location marker that
   searchable snapshots use, so the gateway does not try to open a local Lucene index for the shard.

## Design

### Plugin shape

`AspenEnginePlugin` stays the one plugin class (the descriptor names it) and also implements `IndexStorePlugin` (and
`ClusterPlugin` for the allocation decider). New parts get classes of their own in `io.github.aspen_ddp.lucene.opensearch`;
the class names below are suggestions.

### Selecting the store: `index.store.type: aspen`

- `getDirectoryFactories` returns `"aspen" -> AspenDirectoryFactory`.
- An `IndexSettingProvider` returns `index.store.type: aspen` for a create request whose settings have
  `index.aspen.enabled: true` and no `index.store.type`. OpenSearch merges provider settings under the request's, so an
  explicit store type in the request wins, and is then checked:
- Validation, both ways: `index.aspen.enabled: true` with any `index.store.type` other than `aspen` is refused, and
  `index.store.type: aspen` without `index.aspen.enabled: true` is refused, each with a message naming both settings.
  Where the check runs is the builder's call: `index.store.type` is `Final`-like in practice (index scope, not dynamic),
  so a validator on `index.aspen.enabled` (as the replica check is) or `onIndexModule` (which sees final settings, as the
  resize check does) both work; whichever sees the provider's added value must be used for the "enabled without aspen
  store" direction.

### One `AspenClient` per node

- Node settings (all `NodeScope`, not dynamic):
  - `aspen.client.config`: path of an Aspen client config file, as Aspen's own command-line client takes
    (`ClientSession.open`, then `ClientSession.createAspenClient`). Relative paths resolve against the node's config
    directory.
  - `aspen.index.metadata_allocator`, `aspen.index.content_allocator`: the allocators new shard indexes are created
    on, as `pool:<uuid>` or `group:<uuid>` (`PoolObjectAllocatorId`, `GroupObjectAllocatorId`).
  - `aspen.index.chunk_size`: optional, `IndexConfig`'s default (8 MiB) otherwise.
  The format of the allocator values and the exact names are the builder's call; every node that hosts Aspen shards,
  and the elected cluster manager, must agree on them (documented as an operational requirement).
- The client is created once per node, in `createComponents` (or lazily on first use; builder's call), if
  `aspen.client.config` is set. A node without it fails any Aspen shard placed on it with a clear message naming the
  setting, and a cluster manager without it logs, once per deletion, that it cannot delete Aspen indexes. All nodes
  that may host Aspen shards or be elected cluster manager need it: documented in Design.md.
- Crash-only: nothing depends on closing the client. `Plugin.close` closes it best-effort.
- `DirectoryOptions.holder` is the node id (`NodeEnvironment.nodeId()`, available from `createComponents`), so leases
  name the node.
- Tests replace the client: the client comes from an overridable factory method on the plugin, and test clusters run a
  test subclass that returns the in-memory Aspen system's client (builder's call how, as long as production code has
  no test-only switch read from settings).

### Shard to Aspen index

- Each shard's Aspen index is named `opensearch/<index UUID>/<shard number>` in lucene-aspen's registry namespace. The
  index UUID never changes for the life of an OpenSearch index, and every index gets a fresh one (restore, recreate
  under the same name), so names never collide across an index's lifetime or across clusters sharing an Aspen system.
- `AspenDirectoryFactory.newDirectory(indexSettings, shardPath)` opens the Aspen index with `AspenIndex.open`, and on
  `NoSuchIndex` creates it (`AspenIndex.create` with the node's allocators); a create that loses a race (`IndexNameInUse`)
  opens. It returns `AspenDirectory.open(index, options)`. Whether this is a new shard or a restart is decided by
  OpenSearch's recovery, not here: `StoreRecovery` already wipes an existing index on an `EMPTY_STORE` recovery
  (`Lucene.cleanLuceneIndex`) and creates an empty one, and requires one for `EXISTING_STORE`.
- `newDirectory` runs on the cluster applier thread (`IndicesClusterStateService.createShard`). Opening is a few Aspen
  round trips bounded by `ioTimeout`; acceptable, as OpenSearch's own directory creation does disk I/O there. If it
  proves too slow in tests, the builder may move the Aspen calls behind a directory that binds on first use, as long as
  failures still fail the shard.
- `newFSDirectory` (used by OpenSearch for non-shard paths) is not supported for this store type: it fails with a clear
  message, unless the builder finds an OpenSearch caller that reaches it for Aspen indices, in which case it returns
  OpenSearch's default FS directory for that path.
- The translog provider already finds the `AspenDirectory` under the store's wrappers; it needs no change.

### Waiting out a crashed holder's lease

After a crash, the node's old `AspenDirectory` lease holds `write.lock` until it expires (`leaseExpiry`, 30 s by
default). A restarted node recovering within that time would fail to open its `IndexWriter`, and OpenSearch retries a
failed allocation only `index.allocation.max_retries` (5) times, possibly all within the 30 s, leaving the shard
unassigned until someone runs `reroute?retry_failed`. So `obtainLock` of `write.lock` waits, with a short backoff,
until the holder's lease could have expired (`leaseExpiry` plus one renewal interval since the first attempt), then
fails as before.

The wait goes in lucene-aspen, as a general opt-in (my call): a `DirectoryOptions` field, for example
`lockWait: FiniteDuration = Duration.Zero`, under which `AspenDirectory.obtainLock` retries a lock held by another
instance's unexpired lease until the duration has passed; zero keeps today's fail-fast behaviour. A plugin wrapper
would not do: `AspenTranslogProvider` and `AspenTranslogManager` unwrap the store to the bare `AspenDirectory`
(`aspenDirectoryOf`) and take `write.lock` there, so a wrapper's wait would be bypassed by `createNewHistory`. With the
option, every caller (the engine's `IndexWriter`, `Store`'s lock calls, the translog provider) waits alike. The plugin
sets `lockWait` to `leaseExpiry + leaseRenewInterval`. Library tests and lucene-aspen's Design.md go with it.

It must only run on recovery and engine threads (never the applier thread): the builder checks that no applier-thread
path takes `write.lock` on an Aspen store, and if one does, keeps the wait off it. Item 3 replaces the wait with a lock
break when OpenSearch has decided the old holder is gone.

`EMPTY_STORE` wipes: `StoreRecovery` cleans an existing index on an `EMPTY_STORE` recovery, so an operator's
`allocate_empty_primary` (or `allocate_stale_primary`, accepted with data loss by OpenSearch's own wording) discards the
Aspen data, as it discards local data today. Not refused (my call: the operator asked explicitly, and acknowledged data
loss); stated in Design.md.

### Restart: the gateway's local check (fork change)

At startup the cluster manager asks each node for its shard copies (`TransportNodesGatewayStartedShardHelper`); for a
shard not open on the node, the node opens a Lucene index at the shard's local path (`Store.tryOpenIndex`) and reports
any failure as a store exception, so the primary allocator treats the copy as corrupt and never allocates it. An Aspen
shard has no local Lucene files. Searchable snapshots skip this check: `IndexShard.persistMetadata` writes
`ShardStateMetadata.IndexDataLocation.REMOTE` for them (decided by `index.searchable_snapshot.repository`), and the
helper checks only `LOCAL` copies.

The fork change makes that decision pluggable, as a general extension point on the `lucene-on-aspen` branch:

- `IndexStorePlugin.DirectoryFactory` gains a default method telling whether the directories it creates keep their data
  off the node's local disk (for example `default boolean isDataRemote(IndexSettings)`, returning `false`; name and
  signature the builder's call, `@ExperimentalApi`, javadoc).
- The decision reaches `IndexShard`, where the data location is written: from the factory `IndexModule`/`IndexService`
  resolves for the index, alongside the existing searchable-snapshot test (either one makes it `REMOTE`). How it is
  carried (a constructor argument, an `IndexSettings`-level value, as engine hooks are carried on `EngineConfig`) is the
  builder's call, following how OpenSearch carries similar per-index choices.
- Behaviour is unchanged for every factory that does not override it. Tests in OpenSearch's own suites: the shard
  state is written `REMOTE` for a factory that says so, and the gateway helper reports such a copy without opening
  local files.
- `AspenDirectoryFactory` returns `true`.

Then the restarted node reports its copy with its allocation id, the primary allocator places the primary there with an
`EXISTING_STORE` recovery, and `StoreRecovery` reads the last commit from the Aspen index and replays the Aspen
translog.

### Refusing relocation

A plugin `AllocationDecider` (`ClusterPlugin.createAllocationDeciders`) for `index.aspen.enabled` indices:

- `canRebalance`: `NO` (the balancer never moves them).
- `canAllocate` for a shard that is currently started (a move target): `NO`. For an unassigned shard (initial
  allocation, or a restarted node's copy): no opinion (`YES`), so OpenSearch's own allocators decide.
- `canRemain`: `YES`, so excluding a node (`cluster.routing.allocation.exclude`) or a disk watermark does not try to
  move them; operators see the decider's explanation in `_cluster/allocation/explain`.
- Explanations name item 2: "shards of index.aspen.enabled indices cannot be relocated yet".

The builder confirms which decider methods OpenSearch's move and rebalance paths consult, so that both are refused and
initial allocation is not.

### Deleting Aspen indexes

Driven by the elected cluster manager, from cluster state, so that it survives crashes and cluster-manager failover:

- A `ClusterStateListener` (or applier) registered on every node acts only while the node is the elected cluster
  manager.
- Deletions need each index's shard count, which tombstones do not carry. So the plugin keeps a `Metadata.Custom` in
  cluster state (persisted with the gateway metadata, registered through `getNamedWriteables` / `getNamedXContent`):
  the Aspen indices awaiting deletion, each as index UUID and shard count.
- When a cluster state change deletes `index.aspen.enabled` indices (`ClusterChangedEvent.indicesDeleted`, with the
  shard count from the previous state's `IndexMetadata`), the cluster manager submits a task adding them to the
  custom. Then, for each entry, off the applier thread, it deletes `opensearch/<uuid>/<n>` for every shard number
  (`NoSuchIndex` counts as done), and when all are done submits a task removing the entry.
- Deletion first runs unforced, retrying while `IndexInUse` (a shard closing on some node still holds its lease); once
  `leaseExpiry` plus a margin has passed since the entry was added, it forces (`AspenIndex.delete(force = true)`):
  OpenSearch has deleted the index, so fencing a straggler that has not noticed is correct. Other failures retry with
  backoff, indefinitely, logged.
- A newly elected cluster manager processes every entry already in the custom.
- Known gap, accepted: if the cluster manager crashes after the deletion commits but before the task adding the entry
  commits, and the next cluster manager did not see that event with the previous metadata, the Aspen indexes are
  leaked. The builder may close it (for example, every cluster-manager-eligible node records deletions it applies, and
  a new cluster manager adds any it has seen); otherwise it is listed in Design.md's open work with a note that an
  orphan sweep is the remedy.
- A shard whose directory is opened after its Aspen index was deleted would create a fresh, empty one. This can only
  happen when a node creates a shard from a cluster state older than the deletion while the deletion is running; the
  forced retry after `leaseExpiry` deletes it again if it was created before the entry is removed. The builder checks
  whether a residual window remains and records it with the gap above if so.

### lucene-aspen: lease renewal on a shared scheduler

`Todo.txt` says each directory starts its own lease-renewal thread and each writer its own reclaimer. Recon: the
reclaimer already runs on one shared, static single-thread timer (`Reclaimer.timer`); only `LeaseManager` starts a
`ScheduledExecutorService` per directory. Its renewal is asynchronous (it starts an Aspen transaction and returns), so
one shared timer suffices for hundreds of directories, as it does for reclaimers.

The library change, done in lucene-aspen per its `CLAUDE.md` (tests, its Design.md), then `sbt publishLocal`:
(besides the `lockWait` option above) `LeaseManager` schedules renewals on one shared daemon timer, as `Reclaimer` does; stopping a lease cancels its task
instead of shutting down an executor. A `DirectoryOptions` field for a caller-supplied scheduler is not added (my
call: nothing here needs it; it can be added when a user does). A lease's renewal still must not queue behind a slow
one (the existing `renewing` guard stays). `Todo.txt`'s wording is corrected.

Shards' directories also share lucene-aspen's process-wide block cache (`BlockCache.shared`, the default).

### Runtime permissions

`plugin-security.policy` grants what the Aspen client needs on a running node, found by running the plugin against an
Aspen system: at least socket connect/resolve to Aspen hosts, read of the client config file and its certificates, and
write of the config file (Aspen's client rewrites it to cache bootstrap hosts; a failure there is only a warning, so
the builder may grant or omit it, and says which). Netty's native transports and zstd-jni load in that run, or the
design records what fails. `scripts/check-plugin-loads.sh` keeps working without an Aspen system (no
`aspen.client.config` set: the node starts and the plugin loads).

How far "a real Aspen system" goes is the builder's call within this: either the in-memory system reached over its real
network transport, or an Aspen system started locally from `../aspen` by a script. The in-process cluster tests below
use the in-memory client directly and so do not exercise permissions or native libraries.

### Testing

On a small in-process cluster (two or three data nodes, one JVM) over one in-memory Aspen system, using OpenSearch's
integration test framework (`OpenSearchIntegTestCase` / `InternalTestCluster`) run under sbt; if that framework cannot
run under sbt's test runner, nodes started directly (`MockNode`) in ScalaTest are acceptable. Cases:

- Create an `index.aspen.enabled` index (0 replicas, several shards): `index.store.type` is `aspen`, each shard's Aspen
  index exists under its name, nothing under the shard's local index path.
- Index, refresh, search, get: results as for a local index.
- Restart a node cleanly: its shards come back on it from their Aspen indexes, every acknowledged document present.
- Restart after a crash-like stop, with a short `leaseExpiry` set through the test plugin's options: the node's
  directories stop renewing and must not release their lock or lease. A clean node stop closes them, and
  `AspenDirectory.close` releases the fence and deletes the lease, so the test plugin's directories ignore `close` once
  `stopLeaseRenewal` has been called (a test-only wrapper; no library change; my call). The shard recovers once the
  lease expires, without `retry_failed`, and the test checks it did wait.
- Relocation refused: an exclude filter or a reroute move leaves the shards where they are, with the decider's
  explanation.
- Delete the index: every shard's Aspen index is deleted, and the custom metadata entry removed. Also with a shard
  unassigned at deletion time, and across a cluster-manager failover after the deletion.
- Settings: enabled with another store type, and the aspen store type without enabled, are refused.

Plus `sbt pluginZip` and `scripts/check-plugin-loads.sh` as before, and the permission run above.

## Design.md and Todo.txt

In the same change: Design.md's "The store plugin" section becomes the implemented description (settings and their
defaults, naming, deletion, the restart path, the lease wait, the relocation refusal, operational requirements: every
node that hosts Aspen shards or may be elected needs the client settings), the "OpenSearch fork" section gains the
data-location extension point, the status line and route-B table are updated, and the known deletion gap (if left)
goes under open work. Todo.txt item 1 is removed and later items renumbered; item 2 gains "lift the relocation refusal"
and item 2 or 3 "allocate a lost primary on any node".

## Left to the builder

Class names; where each validation runs; the setting names and allocator format; eager or lazy client creation; how
the test client is injected; how the data-location decision is carried into `IndexShard`; the exact backoff of the
lease wait; closing the deletion gap or recording it; which "real Aspen system" the permission run uses.
