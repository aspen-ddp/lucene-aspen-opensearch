# Allocating a lost primary on any node: design

Date: 2026-12-14. `Todo.txt` item 1. Status: designed, not built. Calls the spec made, which the user can revisit, are
marked *(Spec's call)*.

## Intent

With no replica, losing the node that holds an Aspen shard's primary leaves the shard red until that node returns, as
in stock OpenSearch. `PrimaryShardAllocator` places an `EXISTING_STORE` primary only on a node that reports an in-sync
copy (the node's `REMOTE` shard state); with none it answers `NO_VALID_SHARD_COPY`. But a shared-store copy is the one
Aspen index, which every node with a client can open, and writer failover (built) lets a primary at a higher term take
`write.lock` at once. So the shard can be served again from any node as soon as its node is gone.

## Goals

- A `SHARED_STORE` primary with no active copy is allocated at once on any eligible node, under the usual deciders,
  awareness and balancing, at a raised term, and takes `write.lock` without waiting for the old lease.
- Every acknowledged write is kept (the new primary replays the shared translog above the last commit, as a promotion
  and a restart do), and the shard comes back with no failed allocation.
- Nothing decides placement from the node's local `_state` file: it is no longer needed for Aspen shards to recover.
- On by default, with an opt-out per index for operators who want the old "wait for the node" behaviour (the user's
  decision).
- Indices of other replication types behave exactly as before.

## Non-goals

- Changing promotion: with an active replica, the replica is promoted as today.
- Stopping OpenSearch from writing `_state` for Aspen shards: it is still written, only no longer relied on.
- Snapshot-restore primaries (`SNAPSHOT` source) and new shards (`EMPTY_STORE`): their allocation is unchanged.
- The explicit allocation commands (`allocate_empty_primary`, `allocate_stale_primary`): unchanged.

## Anti-goals

- Two writers on one shard: a partitioned old primary must be fenced by the new one (the term ordering in the fence
  does this; the new primary's term is always higher).
- Losing an acknowledged write.
- Any change for indices that are not `SHARED_STORE`, or for shared-store indices with the setting off.

## Approaches

1. **The primary allocator steps aside (chosen).** `PrimaryShardAllocator` is not responsible for an unassigned
   `SHARED_STORE` primary with an `EXISTING_STORE` source while the setting is on, as `ReplicaShardAllocator` already
   is not for shared-store replicas. The balanced shards allocator places it like any new shard. No node is asked for
   its copies, and no local state steers placement.
2. **Upstream's auto-restore pattern (rejected).** Upstream's remote-store auto-restore (#22904,
   `BaseGatewayShardAllocator.maybeAutoRestoreFromRemoteStore`) keeps the primary allocator responsible, fetches every
   node's shard state, prefers a node reporting a copy, and only on `NO_VALID_SHARD_COPY` hands the shard to the
   balancer. For a shared store this buys nothing: no node's copy is better than another's, since none holds data. It
   costs every lost primary an extra fetch round across the cluster before allocation, keeps the local state steering
   placement, and leaves two paths (copy found, none found) where one serves. Upstream needs it because a local copy
   is cheaper to recover than a hydration from the remote store, and waits out the node-left delay for the same
   reason; neither holds here. The fork's commit message records this departure, for the upstream proposal.

## The design

- **Setting** *(Spec's call: name)*: `index.shared_store.allocate_lost_primary`, boolean, default `true`, index scope,
  dynamic, `@ExperimentalApi` on the constant. It only has an effect for `SHARED_STORE` indices and is accepted but
  ignored on others *(Spec's call: ignore rather than refuse, so templates may set it freely; documented)*. Read raw
  from the index settings in the reroute path, which must not throw on them, as the replica change does.
- **Allocator:** `PrimaryShardAllocator` overrides `isResponsibleFor(shard, allocation)`: the existing check, and not
  (shared store and setting on). `getInEligibleShardDecision` uses the two-argument form, so `PrimaryShardBatchAllocator`
  and `ShardsBatchGatewayAllocator` drop such shards from their batches and fetch nothing for them, and the batch
  timeout path skips them as it does shared-store replicas.
- **What follows, unchanged in OpenSearch:** the balancer initializes the primary with a fresh allocation id;
  `IndexMetadataUpdater` raises the term (any primary initialized from unassigned) and, since the id is not in the
  in-sync set, resets the set to that one id, keeping the history UUID; the shard's `EXISTING_STORE` recovery opens the
  Aspen index, replays the translog and takes `write.lock` at the raised term. A node that returns later with an old
  `REMOTE` state is ignored by both allocators. Turning the setting on for a red shard takes effect on the reroute the
  settings update triggers.
- **Plugin:** no code change expected; the plugin's indices get the default.

## Tests

- Fork (`PrimaryShardAllocatorTests`, `PrimaryShardBatchAllocatorTests`, and an allocation-service test): not
  responsible for a shared-store `EXISTING_STORE` primary with the setting on; responsible with it off, and for other
  indices; a node leaving with the only copy gets the primary initialized on another node at a raised term, in-sync set
  reset to the new id; nothing is fetched for such a shard in batch mode. Spotless, javadoc, `:server:japicmp`.
- Plugin (a new suite beside `AspenRestartSuite`): a node holding a zero-replica Aspen shard crashes; the shard turns
  green on another node without the node returning, with every acknowledged document, takes writes, and shows no failed
  allocation. With the setting off, the shard stays red until the node returns, then recovers as today.

## Documentation

`docs/Design.md`: the fork section gains the extension point; "Losing the primary's node" and the store plugin's
restart text describe the new behaviour and the opt-out; the `Todo.txt` reference is removed; Open work updated.
`Todo.txt`: item 1 removed. The README's operators' summary of replication differences mentions it; its "Losing the
primary's node" row also still says promotion waits for the lease (stale since writer failover) and is corrected in
the same change.

## Left to the builder

Test placement and names, the exact explain-API wording checked in tests, and whether the fork's change is one commit
or two (setting, then allocator). The fork commit message must give the reason for departing from upstream's
auto-restore design (Approaches, 2).
