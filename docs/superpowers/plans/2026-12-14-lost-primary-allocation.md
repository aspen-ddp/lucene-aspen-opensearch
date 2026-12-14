# Allocating a lost primary on any node Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A `SHARED_STORE` primary with no active copy is allocated at once on any eligible node, unless the index
opts out with `index.shared_store.allocate_lost_primary: false`.

**Architecture:** In the OpenSearch fork, `PrimaryShardAllocator` declines responsibility for such primaries (as
`ReplicaShardAllocator` already does for shared-store replicas), so the balanced shards allocator places them; the
existing `IndexMetadataUpdater` raises the term and resets the in-sync set, and the plugin's existing
`EXISTING_STORE` recovery opens the Aspen index at the higher term. The plugin needs no code change: its suites that
test the "node returns" path opt out, a new suite tests the new path, and the docs are updated.

**Tech Stack:** OpenSearch fork (Java 21, Gradle, `OpenSearchAllocationTestCase`), plugin (Scala 3, sbt, ScalaTest
over in-process `TestCluster`).

**Spec:** `docs/superpowers/specs/2026-12-14-lost-primary-allocation-design.md`

## Global Constraints

- Fork changes go on `../OpenSearch` branch `lucene-on-aspen`, commits signed off (`git commit -s`), ending with
  `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>` before the `Signed-off-by` line, as earlier fork commits do.
- Setting key exactly `index.shared_store.allocate_lost_primary`; boolean; default `true`; `Property.IndexScope`,
  `Property.Dynamic`.
- Behaviour unchanged for every index that is not `SHARED_STORE`, and for `SHARED_STORE` with the setting `false`.
- In the reroute path, read the replication type and the setting raw from the index settings and never throw (as
  `UnassignedInfo.getNodeLeftDelayedTimeout` and `ReplicaShardAllocator.isSharedStore` do): on unless the raw value
  is exactly `"false"`.
- Only `EXISTING_STORE` primaries are affected; `SNAPSHOT` and `EMPTY_STORE` primaries and the allocation commands
  are unchanged.
- Fork contribution standards: spotless, javadoc on new public members, `@ExperimentalApi` on the new setting
  constants, `:server:japicmp` passing.
- After the fork change: `JAVA_HOME=<JDK 21 with javac> ./gradlew publishToMavenLocal localDistro` in `../OpenSearch`.
- Crash-only; a shard never needs a local file to recover.
- `docs/Design.md` updated in the same change as the plugin-side work (project `CLAUDE.md`).

## Review Focus

- A crashed node rejoining after its shard moved: it must not get the shard back as a second primary, nor delete the
  Aspen index while cleaning its local shard directory. Test in Task 2 (`the crashed node rejoins ...`).
- A live but partitioned old primary: fenced by the new primary's higher term. Already pinned by
  `AspenEngineCrashSuite` ("an engine at a higher term takes write.lock from a live engine at once, which is fenced");
  no new test, but the reviewer checks the new primary's term is always raised (`IndexMetadataUpdater.shardInitialized`).
- Turning the setting on for an index whose shard is already red: allocated on the reroute the settings update
  triggers. Test in Task 2 (`with allocate_lost_primary off ...`), and in Task 1 at the allocation level.
- A closed Aspen index whose node is lost: its shard is reallocated elsewhere and the index opens with every document.
  Test in Task 2 (`a closed index's shard ...`).
- A non-Aspen index in the same cluster with the setting set: unchanged (stays red). Test in Task 1
  (`testNonSharedStoreIndexIgnoresAllocateLostPrimary`).

---

### Task 1: Fork: shared-store primaries left to the shards allocator

**Files (in `../OpenSearch`):**
- Modify: `server/src/main/java/org/opensearch/cluster/metadata/IndexMetadata.java` (setting, next to
  `INDEX_REMOTE_STORE_AUTO_RESTORE_ENABLED_SETTING`)
- Modify: `server/src/main/java/org/opensearch/common/settings/IndexScopedSettings.java` (register it)
- Modify: `server/src/main/java/org/opensearch/gateway/PrimaryShardAllocator.java`
- Test: `server/src/test/java/org/opensearch/gateway/PrimaryShardAllocatorTests.java`
- Test: `server/src/test/java/org/opensearch/gateway/PrimaryShardBatchAllocatorTests.java`
- Create: `server/src/test/java/org/opensearch/cluster/routing/allocation/SharedStorePrimaryAllocationTests.java`

**Interfaces:**
- Produces: `IndexMetadata.SETTING_SHARED_STORE_ALLOCATE_LOST_PRIMARY = "index.shared_store.allocate_lost_primary"`;
  `IndexMetadata.INDEX_SHARED_STORE_ALLOCATE_LOST_PRIMARY_SETTING: Setting<Boolean>`;
  `PrimaryShardAllocator.isResponsibleFor(ShardRouting, RoutingAllocation)` (override of the
  `BaseGatewayShardAllocator` method added by the replica change).

- [ ] **Step 1: Write the failing allocator unit tests**

In `PrimaryShardAllocatorTests` (use `routingAllocationWithOnePrimaryNoReplicas(deciders, reason, extraIndexSettings,
State.OPEN, "allocId1")`; add a `fetchDataCalled` flag to its `TestAllocator.fetchData`, cleared by a
`getFetchDataCalledAndClean()` as `ReplicaShardAllocatorTests` has):
- `testSharedStorePrimaryIsLeftToTheShardsAllocator`: settings `index.replication.type: SHARED_STORE`, reason random
  of `CLUSTER_RECOVERED`/`NODE_LEFT`/`ALLOCATION_FAILED`; `testAllocator.addData(node1, "allocId1", randomBoolean())`
  (a valid in-sync copy exists). Assert `makeAllocationDecision(...) == AllocateUnassignedDecision.NOT_TAKEN`; after
  `allocateAllUnassigned`: `getFetchDataCalledAndClean() == false`, `routingNodesChanged() == false`,
  `unassigned().ignored()` empty, one unassigned shard.
- `testSharedStorePrimaryWithAllocateLostPrimaryOffWaitsForACopy`: as above plus
  `index.shared_store.allocate_lost_primary: false`, no data added. Assert one ignored shard with
  `getLastAllocationStatus() == AllocationStatus.NO_VALID_SHARD_COPY`.
- `testNonSharedStoreIndexIgnoresAllocateLostPrimary`: no replication type set (DOCUMENT),
  `allocate_lost_primary: true`, no data. Assert ignored with `NO_VALID_SHARD_COPY`.

In `PrimaryShardBatchAllocatorTests` (give `routingAllocationWithOnePrimary` an index-settings overload):
- `testSharedStorePrimaryIsIneligibleInABatch`: `SHARED_STORE`, `CLUSTER_RECOVERED`, `"allocId-0"`; run
  `batchAllocator.allocateUnassignedBatch(List.of(primary), allocation)`. Assert the shard is still unassigned, not
  ignored, and the batch allocator's `fetchData` saw it among the ineligible shards, not the eligible ones.
- `testAllocateUnassignedBatchOnTimeoutSkipsSharedStorePrimary`: as
  `testAllocateUnassignedBatchOnTimeoutWithMatchingPrimaryShards` but `SHARED_STORE`; assert `ignored()` is empty.

- [ ] **Step 2: Write the failing allocation-service tests**

`SharedStorePrimaryAllocationTests extends OpenSearchAllocationTestCase`, using `createAllocationService()` (its
`TestGatewayAllocator` wraps a real `PrimaryShardAllocator`). Fixture: nodes `node1`, `node2`; index `test`,
`SHARED_STORE`, 1 shard, 0 replicas; primary started on `node1`; then `node1` removed from the nodes and
`disassociateDeadNodes(state, true, "reroute")`.
- `testLostPrimaryIsAllocatedOnAnotherNode`: after the removal the primary is `INITIALIZING` on `node2`; its
  allocation id differs from the old one; `metadata.index("test").primaryTerm(0)` is greater than before; after
  `startInitializingShardsAndReroute`, `inSyncAllocationIds(0)` equals exactly the new id.
- `testLostPrimaryStaysUnassignedWithAllocateLostPrimaryOff`: index created with the setting `false`: after the
  removal the primary is unassigned and health for the index is RED. Then update the index metadata's setting to
  `true` (new `IndexMetadata.builder(...).settings(...)` with a bumped settings version) and `reroute`: the primary is
  `INITIALIZING` on `node2`.
- `testAllocateLostPrimaryIsDynamicIndexSetting`: `IndexScopedSettings.DEFAULT_SCOPED_SETTINGS.get(key)` is the new
  setting, `isDynamic()`, default `true`.

- [ ] **Step 3: Run the new tests to see them fail**

Run: `./gradlew :server:test --tests '*PrimaryShardAllocatorTests' --tests '*PrimaryShardBatchAllocatorTests' --tests '*SharedStorePrimaryAllocationTests'`
Expected: the new tests fail (compile error on the setting first; then the shared-store primary is ignored with
`NO_VALID_SHARD_COPY`).

- [ ] **Step 4: Add the setting**

In `IndexMetadata`: `SETTING_SHARED_STORE_ALLOCATE_LOST_PRIMARY` and
`INDEX_SHARED_STORE_ALLOCATE_LOST_PRIMARY_SETTING = Setting.boolSetting(key, true, Property.IndexScope,
Property.Dynamic)`, both `@ExperimentalApi`, javadoc saying it applies only to `SHARED_STORE` indices (ignored on
others), that with it on a primary with no active copy is placed on any eligible node at once, and with it off waits
for a node reporting its copy as other indices do. Register it in `IndexScopedSettings.BUILT_IN_INDEX_SETTINGS`.

- [ ] **Step 5: Decline responsibility in `PrimaryShardAllocator`**

Override `isResponsibleFor(ShardRouting, RoutingAllocation)`: `isResponsibleFor(shard)` and not
`allocatesLostPrimaryAnywhere(shard, allocation)`, a private static helper that is true when the shard's recovery
source is `EXISTING_STORE`, the index's raw `index.replication.type` is `SHARED_STORE`, and the raw setting value is not
`"false"`. `getInEligibleShardDecision` calls the two-argument form (this covers `PrimaryShardBatchAllocator`, which
filters ineligible shards before fetching, and the batch timeout path in `BaseGatewayShardAllocator`). Javadoc on the
override explains why: no copy of a shared-store shard holds data, so none is better than another and nothing is
worth waiting for.

- [ ] **Step 6: Run the new and neighbouring tests**

Run: `./gradlew :server:test --tests '*PrimaryShardAllocatorTests' --tests '*PrimaryShardBatchAllocatorTests' --tests '*SharedStorePrimaryAllocationTests' --tests '*ReplicaShardAllocatorTests' --tests '*ReplicaShardBatchAllocatorTests' --tests '*ShardsBatchGatewayAllocatorTests' --tests '*UnassignedInfoTests' --tests 'org.opensearch.cluster.routing.allocation.*'`
Expected: all pass.

- [ ] **Step 7: Check contribution standards**

Run: `./gradlew :server:spotlessApply :server:spotlessCheck :server:javadoc :server:japicmp :server:forbiddenApisMain :server:forbiddenApisTest`
Expected: BUILD SUCCESSFUL.

- [ ] **Step 8: Commit, with the reason for departing from upstream's design**

Title: `Allocate a lost shared-store primary on any node`. The body, in the style of e44bc58527b, covers:
- the gap (with no active copy, the primary allocator places an `EXISTING_STORE` primary only where a node reports an
  in-sync copy; for a shared store every node can open the one index, so the shard stays red for nothing);
- the change (the setting, its default and scope; the primary allocator declines responsibility; the balancer places
  the primary; `IndexMetadataUpdater` raises the term and resets the in-sync set to the new allocation id, keeping
  the history UUID; nothing is fetched, also in batch mode; the local shard state no longer steers placement);
- **why not upstream's auto-restore pattern** (#22904, `maybeAutoRestoreFromRemoteStore`): that design keeps the
  primary allocator responsible, fetches every node's shard state, prefers a node with a local copy, waits out the
  node-left delay, and converts the shard only on `NO_VALID_SHARD_COPY`, because a local copy is cheaper to recover
  than hydrating from the remote store. A shared-store copy holds no data on any node, so there is nothing to prefer
  or wait for: following it would add a fetch round across the cluster before every lost primary is placed, keep
  local state steering placement, and keep two paths where one serves. Declining responsibility matches what the
  fork already does for shared-store replicas. On by default with an opt-out, unlike upstream's opt-in, because a
  shared store is always fenced (the condition upstream's opt-in guards) and an opt-in would leave new clusters red;
- the tests.

```bash
git add -A server && git commit -s
```

- [ ] **Step 9: Publish the fork**

Run: `JAVA_HOME=<JDK 21 with javac> ./gradlew publishToMavenLocal localDistro`
Expected: BUILD SUCCESSFUL.

---

### Task 2: Plugin: suites, a lost-primary suite and the docs

**Files (in this repository):**
- Modify: `src/test/scala/io/github/aspen_ddp/lucene/opensearch/AspenRestartSuite.scala` (`aspenIndex`, and the
  `forced` index's settings, add `index.shared_store.allocate_lost_primary: false`)
- Modify: `src/test/scala/io/github/aspen_ddp/lucene/opensearch/AspenDeletionSuite.scala` (`aspenIndex`, same)
- Create: `src/test/scala/io/github/aspen_ddp/lucene/opensearch/AspenLostPrimarySuite.scala`
- Modify: `docs/Design.md`, `README.md`, `Todo.txt`

**Interfaces:**
- Consumes: the setting key `index.shared_store.allocate_lost_primary` (Task 1); `TestCluster` (`crashNode`,
  `startNode`, `nodeOf`, `waitForGreen`, `waitForStatus`, `clusterService`), `TestAspenSystems.writeLockWaits`.

- [ ] **Step 1: Opt the "node returns" suites out**

These suites test the path where the crashed or stopped node comes back (or where a shard must stay unassigned, or
a crashed lease must slow a deletion). With the new default their shards would move first. Add the opt-out as
described under Files, with a comment saying why.

- [ ] **Step 2: Run them to confirm they still pass**

Run: `sbt 'testOnly *AspenRestartSuite *AspenDeletionSuite'`
Expected: all pass.

- [ ] **Step 3: Write `AspenLostPrimarySuite`**

Three nodes, `restartOptions`-style short leases (`leaseRenewInterval = 200.millis, leaseExpiry = 3.seconds,
lockWait = 4.seconds`), an Aspen index of 3 shards, 0 replicas, `index.translog.durability: request`, 100 documents
indexed with `WAIT_UNTIL`; the victim node holds a shard and is not the cluster manager (helpers as in
`AspenRestartSuite`; copy them, as that suite does privately). Tests:
- `a crashed node's shards are allocated on the other nodes and keep every document`: register the
  failed-allocation listener as in the restart suite; `crashNode(victim)` without starting it again;
  `waitForGreen(index, 30.seconds)`; assert none of the victim's shards is on the victim; count is 100; the new
  primaries' `write.lock` waits (`TestAspenSystems.writeLockWaits` on the nodes now holding them) are all below
  `lockWait / 2`; green came less than `leaseExpiry - leaseRenewInterval` after the crash; no failed allocation;
  then a document indexed with `IMMEDIATE` is found by get.
- `the crashed node rejoins without getting its shards back as a second primary`: after the previous scenario reaches
  green, `startNode(victim)`; `waitForGreen`; count is 100; every shard has exactly one primary in the routing table;
  index one more document and count 101 (the Aspen index survived the rejoined node's local cleanup).
- `with allocate_lost_primary off a crashed node's shard stays red, and turning it on allocates it`: index created
  with the setting `false`; crash the victim; wait 5 s and assert the index is RED (`waitForStatus` would wait for a
  better status, so read `prepareHealth(index).get().getStatus`); update the setting to `true` with
  `prepareUpdateSettings`; `waitForGreen(index, 30.seconds)`; count is 100.
- `a closed index's shard is allocated on another node, and the index opens with every document`: close the index,
  wait green, crash the victim, wait green (closed index), open it, wait green, count is 100.

- [ ] **Step 4: Run the new suite**

Run: `sbt 'testOnly *AspenLostPrimarySuite'`
Expected: all pass (a failure here before Task 1 was published means the fork jars are stale: rerun Task 1 Step 9).

- [ ] **Step 5: Run the whole plugin test suite**

Run: `sbt test`
Expected: all pass.

- [ ] **Step 6: Update the docs**

- `docs/Design.md`:
  - "A different replication model", "Losing the primary's node": with no replica, the shard is allocated at once on
    any eligible node, at a higher term, taking `write.lock` at once and replaying the translog; the opt-out restores
    "red until its node returns". Remove the `Todo.txt` item 1 reference.
  - "OpenSearch fork": a new bullet, "Primary allocation for shared stores (implemented)", describing the setting,
    the allocator's responsibility check, what follows unchanged in OpenSearch, and why it departs from upstream's
    auto-restore (one or two sentences).
  - Store plugin, "Restarts": with the default, a crashed or stopped node's shards are allocated elsewhere at once
    and the restart path applies only with the opt-out (or when the node returns first); the local `_state` no longer
    steers placement.
  - "Allocation (implemented)": primaries too are placed by the deciders alone.
  - "Open work": drop the lost-primary item; the `Todo.txt` item number in "OpenSearch fork" becomes 2.
- `README.md`, row "Losing the primary's node": promotion is at once (higher term, no lease wait); with no replica,
  the shard is allocated on another node at once (`index.shared_store.allocate_lost_primary: false` to wait for the
  node instead).
- `Todo.txt`: remove item 1, renumber the others, update the intro (writer failover and lost-primary allocation built;
  the failover gap is closed) and item 3's (now 2) list of fork extension points to include primary allocation.

- [ ] **Step 7: Commit**

```bash
git add src/test docs README.md Todo.txt
git commit -m "feat: allocate a lost Aspen primary on any node (fork's index.shared_store.allocate_lost_primary)"
```
(with a body summarising the suites changed and why, ending with the `Co-Authored-By` line).
