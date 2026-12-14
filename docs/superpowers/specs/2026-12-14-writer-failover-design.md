# Writer failover in seconds: design

Date: 2026-12-14. `Todo.txt` item 1. Status: designed, not built. Calls the spec made, which the user can revisit, are
marked *(Spec's call)*.

## Intent

When an Aspen shard's primary crashes, the cluster manager promotes a replica within moments, but the promoted copy
cannot write until the crashed primary's `write.lock` lease expires: `Fence.obtain` refuses a takeover while the
holder's lease is live, and the plugin waits up to `lockWait` (`leaseExpiry` plus one renewal interval, about 35 s by
default). Throughout that wait the shard takes no writes. OpenSearch's own remote-backed storage promotes in seconds,
and this item closes that gap.

The wait buys nothing for safety. Every metadata-changing writer transaction, reclaimer pass, NRT publish and
`AspenLog` append shares a revision lock on the fence at the revision its own takeover committed at. Once the fence
moves, the old writer can change nothing and its in-flight appends are never acknowledged. The lease protects only
the liveness of a writer that might still be alive. OpenSearch has already decided that question: promotion bumps the
shard's primary term, and the term is exactly the ordering of who should write.

So the fence stores a **fencing token**, and the plugin uses the primary term as that token. A takeover with a higher
token than the fence's takes the lock at once. One with a lower token is refused at once. An equal one follows
today's rules. Aspen then enforces OpenSearch's invariant, that a lower term never writes over a higher one, in the
same transaction as the takeover.

## Goals

- A promoted replica takes `write.lock` without waiting for the crashed primary's lease. Failover time becomes the
  cluster manager's detection, plus the takeover, plus the translog replay.
- A primary that is still alive but was replaced (partitioned from the cluster manager while still reaching Aspen) is
  fenced at once by the promoted copy. Today it keeps renewing its lease, the promotion fails after `lockWait`, and the
  shard is reallocated.
- A writer with a lower primary term than the fence's never takes `write.lock`, even after the holder's lease
  expires. It is refused at once, not after `lockWait`.
- A primary allocated after a full cluster restart takes the lock at once, without waiting out its old lease.
  OpenSearch gives such a primary a higher term.
- No change for writers with the same term: a relocation hand-off and an aborted hand-off behave exactly as today.
- In lucene-aspen, a general feature: an opaque fencing token on the fence, supplied by the directory's user. A user
  that never sets a token (token 0 everywhere) sees exactly today's behaviour.

## Non-goals

- **Allocating a lost primary on any node** (`Todo.txt` item 2, next). Once it lands, its newly allocated primary
  gets a higher term and so benefits from this item without further change.
- Changing lease defaults or lease timing. Leases still protect readers' open files and liveness for writers with the
  same token.
- Faster failure detection in OpenSearch (fault detection, `cluster.fault_detection.*`). That stays as configured.

## Anti-goals

- Losing an acknowledged write. Every acknowledged write is a fenced `AspenLog` append made before its
  acknowledgement, and the new primary replays the whole log above the last commit, as today.
- A writer with a lower term changing anything once a higher term has taken the fence.
- Freeing files that the old instance's readers still have open. Breaking a lock does not touch the old instance's
  lease, so the reclaimer keeps its registrations until that lease expires on its own.
- Any change for lucene-aspen users that never set a token.

## Constraints

- lucene-aspen stays agnostic of its users. The token is a plain `Long` ordering takeovers, with no mention of
  OpenSearch. The change follows lucene-aspen's `CLAUDE.md` (its tests, its `docs/Design.md`) and is published with
  `sbt publishLocal` before the plugin uses it.
- Stored format changes are acceptable (the user's decision). The new protobuf field reads as 0 in fences written
  before it, so no migration is needed.
- Crash-only: nothing new depends on a clean close.
- No OpenSearch change is needed. The engine's primary term supplier already gives the promoted term when the engine
  is reset: `IndexShard.updateShardState` runs `resetEngineToGlobalCheckpoint` inside `bumpPrimaryTerm`, after
  asserting `getOperationPrimaryTerm() == newPrimaryTerm`.

## Approaches considered

1. **Plugin-side term check with a plain `breakLock`.** The plugin reads the holder's last recorded term (from the
   translog's `GlobalCheckpointRecord` or the published `aspen.primary_term`), and breaks the lock if its own term is
   higher. Library change: `breakLock(name)` with no lease check. Rejected: reading the term and breaking the lock are
   separate steps, so a newer primary can take over in between and be broken by an older one.
2. **A token that only matters when breaking.** `breakLock(name, token)` succeeds if the token is higher than the
   stored one. Ordinary `obtainLock` ignores tokens. The plugin tries the break, then falls back to a waiting
   `obtainLock`. Rejected: a writer with a lower term can still take the lock the ordinary way once a lease expires,
   so the term protects only the break.
3. **A token that orders every takeover (chosen).** The directory carries a token, and every `obtainLock` compares it
   with the fence's in the takeover's own transaction: higher takes the lock at once, lower is refused at once, equal
   follows today's rules. The cost is a little more API surface (per-directory state that changes when the shard is
   promoted). Chosen by the user because it is airtight and mirrors OpenSearch's primary-term rule completely.

## Design

### lucene-aspen: the fencing token

**Stored format.** `FenceState` (`src/main/protobuf/lucene_aspen.proto`) gains `uint64 token = 5`, and the Scala
`FenceState` (`impl/Records.scala`) gains `token: Long`. `FenceState.Initial` has token 0. A fence written before the
field reads token 0. *(Spec's call: `format_version` is not bumped, since an added proto3 field with default 0 is
read correctly by both old and new code, and old code never runs against an index a new writer took over.)* The
`locks` row of the "Storage model" table in lucene-aspen's Design.md lists the token.

**Setting it.** `AspenDirectory.setLockToken(token: Long): Unit` sets the token every later `obtainLock` of the
directory uses. It defaults to 0. A negative token, or one lower than the directory's current token, is
`IllegalArgumentException` *(Spec's call: monotonic, as its intended use is an increasing term, and a decrease is
always a caller bug)*. A lock already held keeps the token it was taken with. A read-only view (`CheckpointView`,
mirror views) has no locks, and the setter belongs to `AspenDirectory` only. The token applies to every lock name the
directory obtains. Only `write.lock` fences anything, so in practice it orders writers.

**Ordering takeovers.** `Fence.obtain` takes the caller's token. Its `takeover`, reading the fence (settled) as
today, decides in this order:

1. This instance's lease is lost: fails `LockObtainFailedException` at once, as today. A freed fence (forced
   `AspenIndex.delete`) fails as today.
2. **Caller's token < fence's token:** fails at once with a new `LockSuperseded`, a `LockObtainFailedException` that is
   not `LockHeldElsewhere`. `obtainFence`'s `lockWait` loop does not retry it. This holds whether or not the fence is
   released and whoever owns it, `reclaimOwn` included: once a higher token has taken the fence, no lower one ever
   takes it again.
3. **Caller's token > fence's token:** takes the lock without reading leases.
4. **Equal tokens:** today's rule, `released`, or `reclaimOwn` and owned by this instance, or the owner's lease absent
   or expired. Otherwise `LockHeldElsewhere`, retried within `lockWait`.

A takeover writes `FenceState(epoch + 1, instanceId, released = false, token = caller's token)` at the revision read,
as today, so two racing takeovers cannot both win. The loser re-reads and decides again: refused if the winner's token
is higher, `LockHeldElsewhere` if it is equal. Recognising an unknown outcome by the revisions sent is unchanged.
`AspenLock.close` and `Fence.releaseIfAt` keep the fence's token when they mark it released.

**What the broken holder sees.** Exactly what a holder taken over after its lease expired sees today. Its next guarded
transaction (commit, reclaimer pass, publish, log append) aborts and surfaces as `WriterFenced`, and `ensureValid`
throws `WriterFenced`. Appends in flight fail and are never acknowledged. Its lease is untouched and keeps renewing
while the instance is alive, so the new writer's reclaimer does not free files its readers registered.

**Documentation.** lucene-aspen's Design.md, under "Writing and committing", describes the token: how it is set, the
three-way ordering, that a lower token is never waited on, and that token 0 everywhere is the old behaviour. Its
"Deletion and reader leases" section notes that a takeover by token leaves the old lease alone.

**Tests (lucene-aspen).** In the suites that cover `Fence` and `AspenDirectory` locking:
- A higher token takes a lock held under a live, renewing lease at once (well within one renewal interval, with
  `lockWait` large). The old holder's commit, `AspenLog` append, NRT publish and reclaimer pass then fail
  `WriterFenced`, and its `ensureValid` throws.
- A lower token is refused at once with `LockSuperseded`, even with a large `lockWait`, even when the fence is released
  or the holder's lease has expired, and even for `reclaimOwn`.
- Equal tokens behave as today: wait for the lease, take a released fence at once.
- Release keeps the token. A fence written without the field reads token 0, and token 0 everywhere behaves as before.
- Two racing takeovers with different tokens: exactly one wins, and the lower one ends refused.
- After a takeover by token, files the old instance's readers registered are not reclaimed while its lease lives.
- `setLockToken` refuses a negative or decreasing token.

### Plugin: the primary term as the token

- **`AspenPrimaryEngine.fenceOtherWriters`** sets the shard directory's token to
  `config.getPrimaryTermSupplier.getAsLong` (on the `AspenDirectory` found as `AspenTranslogProvider.aspenDirectoryOf`
  finds it), then takes and releases `write.lock` as today. The `IndexWriter`'s own obtain then finds a released fence
  with an equal token and takes it at once. `LockSuperseded` is an `IOException`, so it already becomes
  `EngineCreationFailureException`.
- **`AspenTranslogProvider.createNewHistory`** sets the token to its `primaryTerm` argument before its `obtainLock`.
  It is the other place the plugin takes `write.lock`.
- **`lockWait` stays** `leaseExpiry + leaseRenewInterval` (`AspenNode`). It now applies only when the term is equal: an
  aborted relocation hand-off whose target died holding the lock. Its comment in `AspenNode` is updated.

What each case becomes:

| Case | Terms | Behaviour |
|------|-------|-----------|
| Promotion after the primary's node crashed | new > old | Takes the lock at once, then replays the translog |
| Promotion while the old primary is alive but partitioned | new > old | Takes the lock at once; the old primary's next write fails `WriterFenced` and fails its engine |
| Primary allocated after a full cluster restart | new > old | Takes the lock at once |
| Relocation hand-off | equal | Source released the lock; target takes it at once, as today |
| Aborted hand-off, target died holding the lock | equal | Source waits out the target's lease, as today |
| An engine created from a stale cluster state, lower term | new < old | `EngineCreationFailureException` at once; the shard fails and the cluster manager acts on current state |

The last row is a node with an older cluster state building a primary engine after a newer primary took the lock.
It is the reason the token is checked on every takeover.

**Documentation (this repo).** In `docs/Design.md`:
- "Copy-free replicas, promotion and relocation": the fence and Promotion bullets describe the term-ordered takeover
  and drop the lease wait. The "taking the lock twice" text explains that the second take is at once because of the
  equal term.
- "A different replication model": the losing-a-primary paragraph.
- "Known limitations" and "Key trade-offs": drop the failover-waits-for-the-lease entries.
- The restart text under the store plugin, if it mentions the lease wait.
- Mark the work implemented, and move `Todo.txt` item 1 out (item 2 becomes item 1).

**Tests (plugin).**
- `AspenPromotionSuite` with default-length leases (30 s), or at least leases far longer than the bound: after the
  primary's node crashes, the promoted primary acknowledges a write in a bound well below `leaseExpiry`, the bound
  reflecting what the design promises (detection plus takeover plus replay), not how fast the in-memory Aspen system
  runs. Every acknowledged write is kept. The existing assertion that the takeover waited at least the lease is
  inverted.
- An engine-level test (`AspenPrimaryEngineSuite` or `AspenEngineCrashSuite`): an engine at term t+1 created while an
  engine at term t is alive and writing takes the lock at once, and the old engine's next write fails and fails that
  engine, with nothing it failed acknowledged. An engine at term t-1 created afterwards fails with
  `EngineCreationFailureException` at once.
- `AspenRestartSuite`: after a full restart, the primary opens without waiting out the old lease, if the suite's
  restart gives it a higher term (the builder confirms OpenSearch does so in that path).
- The relocation suites pass unchanged, the aborted hand-off with the dead target included (equal terms still wait).
- `scripts/check-plugin-aspen.sh` against a real Aspen system, as for every change touching the store or engine.

## Left to the builder

- Exact names (`setLockToken`, `LockSuperseded`) and where the token is threaded through `Fence.obtain` and
  `obtainFence`.
- Test timings and bounds, following the last commit's rule: bound what the design promises, not how fast a loaded
  in-memory Aspen system runs.
- Confirming that `createNewHistory`'s `primaryTerm` is the shard's current term in each path that calls it (store
  bootstrap, snapshot restore), and that a full-restart primary gets a higher term.
