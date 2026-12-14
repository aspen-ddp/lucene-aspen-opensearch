# Writer Failover in Seconds Implementation Plan

> **For agentic workers:** REQUIRED SUB-SKILL: Use superpowers:subagent-driven-development (recommended) or superpowers:executing-plans to implement this plan task-by-task. Steps use checkbox (`- [ ]`) syntax for tracking.

**Goal:** A promoted Aspen shard takes `write.lock` at once instead of waiting out the crashed primary's lease,
because lucene-aspen's fence orders takeovers by a fencing token and the plugin uses the primary term as that token.

**Architecture:** lucene-aspen (`../lucene-aspen`) stores a `token` in each fence and adds
`AspenDirectory.setLockToken`. Every takeover compares the caller's token with the fence's: a higher token takes the
lock without a lease check, a lower one is refused at once (`LockSuperseded`), and an equal one follows today's
rules. The plugin sets the shard's primary term as the token before each of its two `write.lock` takes:
`AspenPrimaryEngine.fenceOtherWriters` and `AspenTranslogProvider.createNewHistory`. No OpenSearch change.

**Tech Stack:** Scala 3, sbt, ScalaPB protobuf, Lucene 10.6.1, the OpenSearch fork's 3.11.0-SNAPSHOT jars, and Aspen's
in-memory test fixtures.

**Spec:** `docs/superpowers/specs/2026-12-14-writer-failover-design.md`

## Global Constraints

- lucene-aspen stays agnostic: no OpenSearch names or concepts in its code or docs. The token is "an opaque fencing
  token ordering takeovers".
- Follow `../lucene-aspen/CLAUDE.md` for library work. Run `sbt publishLocal` in `../lucene-aspen` after the library
  tasks, before any plugin task builds.
- Every behaviour change updates `docs/Design.md` in the same commit: lucene-aspen's for library tasks, this repo's
  for plugin tasks.
- Token 0 everywhere must behave exactly as today. Existing tests in both repos pass unchanged, except the plugin
  assertions Task 4 inverts.
- `format_version` is not bumped. The proto field is `uint64 token = 5`, and a fence without it reads token 0.
- `setLockToken` refuses a negative token, or one lower than the directory's current token, with
  `IllegalArgumentException`.
- A lower token is refused whether the fence is released or not, whatever its owner's lease, and with `reclaimOwn`.
- Scala 3 quiet syntax with indented if/then/else. Plugin code goes under `io.github.aspen_ddp.lucene.opensearch`.
- Test bounds follow the rule in commit ff7470e: bound what the design promises, not how fast a loaded in-memory
  Aspen system runs.
- Commits end with `Co-Authored-By: Claude Opus 5.5 <noreply@anthropic.com>`. lucene-aspen commits are made in
  `../lucene-aspen`.

## Review Focus

1. **A lower token against a released fence.** After a higher-term writer released the lock (clean close), a
   lower-term writer must still be refused at once, not take the released fence. Test in Task 1.
2. **A takeover racing a release.** The old holder's `close` (`release`) and a higher-token takeover both write at
   the revision read. Whichever wins, the fence must end owned by the higher token, or released with the higher token.
   A release must never erase the token. Test in Task 1.
3. **`lockWait` and `LockSuperseded`.** `obtainFence` must not retry `LockSuperseded`, even when `lockWait` is long.
   A refused obtain must return in well under a second. Test in Task 2.
4. **A directory reused across terms.** The same shard directory serves a replica and then a promoted primary, and
   its token is raised on promotion. Raising it while no lock is held, then obtaining, must use the new token. Test in
   Task 2.
5. **The engine at the old term after a break.** Its next write must fail and fail its engine, with no acknowledgement
   and the document absent from the new engine. Test in Task 3.

---

### Task 1: The fencing token in the fence (lucene-aspen)

**Files:**
- Modify: `../lucene-aspen/src/main/protobuf/lucene_aspen.proto` (message `FenceState`)
- Modify: `../lucene-aspen/src/main/scala/io/github/aspen_ddp/lucene/impl/Records.scala:110-119`
- Modify: `../lucene-aspen/src/main/scala/io/github/aspen_ddp/lucene/Errors.scala`
- Modify: `../lucene-aspen/src/main/scala/io/github/aspen_ddp/lucene/impl/Fence.scala` (`obtain`, `takeover`,
  `canTake`, `releaseIfAt`, `AspenLock.release`)
- Test: `../lucene-aspen/src/test/scala/io/github/aspen_ddp/lucene/impl/FenceSuite.scala`,
  `../lucene-aspen/src/test/scala/io/github/aspen_ddp/lucene/impl/RecordsSuite.scala`

**Interfaces:**
- Produces: `FenceState(epoch: Long, owner: UUID, released: Boolean, token: Long = 0)`.
- Produces: `class LockSuperseded(msg: String) extends LockObtainFailedException(msg)`, public in package
  `io.github.aspen_ddp.lucene`, documented as "a lock whose fence a higher token has taken: never obtainable with
  this token".
- Produces: `Fence.obtain(index, lockName, leases, options, reclaimOwn: Boolean = false, token: Long = 0)`. The new
  parameter goes last, so existing callers keep compiling.

- [ ] **Step 1: Write the failing tests.** Add these to `FenceSuite`, using its `started`, `fence`, `stalled` and
  `opts` helpers. "At once" means the returned future completes before `opts.leaseExpiry` (1 s) has passed, measured
  with `System.nanoTime`.
  - `"a higher token takes a lock held under a live lease at once"`: `a` obtains with token 1 and keeps renewing; `b`
    obtains with token 2 at once. The fence is `owner == b.instanceId`, `token == 2`, epoch bumped. A guarded
    transaction on `a`'s holder aborts, as in the existing `"a transaction guarded by a stale FenceHolder aborts"`.
  - `"a lower token is refused at once with LockSuperseded"`, in three cases, each failing `LockSuperseded` at once
    with the fence unchanged:
    - `a` holds the lock at token 2 under a live lease, and `b` obtains with token 1.
    - `a` held the lock at token 2 and closed it (released), and `b` obtains with token 1.
    - `a` held the lock at token 2 and then stalled until its lease expired, and `b` obtains with token 1.
  - `"a lower token is refused even for the owner's reclaimOwn"`: `a` holds the lock at token 2, its release fails or
    it is simply not closed, and `a` obtains again with `reclaimOwn = true, token = 1`. It fails `LockSuperseded`.
  - `"an equal token follows the lease rules"`: `a` holds the lock at token 3 under a live lease, so `b` at token 3
    fails `LockHeldElsewhere`. After `a` stalls until its lease expires, `b` at token 3 succeeds.
  - `"release keeps the token"`: obtain at token 5 and close; the fence has `released == true` and `token == 5`.
    Also `releaseIfAt` on a held token-5 fence leaves `token == 5`.
  - `"racing takeovers with different tokens leave the higher one holding"`: `a` holds the lock at token 1 under a
    live lease. `b` (token 2) and `c` (token 3) obtain concurrently. `c` succeeds; `b` fails `LockSuperseded` (if `c`
    committed first) or succeeds and is then superseded. Either way the final fence has `token == 3` and owner `c`.
  - `"a release racing a higher-token takeover never drops the token"`: `a` holds at token 1; concurrently `a`'s
    `AspenLock.close()` and `b`'s obtain at token 2. Whichever commits first, `b` succeeds, and the fence ends with
    `owner == b`, `token == 2` and `released == false`. If the release came first, `b` took the released fence; if the
    takeover came first, the release found the fence moved and did nothing.

  In `RecordsSuite`:
  - `"a FenceState written without a token reads token 0"`: serialise
    `codec.FenceState(FormatVersion, 4, uuidBytes(u), false)` without setting field 5; `FenceState.fromArray` gives
    `token == 0`.
  - The round-trip of `FenceState(4, u, false, 7)` keeps `token == 7`.

- [ ] **Step 2: Run them and see them fail.** Run `sbt 'testOnly *FenceSuite *RecordsSuite'` in `../lucene-aspen`.
  Expected: compilation errors (no `token` parameter, no `LockSuperseded`).

- [ ] **Step 3: Implement.**
  - Proto: `uint64 token = 5;` in `FenceState`, with the comment `// fencing token: orders takeovers, 0 if never set`.
  - `Records.FenceState` gets `token: Long = 0`, written and read; `Initial` keeps token 0.
  - `Errors.scala` gets `LockSuperseded`.
  - In `takeover`, after the `sent` check, a fence with `current.token > token` fails
    `StopRetrying(new LockSuperseded(s"Lock $lockName of index ${index.name} was taken with token ${current.token},
    above $token"))`. `canTake` is consulted only when the tokens are equal; `token > current.token` is allowed with no
    lease read. The takeover writes `FenceState(current.epoch + 1, leases.instanceId, released = false, token)`.
  - The lost-lease check stays first, as today.
  - `releaseIfAt` and `AspenLock.release` already copy `current` with `released = true`, so they keep the token. Leave
    them as they are, but verify it with the test.
  - Update `Fence.obtain`'s scaladoc for the three-way ordering.

- [ ] **Step 4: Run them and see them pass.** Run `sbt 'testOnly *FenceSuite *RecordsSuite'`. Expected: all pass.
  Then run `sbt test`; everything passes.

- [ ] **Step 5: Commit** in `../lucene-aspen`: `feat: fences carry a fencing token that orders takeovers`.

### Task 2: `AspenDirectory.setLockToken`, docs and publishing (lucene-aspen)

**Files:**
- Modify: `../lucene-aspen/src/main/scala/io/github/aspen_ddp/lucene/AspenDirectory.scala:127-170` (`obtainFence`,
  `obtainLock`, the new setter)
- Modify: `../lucene-aspen/docs/Design.md`: "Storage model" (the `locks` table row), "Writing and committing" (the
  fence bullets from "Each lock is a fence object" through `lockWait`), and "Deletion and reader leases" (a takeover
  by token leaves the old lease alone)
- Test: `../lucene-aspen/src/test/scala/io/github/aspen_ddp/lucene/AspenDirectorySuite.scala`

**Interfaces:**
- Consumes: `Fence.obtain(..., token)` and `LockSuperseded` from Task 1.
- Produces: `AspenDirectory.setLockToken(token: Long): Unit` and `AspenDirectory.lockToken: Long`. The getter is for
  tests and callers. The value is `@volatile`, starts at 0, and is read by every `obtainLock`.

- [ ] **Step 1: Write the failing tests** in `AspenDirectorySuite`, beside the `lockWait` tests at lines 170-233 and
  using their setup:
  - `"a higher lock token takes write.lock from a live writer at once, and the old writer is fenced"`: directory `a`
    (token 1) opens an `IndexWriter`, commits, opens an `AspenLog` and an `AspenNrtPublisher`. Directory `b` (token 2,
    `lockWait = 10.seconds`) runs `obtainLock(write.lock)` in under 1 s. Then the following each fail with
    `WriterFenced` somewhere in their cause chain: `a`'s next `IndexWriter.commit`, its `AspenLog.append`, its
    publisher's `maybeRefreshBlocking`, and its lock's `ensureValid`.
  - `"a lower lock token is refused at once despite lockWait"`: `a` holds the lock at token 2. `b`, at token 1 with
    `lockWait = 10.seconds`, throws `LockSuperseded` in under 1 s.
  - `"a token raised between locks is used by the next obtainLock"`: directory `b` at token 1 obtains and closes the
    lock. Then `a` (token 1) takes it, keeps renewing and holds it. `b.setLockToken(2)`, and `b`'s next `obtainLock`
    succeeds at once (with a 10 s `lockWait`, in under 1 s).
  - `"setLockToken refuses a negative or decreasing token"`: `setLockToken(-1)` throws `IllegalArgumentException`;
    `setLockToken(3)` then `setLockToken(2)` throws `IllegalArgumentException`; `setLockToken(3)` again is fine.
  - `"after a takeover by token, files the old writer's readers hold are not reclaimed while its lease lives"`: `a`
    commits a segment and opens a `DirectoryReader`. `b` takes the lock at token 2, deletes the segment through a new
    `IndexWriter` (`deleteAll` + commit) and runs a reclaim pass (the obtain runs one; trigger another as
    `ReclaimerSuite` does). `a`'s reader still reads every document.
  - `"directories that never set a token behave as before"`: covered by the existing `lockWait` tests running
    unchanged.

- [ ] **Step 2: Run them and see them fail.** Run `sbt 'testOnly *AspenDirectorySuite'`. Expected: compilation errors
  (no `setLockToken`).

- [ ] **Step 3: Implement.** Add `setLockToken`/`lockToken` with a scaladoc that states the ordering and the
  monotonic rule. `obtainFence` passes `token = lockToken`, read once per `obtainLock` call, so a retry loop uses one
  token. Its retry `catch` stays on `LockHeldElsewhere` only, so `LockSuperseded` propagates at once. Update the
  `obtainLock` scaladoc. Update lucene-aspen's `docs/Design.md` per the Files list, in its own style: the token's
  meaning, how it is set, the three-way order, that a lower token is never waited on, that release keeps the token,
  that token 0 everywhere is the old behaviour, and that a takeover by token leaves the old instance's lease, and so
  its readers' files, alone.

- [ ] **Step 4: Run them and see them pass.** Run `sbt 'testOnly *AspenDirectorySuite'`, then `sbt test`. Expected:
  all pass.

- [ ] **Step 5: Publish.** Run `sbt publishLocal` in `../lucene-aspen`. Expected: `published lucene-aspen_3` lines
  for 0.1-SNAPSHOT.

- [ ] **Step 6: Commit** in `../lucene-aspen`:
  `feat: AspenDirectory.setLockToken orders write.lock takeovers by token`.

### Task 3: The plugin sets the primary term as the lock token

**Files:**
- Modify: `src/main/scala/io/github/aspen_ddp/lucene/opensearch/AspenPrimaryEngine.scala:20-35,135-147` (class
  scaladoc, `fenceOtherWriters`)
- Modify: `src/main/scala/io/github/aspen_ddp/lucene/opensearch/AspenTranslogProvider.scala:34-50`
  (`createNewHistory`)
- Modify: `src/main/scala/io/github/aspen_ddp/lucene/opensearch/AspenNode.scala:22-30` (`lockWait`'s comment: it now
  matters only for equal terms, an aborted hand-off whose target died holding the lock)
- Modify: `docs/Design.md` and `Todo.txt` (below)
- Test: `src/test/scala/io/github/aspen_ddp/lucene/opensearch/AspenEngineCrashSuite.scala`,
  `src/test/scala/io/github/aspen_ddp/lucene/opensearch/AspenTranslogProviderSuite.scala`

**Interfaces:**
- Consumes: `AspenDirectory.setLockToken(token: Long)` and `LockSuperseded` (Task 2, via `sbt publishLocal`), and
  `AspenTranslogProvider.aspenDirectoryOf(store)`.

- [ ] **Step 1: Write the failing tests.**
  - In `AspenEngineCrashSuite`, `"an engine at a higher term takes write.lock from a live engine at once, which is
    fenced"`. Built like `withTakeover`, but `a` keeps renewing its lease (no `stopLeaseRenewal`), the old fixture runs
    at `primaryTerm` 1 and the new one at 2, and the new engine is opened directly, not through
    `openOnceLeaseExpires`, with `lockWait` long (10 s). Assert:
    - the new engine opens in under `fast.leaseExpiry`;
    - every write the old engine acknowledged before is found in the new engine;
    - the old engine's next `index` throws with `WriterFenced` in its causes, and that document is not found in the
      new engine after a refresh;
    - the old engine is failed (its `FailureRecorder` has a failure).
  - In `AspenEngineCrashSuite`, `"an engine at a lower term fails at once with EngineCreationFailureException"`: with
    an engine at term 2 open, open one at term 1 (same `lockWait` of 10 s). `EngineCreationFailureException` is
    thrown in under 1 s, with `LockSuperseded` in its causes, and the term-2 engine keeps indexing.
  - In `AspenTranslogProviderSuite`, `"createNewHistory at a lower term than the lock's fails LockSuperseded"`: after
    an engine at term 2 has taken and released the lock, `createNewHistory(..., primaryTerm = 1, ...)` throws
    `LockSuperseded`; at term 2 it succeeds.

- [ ] **Step 2: Run them and see them fail.** Run
  `sbt 'testOnly *AspenEngineCrashSuite *AspenTranslogProviderSuite'`. Expected: the new tests fail. The opens wait
  for the lease or time out; the lower term is not refused.

- [ ] **Step 3: Implement.**
  - `fenceOtherWriters` calls
    `AspenTranslogProvider.aspenDirectoryOf(config.getStore).setLockToken(config.getPrimaryTermSupplier.getAsLong)`
    before its `obtainLock`, inside the existing `try`. An `IllegalArgumentException` from the setter (a term lower
    than one this directory already used) is also turned into `EngineCreationFailureException`.
  - `createNewHistory` calls `dir.setLockToken(primaryTerm)` before `obtainLock`.
  - Update the scaladocs: the takeover is at once when the term is higher, today's wait applies when it is equal, and
    a lower term is refused.

- [ ] **Step 4: Update the docs.**
  - `docs/Design.md`, section "Copy-free replicas, promotion and relocation":
    - the opening paragraph's "failover without waiting ... is `Todo.txt` item 1";
    - the "new primary fences the old one" bullet: the token is the term, the first take is at once on promotion, and
      the second is at once because the terms are equal;
    - the "Promotion" bullet: no lease wait, an alive-but-partitioned old primary is fenced at once;
    - the "Relocation" bullet's aborted hand-off: equal terms, so the lease wait stays;
    - the "Failure modes" and "Known limitations" entries;
    - the section title's status stays "(implemented)".
  - `docs/Design.md` elsewhere:
    - "A different replication model" (the losing-a-primary paragraph near line 90);
    - "Key trade-offs" (drop "Failover waits for the lease");
    - the store plugin's restart text, wherever it says a restarted node waits out the lease;
    - line 18's "Fast failover is planned".
  - Add a short subsection or bullet listing the case table from the spec (promotion, partitioned primary, restart,
    relocation, aborted hand-off, stale lower term).
  - `Todo.txt`: remove item 1, renumber (lost-primary allocation becomes item 1, caches 2, upstream 3), and fix the
    intro paragraph's item references and the numbers `docs/Design.md` cites (`Todo.txt` item 2 becomes 1, item 4
    becomes 3). Add to the intro's list of what is built: "writer failover in seconds (takeovers ordered by primary
    term; 'Promotion')". Under "Needs from lucene-aspen" in the intro, mention the fencing token, as the copy-free
    replicas change is mentioned.

- [ ] **Step 5: Run them and see them pass.** Run
  `sbt 'testOnly *AspenEngineCrashSuite *AspenTranslogProviderSuite *AspenPrimaryEngineSuite'`. Expected: all pass,
  including the existing equal-term takeover tests, which still wait for the lease.

- [ ] **Step 6: Commit:** `feat: take write.lock ordered by primary term, so promotion does not wait for the lease`.

### Task 4: Promotion and restart without the lease wait (cluster tests)

**Files:**
- Modify: `src/test/scala/io/github/aspen_ddp/lucene/opensearch/AspenPromotionSuite.scala`
- Modify: `src/test/scala/io/github/aspen_ddp/lucene/opensearch/AspenRestartSuite.scala:78-112`
- Modify: `docs/Design.md`, the measured figures and suite descriptions these tests back

**Interfaces:**
- Consumes: the behaviour from Task 3. No new production code, unless Step 2 finds that a path's term is not higher
  (see Step 2).

- [ ] **Step 1: Change the tests.**
  - `AspenPromotionSuite`:
    - Set `LeaseExpiry` to 30 seconds (the default), with `leaseRenewInterval` at 5 s, and `lockWait` at
      `LeaseExpiry + leaseRenewInterval`, as `AspenNode` sets it.
    - Replace `PromotionLimit` with `PromotionLimit = 20.seconds`: detection, the close, the replay and marking the
      crashed copy stale, under load, with no lease. Its comment says so and that it must stay below `LeaseExpiry`.
    - In `"no failed allocation across the promotion"`, replace the assertions that the takeover waited
      (`waits.head should be >= 1.second`, `took should be >= ...`) with:
      - `waits should have size 2`;
      - `waits.max should be < 1.second`;
      - `took should be < LeaseExpiry`.
    - Rename `"searches on surviving replicas keep succeeding while the old primary's lease runs out"` to `"... while a
      replica is promoted"`, and `"a promoted replica keeps serving its published point while it waits for
      write.lock"` to `"... while it becomes primary"`. Keep their assertions; they now cover the takeover and replay
      window.
    - Update the class scaladoc.
    - Add `"a promoted replica takes over while the old primary's lease is still live"`. Crash the primary's node with
      its lease still live (as `crashAndPromote` does), and assert the promoted primary acknowledged its first write
      before the crashed node's lease could have expired: `took < LeaseExpiry - leaseRenewInterval`.
  - `AspenRestartSuite`, `"a node restarted after a crash recovers its shards once the lease expires, without
    retry_failed"`:
    - Rename it to `"a node restarted after a crash recovers its shards without waiting for its lease, and without
      retry_failed"`.
    - Replace `sinceCrash should be >= 2500.millis` and `waits.max should be >= 1.second` with
      `waits.max should be < 1.second`, keeping the failed-allocation and document-count assertions.

- [ ] **Step 2: Run them.** Run `sbt 'testOnly *AspenPromotionSuite *AspenRestartSuite'`. Expected: all pass. If the
  restart test still waits, the restarted primary's term was not higher. Check `IndexMetadataUpdater` in
  `../OpenSearch` for when a primary's term is incremented, and record the finding:
  - If OpenSearch keeps the term for a primary recovered on the same node, the restart path keeps the lease wait.
    Restore that test's original wait assertions, and state the exception in `docs/Design.md` and in this plan's
    final report.
  - Do not change OpenSearch for this.

- [ ] **Step 3: Run the regression suites.** Run `sbt test`. Expected: all pass, `AspenRelocationSuite` included,
  unchanged. Its aborted hand-off with a dead target still waits about one lease, since the terms are equal.

- [ ] **Step 4: Update the docs.** In `docs/Design.md`, update every figure and suite description these tests back:
  - `AspenPromotionSuite`'s description under "new primary fences" and "Promotion";
  - the restart text;
  - any "waits out the lease" left in the promotion paths.

- [ ] **Step 5: Run the real-system check.** Run `sbt pluginZip`, then `scripts/check-plugin-aspen.sh` as its usage
  line asks. Expected: it ends with its success line. If it needs a real Aspen system that is not available here, say
  so in the report rather than skipping silently.

- [ ] **Step 6: Commit:** `test: promotion and restart take write.lock at once; docs record failover without the
  lease`.
