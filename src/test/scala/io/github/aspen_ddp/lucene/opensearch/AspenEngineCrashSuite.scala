package io.github.aspen_ddp.lucene.opensearch

import io.github.aspen_ddp.lucene.{AspenDirectory, AspenIndex, DirectoryOptions, LockSuperseded, LogOptions}
import io.github.aspen_ddp.lucene.WriterFenced
import org.apache.lucene.index.Term
import org.scalatest.Assertion
import org.apache.lucene.search.TermQuery
import org.apache.lucene.store.{AlreadyClosedException, LockObtainFailedException}
import org.opensearch.index.engine.{Engine, EngineCreationFailureException, InternalEngine}
import org.opensearch.index.mapper.{IdFieldMapper, Uid}
import org.opensearch.index.translog.Translog
import org.opensearch.index.translog.listener.TranslogEventListener
import org.opensearch.threadpool.{TestThreadPool, ThreadPool}

import java.io.IOException
import java.util.concurrent.{ConcurrentLinkedQueue, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger
import java.util.stream.Stream
import scala.concurrent.{Await, ExecutionContext, Future, blocking}
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*
import scala.util.Try

/** Crash and takeover at the engine level: a primary's engine on directory `a` stops renewing its lease without
  * closing (a crashed node), and an engine on directory `b`, over the same Aspen index, opens once the lease expires
  * and recovers from the Aspen translog
  */
class AspenEngineCrashSuite extends AspenOpenSearchSuite:
  /** Short leases. Not shorter than 3 s: a directory whose renewals all fail for `leaseExpiry` has lost its lease and
    * fails its writer, and with every suite running at once this suite's in-memory Aspen system has stalled renewals
    * for 1.5 s
    */
  private val fast = DirectoryOptions(leaseRenewInterval = 100.millis, leaseExpiry = 3.seconds,
    reclaimInterval = 1.hour, reclaimGrace = Duration.Zero, ioTimeout = 20.seconds, holder = "engine-crash")

  private def open(index: AspenIndex): AspenDirectory = AspenDirectory.open(index, fast)(using executionContext)

  /** Records the failures reported to the engine's translog event listener */
  private final class FailureRecorder extends TranslogEventListener:
    val failures = new ConcurrentLinkedQueue[Exception]()
    override def onFailure(reason: String, ex: Exception): Unit = failures.add(ex)

  /** The old engine's side of a takeover */
  private final case class Old(fixture: EngineFixture, engine: InternalEngine, listener: FailureRecorder)

  /** Opens a bootstrapped shard's engine on `a` with `provider` and runs `before` on it, crashes it (stops `a`'s lease
    * renewal without closing anything), opens an engine on `b` with the old engine's last synced global checkpoint as
    * its global checkpoint (as `IndexShard` loads it before opening the engine) once the lease expires, and runs
    * `after` on both. Checks no local translog file was written, then closes everything
    */
  private def withTakeover[T](durability: Translog.Durability, provider: AspenTranslogProvider = AspenTranslogProvider())
                             (before: (EngineFixture, InternalEngine) => T)
                             (after: (T, Old, EngineFixture, InternalEngine) => Unit): Future[Assertion] =
    for
      index <- newIndex()
      _ <- blockingly:
        val pool = new TestThreadPool("aspen-engine-crash")
        val a = open(index)
        val b = open(index)
        val oldFixture = EngineFixture(a, pool, durability, provider)
        val newFixture = EngineFixture(b, pool, durability)
        try
          // Bootstrapped through a default provider: `provider`'s options (a long linger) are for the engine only
          val boot = EngineFixture(a, pool, durability)
          try boot.bootstrap()
          finally boot.close()
          val failures = FailureRecorder()
          val oldEngine = oldFixture.openEngine(failures)
          try
            val result = before(oldFixture, oldEngine)
            a.stopLeaseRenewal()
            val uuid = oldEngine.translogManager().getTranslogUUID
            newFixture.globalCheckpoint.set(
              newFixture.provider.readLastSyncedGlobalCheckpoint(newFixture.shard.context, uuid))
            val newEngine = openOnceLeaseExpires(newFixture)
            try
              after(result, Old(oldFixture, oldEngine, failures), newFixture, newEngine)
              assert(oldFixture.shard.translogFiles.isEmpty, "the old engine wrote local translog files")
              assert(newFixture.shard.translogFiles.isEmpty, "the new engine wrote local translog files")
            finally newEngine.close()
          finally Try(oldEngine.close())
        finally
          oldFixture.close()
          newFixture.close()
          ThreadPool.terminate(pool, 10, TimeUnit.SECONDS)
          Try(a.close())
          Try(b.close())
    yield succeed

  /** Opens an engine on `fixture`'s shard, retrying while the crashed writer's lease still holds `write.lock`, so the
    * takeover happens as soon as the lease expires (checked against Aspen's clock, not the test's)
    */
  private def openOnceLeaseExpires(fixture: EngineFixture): InternalEngine =
    val deadline = System.nanoTime() + 10.seconds.toNanos
    def attempt(): InternalEngine =
      try fixture.openEngine()
      catch
        case e: Exception if causes(e).exists(_.isInstanceOf[LockObtainFailedException]) &&
          System.nanoTime() < deadline =>
          Thread.sleep(50)
          attempt()
    attempt()

  /** `e` and its causes and suppressed exceptions, recursively */
  private def causes(e: Throwable): Seq[Throwable] =
    if e == null then Seq.empty
    else e +: (causes(e.getCause) ++ e.getSuppressed.toSeq.flatMap(causes))

  /** Indexes `count` documents `doc-<from>` onwards from `threads` threads, flushing once before `doc-<flushAt>` with
    * the global checkpoint raised to the persisted local checkpoint, and raising the global checkpoint to
    * `checkpointAt`'s value before its document. The global checkpoint only rises, as a primary's does. Gives the ids
    * acknowledged with their translog locations, and fails if any thread failed
    */
  private def indexConcurrently(fixture: EngineFixture, engine: InternalEngine, from: Int, count: Int,
                                flushAt: Option[Int], checkpointAt: Option[(Int, Long)] = None,
                                threads: Int = 8): Seq[(String, Translog.Location)] =
    def raise(gcp: Long): Unit = fixture.globalCheckpoint.accumulateAndGet(gcp, math.max): Unit
    val next = AtomicInteger(from)
    val acked = new ConcurrentLinkedQueue[(String, Translog.Location)]()
    val errors = new ConcurrentLinkedQueue[Throwable]()
    val workers = (0 until threads).map: _ =>
      new Thread(() =>
        try
          var n = next.getAndIncrement()
          while n < from + count do
            if flushAt.contains(n) then
              raise(engine.getPersistedLocalCheckpoint)
              engine.flush(true, true)
            checkpointAt.filter(_._1 == n).foreach((_, gcp) => raise(gcp))
            val result = fixture.index(engine, s"doc-$n")
            acked.add((s"doc-$n", result.getTranslogLocation))
            n = next.getAndIncrement()
        catch case e: Throwable => errors.add(e): Unit
      )
    workers.foreach(_.start())
    workers.foreach(_.join(120000))
    errors.asScala.headOption.foreach(e => throw e)
    acked.asScala.toVector

  private def found(engine: InternalEngine, id: String): Boolean =
    val get = new Engine.Get(true, false, id, new Term(IdFieldMapper.NAME, Uid.encodeId(id)))
    val result = engine.get(get, (source, scope) => engine.acquireSearcher(source, scope))
    try result.exists()
    finally result.close()

  private def maxSeqNo(engine: InternalEngine): Long = engine.getSeqNoStats(-1).getMaxSeqNo

  atest("every acknowledged operation survives a crash without a flush"):
    // Each batch lingers 5 s before it commits, longer than the takeover takes once the engine stops renewing its
    // lease (3 s): an op acknowledged before it is durable would still be in a lingering batch at the crash, fenced
    // when that batch commits, and missing on the new engine. No sync follows the indexing; only each ack's own. With
    // 20 threads each waiting for its ack, 40 documents take about 2 batches (the async test covers a flush)
    val provider = AspenTranslogProvider(LogOptions(linger = 5.seconds))
    withTakeover(Translog.Durability.REQUEST, provider) { (fixture, engine) =>
      // Every sync covering an op from doc-36 on is enqueued after the global checkpoint is raised to 30, so carries it
      val acked = indexConcurrently(fixture, engine, 0, 40, flushAt = None, checkpointAt = Some((36, 30L)),
        threads = 20)
      (acked.map(_._1), engine.translogManager().getLastSyncedGlobalCheckpoint)
    } { (result, old, fixture, engine) =>
      val (acked, lastSynced) = result
      acked.size shouldBe 40
      acked.filterNot(found(engine, _)) shouldBe empty
      lastSynced shouldBe 30
      maxSeqNo(engine) shouldBe 39
      engine.getPersistedLocalCheckpoint shouldBe maxSeqNo(engine)
      engine.translogManager().getLastSyncedGlobalCheckpoint shouldBe lastSynced
    }

  atest("async: everything synced before the crash survives; of the rest, a prefix of the log may"):
    withTakeover(Translog.Durability.ASYNC) { (fixture, engine) =>
      val synced = indexConcurrently(fixture, engine, 0, 150, flushAt = Some(100))
      fixture.globalCheckpoint.set(140)
      engine.translogManager().syncTranslog()
      val lastSynced = engine.translogManager().getLastSyncedGlobalCheckpoint
      val unsynced = indexConcurrently(fixture, engine, 150, 50, flushAt = None)
      (synced.map(_._1), unsynced, lastSynced)
    } { (result, old, fixture, engine) =>
      val (synced, unsynced, lastSynced) = result
      synced.size shouldBe 150
      lastSynced shouldBe 140
      synced.filterNot(found(engine, _)) shouldBe empty
      // Unsynced ops may be lost, but only from the first one fenced on: batches commit in log order. This is the
      // honest property, but probably never exercised by an actual loss: with linger 0 every batch commits long before
      // the 3 s lease runs out, so all of them survive. It is not coverage of lost writes
      val survived = unsynced.sortBy(_._2).map((id, _) => found(engine, id))
      survived.dropWhile(identity).filter(identity) shouldBe empty
      // Docs 0 to 149 have seqNos 0 to 149, all synced
      engine.getPersistedLocalCheckpoint should be >= 149L
      engine.translogManager().getLastSyncedGlobalCheckpoint shouldBe lastSynced
    }

  atest("the old engine can neither append nor commit after the takeover"):
    withTakeover(Translog.Durability.REQUEST) { (fixture, engine) =>
      indexConcurrently(fixture, engine, 0, 20, flushAt = None).map(_._1)
    } { (acked, old, fixture, engine) =>
      val failure = intercept[Exception](old.fixture.index(old.engine, "zombie"))
      val tragic = old.engine.translogManager().getTragicExceptionIfClosed
      assert(tragic != null, "the old translog has no tragic exception")
      assert(causes(tragic).exists(_.isInstanceOf[WriterFenced]), s"not fenced: $tragic")
      assert(causes(failure).contains(tragic), s"the failure $failure is not the tragic exception")
      intercept[AlreadyClosedException](old.engine.flush(true, true))
      engine.refresh("test")
      val searcher = engine.acquireSearcher("test")
      try searcher.count(new TermQuery(new Term(IdFieldMapper.NAME, Uid.encodeId("zombie")))) shouldBe 0
      finally searcher.close()
      found(engine, "zombie") shouldBe false
      acked.filterNot(found(engine, _)) shouldBe empty
    }

  atest("a fenced batch reaches the event listener, becomes the tragic exception and closes the translog"):
    withTakeover(Translog.Durability.REQUEST) { (fixture, engine) =>
      fixture.index(engine, "doc-0")
    } { (_, old, fixture, engine) =>
      val manager = old.engine.translogManager()
      intercept[Exception](old.fixture.index(old.engine, "zombie"))
      val tragic = manager.getTragicExceptionIfClosed
      assert(causes(tragic).exists(_.isInstanceOf[WriterFenced]), s"not fenced: $tragic")
      assert(old.listener.failures.asScala.exists(causes(_).contains(tragic)),
        s"the event listener was not told of the tragic exception: ${old.listener.failures}")
      val later = Seq[() => Unit](
        () => manager.syncTranslog(),
        () => manager.add(new Translog.NoOp(1, 1, "later")),
        () => manager.getTranslogStats,
        () => manager.newChangesSnapshot(0, 0, false))
      later.foreach: call =>
        val e = intercept[AlreadyClosedException](call())
        e.getCause shouldBe tragic
    }

  for closed <- List(false, true) do
    val how = if closed then "was closed before its batch failed" else "broke before its sync was asked for"
    atest(s"a write whose translog $how is not acknowledged"):
      // ASYNC only so that the test asks for the syncs itself, at the worst moment
      withTakeover(Translog.Durability.ASYNC) { (fixture, engine) =>
        val location = fixture.index(engine, "doc-0").getTranslogLocation
        engine.translogManager().ensureTranslogSynced(Stream.of(location))
        location
      } { (durable, old, fixture, engine) =>
        val manager = old.engine.translogManager()
        val lost = old.fixture.index(old.engine, "zombie").getTranslogLocation
        if closed then
          manager.close()
        else
          // The log breaks on its own: the fenced writer's batch fails with nobody waiting for it
          val deadline = 10.seconds.fromNow
          while Try(old.fixture.index(old.engine, "zombie-2")).isSuccess do
            assert(deadline.hasTimeLeft(), "the old engine was not fenced")
            Thread.sleep(20)
        // Not AlreadyClosedException, on which IndexShard acknowledges the write
        val failure = intercept[IOException](manager.ensureTranslogSynced(Stream.of(lost)))
        assert(causes(failure).exists(_.isInstanceOf[WriterFenced]), s"not fenced: $failure")
        found(engine, "zombie") shouldBe false
        // What was durable before is acknowledged
        manager.ensureTranslogSynced(Stream.of(durable)) shouldBe false
      }

  /** An engine opening while the old writer still holds `write.lock`, as a promoted replica's does. Directory `b` waits
    * up to 10 s for the lock; its wrapper records the first wait's start, with the stack, so the old engine works on
    * (indexing doc-10 to doc-39 with `REQUEST` durability and syncing, and with `flushDuringWait` committing and
    * trimming its translog after doc-29) while the new one is known to be waiting, inside its construction. The old
    * engine's translog stays unbroken until its lease lapses; then the new engine opens and must hold every operation,
    * with its checkpoints at seq no 39, and go on at 40. The old writer stays fenced: it can neither append nor commit
    */
  private def openWhileOldWriterWorks(flushDuringWait: Boolean): Future[Assertion] =
    for
      index <- newIndex()
      _ <- blockingly:
        val pool = new TestThreadPool("aspen-engine-crash")
        val a = open(index)
        val b = AspenDirectory.open(index, fast.copy(lockWait = 10.seconds))(using executionContext)
        val waiting = new java.util.concurrent.CountDownLatch(1)
        @volatile var waitStack: Seq[StackTraceElement] = Seq.empty
        val waiter = new org.apache.lucene.store.FilterDirectory(b):
          override def obtainLock(name: String): org.apache.lucene.store.Lock =
            if name == AspenDirectory.WriteLock && waiting.getCount > 0 then
              waitStack = Thread.currentThread.getStackTrace.toSeq
              waiting.countDown()
            super.obtainLock(name)
        val oldFixture = EngineFixture(a, pool, Translog.Durability.REQUEST)
        val newFixture = EngineFixture(waiter, pool, Translog.Durability.REQUEST)
        try
          oldFixture.bootstrap()
          val failures = FailureRecorder()
          val oldEngine = oldFixture.openEngine(failures)
          try
            (0 until 10).foreach(i => oldFixture.index(oldEngine, s"doc-$i"))
            val uuid = oldEngine.translogManager().getTranslogUUID
            newFixture.globalCheckpoint.set(
              newFixture.provider.readLastSyncedGlobalCheckpoint(newFixture.shard.context, uuid))
            val opening = Future(blocking(newFixture.openEngine()))(using ExecutionContext.global)
            assert(waiting.await(10, TimeUnit.SECONDS), "the new engine never asked for write.lock")
            assert(waitStack.exists(_.getClassName.startsWith(classOf[AspenPrimaryEngine].getName)),
              s"the new engine waited for write.lock outside its construction: ${waitStack.mkString("\n")}")
            // The new engine waits; the old writer's lease is live
            (10 until 30).foreach(i => oldFixture.index(oldEngine, s"doc-$i"))
            oldFixture.globalCheckpoint.set(oldEngine.getPersistedLocalCheckpoint)
            oldEngine.translogManager().syncTranslog()
            if flushDuringWait then
              oldEngine.flush(true, true)
            (30 until 40).foreach(i => oldFixture.index(oldEngine, s"doc-$i"))
            assert(!opening.isCompleted, s"the new engine opened while the old lease was live: ${opening.value}")
            assert(oldEngine.translogManager().getTragicExceptionIfClosed == null)
            assert(failures.failures.isEmpty, s"the old translog failed: ${failures.failures}")
            oldEngine.ensureOpen()
            a.stopLeaseRenewal()
            val newEngine = Await.result(opening, 30.seconds)
            try
              (0 until 40).map(i => s"doc-$i").filterNot(found(newEngine, _)) shouldBe empty
              maxSeqNo(newEngine) shouldBe 39
              newEngine.getProcessedLocalCheckpoint shouldBe 39
              newEngine.getPersistedLocalCheckpoint shouldBe 39
              fixtureIndexAfterTakeover(newFixture, newEngine)
              // The new engine's takeover, release and IndexWriter's own obtain leave the old writer fenced
              val append = intercept[Exception](oldFixture.index(oldEngine, "zombie"))
              assert(causes(append).exists(_.isInstanceOf[WriterFenced]), s"the old append was not fenced: $append")
              intercept[AlreadyClosedException](oldEngine.flush(true, true))
              found(newEngine, "zombie") shouldBe false
              assert(oldFixture.shard.translogFiles.isEmpty && newFixture.shard.translogFiles.isEmpty,
                "an engine wrote local translog files")
            finally newEngine.close()
          finally Try(oldEngine.close())
        finally
          oldFixture.close()
          newFixture.close()
          ThreadPool.terminate(pool, 10, TimeUnit.SECONDS)
          Try(a.close())
          Try(b.close())
    yield succeed

  atest("an engine waiting for write.lock touches the old writer's translog only once it holds the lock"):
    openWhileOldWriterWorks(flushDuringWait = false)

  atest("an engine waiting for write.lock reads the commit the old writer made meanwhile"):
    openWhileOldWriterWorks(flushDuringWait = true)

  /** The new engine indexes and syncs after its takeover, continuing the sequence numbers */
  private def fixtureIndexAfterTakeover(fixture: EngineFixture, engine: InternalEngine): Unit =
    fixture.index(engine, "after-takeover")
    found(engine, "after-takeover") shouldBe true
    maxSeqNo(engine) shouldBe 40
    engine.getPersistedLocalCheckpoint shouldBe 40

  /** An engine at `oldTerm` on directory `a`, which keeps renewing its lease, indexes doc-0 to doc-9; then `body` runs
    * with a fixture at `newTerm` on directory `b` (`lockWait` 10 s) over the same index, with its global checkpoint
    * loaded, and the old side
    */
  private def withTerms(oldTerm: Long, newTerm: Long)(body: (Old, EngineFixture) => Unit): Future[Assertion] =
    for
      index <- newIndex()
      _ <- blockingly:
        val pool = new TestThreadPool("aspen-engine-crash")
        val a = open(index)
        val b = AspenDirectory.open(index, fast.copy(lockWait = 10.seconds))(using executionContext)
        val oldFixture = EngineFixture(a, pool, Translog.Durability.REQUEST)
        val newFixture = EngineFixture(b, pool, Translog.Durability.REQUEST)
        oldFixture.primaryTerm.set(oldTerm)
        newFixture.primaryTerm.set(newTerm)
        try
          oldFixture.bootstrap()
          val failures = FailureRecorder()
          val oldEngine = oldFixture.openEngine(failures)
          try
            (0 until 10).foreach(i => oldFixture.index(oldEngine, s"doc-$i"))
            val uuid = oldEngine.translogManager().getTranslogUUID
            newFixture.globalCheckpoint.set(
              newFixture.provider.readLastSyncedGlobalCheckpoint(newFixture.shard.context, uuid))
            body(Old(oldFixture, oldEngine, failures), newFixture)
          finally Try(oldEngine.close())
        finally
          oldFixture.close()
          newFixture.close()
          ThreadPool.terminate(pool, 10, TimeUnit.SECONDS)
          Try(a.close())
          Try(b.close())
    yield succeed

  atest("an engine at a higher term takes write.lock from a live engine at once, which is fenced"):
    withTerms(1L, 2L): (old, newFixture) =>
      val started = System.nanoTime()
      val newEngine = newFixture.openEngine()
      try
        val took = (System.nanoTime() - started).nanos
        // The design promises no wait for the lease or lockWait (10 s), not a speed
        assert(took < 5.seconds, s"the new engine took $took to open")
        (0 until 10).map(i => s"doc-$i").filterNot(found(newEngine, _)) shouldBe empty
        val failure = intercept[Exception](old.fixture.index(old.engine, "zombie"))
        assert(causes(failure).exists(_.isInstanceOf[WriterFenced]), s"not fenced: $failure")
        newEngine.refresh("test")
        found(newEngine, "zombie") shouldBe false
        assert(!old.listener.failures.isEmpty, "the old engine was not failed")
      finally newEngine.close()

  atest("an engine at a lower term fails at once with EngineCreationFailureException"):
    withTerms(2L, 1L): (old, newFixture) =>
      val started = System.nanoTime()
      val e = intercept[EngineCreationFailureException](newFixture.openEngine())
      assert((System.nanoTime() - started).nanos < 5.seconds, "the lower term waited for the lock")
      assert(causes(e).exists(_.isInstanceOf[LockSuperseded]), s"not LockSuperseded: $e")
      old.fixture.index(old.engine, "after-refusal")
      found(old.engine, "after-refusal") shouldBe true
      assert(old.listener.failures.isEmpty, s"the old engine failed: ${old.listener.failures}")
