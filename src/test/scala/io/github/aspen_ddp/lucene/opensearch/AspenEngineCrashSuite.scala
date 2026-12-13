package io.github.aspen_ddp.lucene.opensearch

import io.github.aspen_ddp.lucene.{AspenDirectory, AspenIndex, DirectoryOptions, WriterFenced}
import org.apache.lucene.index.Term
import org.scalatest.Assertion
import org.apache.lucene.search.TermQuery
import org.apache.lucene.store.{AlreadyClosedException, LockObtainFailedException}
import org.opensearch.index.engine.{Engine, InternalEngine}
import org.opensearch.index.mapper.{IdFieldMapper, Uid}
import org.opensearch.index.translog.Translog
import org.opensearch.index.translog.listener.TranslogEventListener
import org.opensearch.threadpool.{TestThreadPool, ThreadPool}

import java.util.concurrent.{ConcurrentLinkedQueue, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.Future
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*
import scala.util.Try

/** Crash and takeover at the engine level: a primary's engine on directory `a` stops renewing its lease without
  * closing (a crashed node), and an engine on directory `b`, over the same Aspen index, opens once the lease expires
  * and recovers from the Aspen translog
  */
class AspenEngineCrashSuite extends AspenOpenSearchSuite:
  private val fast = DirectoryOptions(leaseRenewInterval = 100.millis, leaseExpiry = 1500.millis,
    reclaimInterval = 1.hour, reclaimGrace = Duration.Zero, ioTimeout = 20.seconds, holder = "engine-crash")

  private def open(index: AspenIndex): AspenDirectory = AspenDirectory.open(index, fast)(using executionContext)

  /** Records the failures reported to the engine's translog event listener */
  private final class FailureRecorder extends TranslogEventListener:
    val failures = new ConcurrentLinkedQueue[Exception]()
    override def onFailure(reason: String, ex: Exception): Unit = failures.add(ex)

  /** The old engine's side of a takeover */
  private final case class Old(fixture: EngineFixture, engine: InternalEngine, listener: FailureRecorder)

  /** Opens a bootstrapped shard's engine on `a` and runs `before` on it, crashes it (stops `a`'s lease renewal without
    * closing anything), waits out the lease, opens an engine on `b` with the old engine's last synced global checkpoint
    * as its global checkpoint (as `IndexShard` loads it before opening the engine), and runs `after` on both. Checks no
    * local translog file was written, then closes everything
    */
  private def withTakeover[T](durability: Translog.Durability)(before: (EngineFixture, InternalEngine) => T)
                             (after: (T, Old, EngineFixture, InternalEngine) => Unit): Future[Assertion] =
    for
      index <- newIndex()
      _ <- blockingly:
        val pool = new TestThreadPool("aspen-engine-crash")
        val a = open(index)
        val b = open(index)
        val oldFixture = EngineFixture(a, pool, durability)
        val newFixture = EngineFixture(b, pool, durability)
        try
          oldFixture.bootstrap()
          val failures = FailureRecorder()
          val oldEngine = oldFixture.openEngine(failures)
          try
            val result = before(oldFixture, oldEngine)
            a.stopLeaseRenewal()
            Thread.sleep(2000)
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

  /** Opens an engine on `fixture`'s shard, retrying for a few seconds while the crashed writer's lease still holds
    * `write.lock`: the lease's expiry is checked against Aspen's clock, not the test's
    */
  private def openOnceLeaseExpires(fixture: EngineFixture): InternalEngine =
    val deadline = System.nanoTime() + 10.seconds.toNanos
    def attempt(): InternalEngine =
      try fixture.openEngine()
      catch
        case e: Exception if causes(e).exists(_.isInstanceOf[LockObtainFailedException]) &&
          System.nanoTime() < deadline =>
          Thread.sleep(200)
          attempt()
    attempt()

  /** `e` and its causes and suppressed exceptions, recursively */
  private def causes(e: Throwable): Seq[Throwable] =
    if e == null then Seq.empty
    else e +: (causes(e.getCause) ++ e.getSuppressed.toSeq.flatMap(causes))

  /** Indexes `count` documents `doc-<from>` onwards from 8 threads, flushing once before `doc-<flushAt>` with the
    * global checkpoint at the persisted local checkpoint. Gives the ids acknowledged, and fails if any thread failed
    */
  private def indexConcurrently(fixture: EngineFixture, engine: InternalEngine, from: Int, count: Int,
                                flushAt: Option[Int]): Seq[String] =
    val next = AtomicInteger(from)
    val acked = new ConcurrentLinkedQueue[String]()
    val errors = new ConcurrentLinkedQueue[Throwable]()
    val threads = (0 until 8).map: _ =>
      new Thread(() =>
        try
          var n = next.getAndIncrement()
          while n < from + count do
            if flushAt.contains(n) then
              fixture.globalCheckpoint.set(engine.getPersistedLocalCheckpoint)
              engine.flush(true, true)
            fixture.index(engine, s"doc-$n")
            acked.add(s"doc-$n")
            n = next.getAndIncrement()
        catch case e: Throwable => errors.add(e): Unit
      )
    threads.foreach(_.start())
    threads.foreach(_.join(120000))
    errors.asScala.headOption.foreach(e => throw e)
    acked.asScala.toVector

  private def found(engine: InternalEngine, id: String): Boolean =
    val get = new Engine.Get(true, false, id, new Term(IdFieldMapper.NAME, Uid.encodeId(id)))
    val result = engine.get(get, (source, scope) => engine.acquireSearcher(source, scope))
    try result.exists()
    finally result.close()

  private def maxSeqNo(engine: InternalEngine): Long = engine.getSeqNoStats(-1).getMaxSeqNo

  atest("every acknowledged operation survives a crash without a flush"):
    withTakeover(Translog.Durability.REQUEST) { (fixture, engine) =>
      val acked = indexConcurrently(fixture, engine, 0, 200, flushAt = Some(100))
      // Below the max seqNo: when the other threads race past 180 before the flush commits, that commit is unsafe,
      // the new engine trims back to the initial one and replays everything; otherwise it replays from the flush's
      fixture.globalCheckpoint.set(180)
      engine.translogManager().syncTranslog()
      (acked, engine.translogManager().getLastSyncedGlobalCheckpoint)
    } { (result, old, fixture, engine) =>
      val (acked, lastSynced) = result
      acked.size shouldBe 200
      lastSynced shouldBe 180
      acked.filterNot(found(engine, _)) shouldBe empty
      maxSeqNo(engine) shouldBe 199
      engine.getPersistedLocalCheckpoint shouldBe maxSeqNo(engine)
      engine.translogManager().getLastSyncedGlobalCheckpoint shouldBe lastSynced
    }

  atest("async: everything synced before the crash survives"):
    withTakeover(Translog.Durability.ASYNC) { (fixture, engine) =>
      val synced = indexConcurrently(fixture, engine, 0, 150, flushAt = Some(100))
      fixture.globalCheckpoint.set(140)
      engine.translogManager().syncTranslog()
      val lastSynced = engine.translogManager().getLastSyncedGlobalCheckpoint
      indexConcurrently(fixture, engine, 150, 50, flushAt = None)
      (synced, lastSynced)
    } { (result, old, fixture, engine) =>
      val (synced, lastSynced) = result
      synced.size shouldBe 150
      lastSynced shouldBe 140
      synced.filterNot(found(engine, _)) shouldBe empty
      maxSeqNo(engine) should be >= 149L
      engine.getPersistedLocalCheckpoint shouldBe maxSeqNo(engine)
      engine.translogManager().getLastSyncedGlobalCheckpoint shouldBe lastSynced
    }

  atest("the old engine can neither append nor commit after the takeover"):
    withTakeover(Translog.Durability.REQUEST) { (fixture, engine) =>
      indexConcurrently(fixture, engine, 0, 20, flushAt = None)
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
