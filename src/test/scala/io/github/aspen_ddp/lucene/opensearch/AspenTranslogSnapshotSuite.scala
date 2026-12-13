package io.github.aspen_ddp.lucene.opensearch

import io.github.aspen_ddp.lucene.{AspenDirectory, DirectoryOptions}
import org.opensearch.index.engine.InternalEngine
import org.opensearch.index.translog.{Translog, TranslogException, TranslogRecoveryRunner}
import org.opensearch.threadpool.{TestThreadPool, ThreadPool}

import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.TimeUnit
import scala.collection.mutable
import scala.concurrent.Future
import scala.concurrent.duration.*
import scala.util.Try

class AspenTranslogSnapshotSuite extends AspenOpenSearchSuite:
  private val opts = DirectoryOptions(leaseRenewInterval = 200.millis, leaseExpiry = 30.seconds,
    reclaimInterval = 1.hour, reclaimGrace = Duration.Zero, ioTimeout = 20.seconds, holder = "translog-snapshot")

  /** Runs `body` on a bootstrapped shard's fixture and recovered engine, then closes the engine, fixture and
    * directory
    */
  private def onEngine[T](body: (EngineFixture, InternalEngine) => T): Future[T] =
    for
      index <- newIndex()
      res <- blockingly:
        val dir = AspenDirectory.open(index, opts)(using executionContext)
        val pool = new TestThreadPool("aspen-translog-snapshot")
        val fixture = EngineFixture(dir, pool, Translog.Durability.REQUEST)
        try
          fixture.bootstrap()
          val engine = fixture.openEngine()
          try body(fixture, engine)
          finally engine.close()
        finally
          fixture.close()
          ThreadPool.terminate(pool, 10, TimeUnit.SECONDS)
          Try(dir.close())
    yield res

  private def op(id: String, seqNo: Long, term: Long): Translog.Index =
    new Translog.Index(id, seqNo, term, s"""{"id":"$id"}""".getBytes(UTF_8))

  /** The ops of `snapshot`, closing it */
  private def drain(snapshot: Translog.Snapshot): Vector[Translog.Operation] =
    try Iterator.continually(snapshot.next()).takeWhile(_ != null).toVector
    finally snapshot.close()

  /** A runner that records the sequence numbers it sees */
  private def recording(seen: mutable.Buffer[Long]): TranslogRecoveryRunner = snapshot =>
    val ops = Iterator.continually(snapshot.next()).takeWhile(_ != null).toVector
    seen ++= ops.map(_.seqNo)
    ops.size

  atest("recovery replays ops above the local checkpoint up to the bound"):
    onEngine: (fixture, engine) =>
      (0 until 5).foreach(i => fixture.index(engine, s"doc-$i"))
      fixture.globalCheckpoint.set(4)
      engine.translogManager().syncTranslog()
      engine.flush(true, true)
      (5 until 10).foreach(i => fixture.index(engine, s"doc-$i"))
      engine.close()
      val reopened = new InternalEngine(fixture.config)
      try
        reopened.getProcessedLocalCheckpoint shouldBe 4
        val seen = mutable.Buffer.empty[Long]
        reopened.translogManager().recoverFromTranslog(recording(seen), 4, 7) shouldBe 3
        seen.toSeq shouldBe Seq(5L, 6L, 7L)
        reopened.translogManager().ensureCanFlush()
        assertThrows[IllegalStateException](reopened.translogManager().recoverFromTranslog(recording(seen), 4, 7))
      finally reopened.close()

  atest("restoring local history replays every op above the processed checkpoint"):
    onEngine: (fixture, engine) =>
      (0 until 4).foreach(i => fixture.index(engine, s"doc-$i"))
      val seen = mutable.Buffer.empty[Long]
      engine.translogManager().restoreLocalHistoryFromTranslog(1, recording(seen)) shouldBe 2
      seen.toSeq shouldBe Seq(2L, 3L)

  atest("duplicates resolve to the highest term, then the later op"):
    onEngine: (fixture, engine) =>
      fixture.primaryTerm.set(2)
      val manager = engine.translogManager()
      manager.add(op("first", 3, 1))
      manager.add(op("second", 3, 2))
      manager.add(op("third", 3, 2))
      val snapshot = manager.newChangesSnapshot(0, Long.MaxValue, false)
      snapshot.totalOperations shouldBe 1
      drain(snapshot).map(_.asInstanceOf[Translog.Index].id) shouldBe Vector("third")

  atest("a trim marker drops older-term ops above the seqNo, only before it"):
    onEngine: (fixture, engine) =>
      val manager = engine.translogManager()
      (0 until 6).foreach(i => manager.add(op(s"doc-$i", i, 1)))
      fixture.primaryTerm.set(2)
      manager.trimOperationsFromTranslog(2, 2)
      manager.add(op("doc-6", 6, 1))
      drain(manager.newChangesSnapshot(0, Long.MaxValue, false)).map(_.seqNo) shouldBe Vector(0L, 1L, 2L, 6L)

  atest("trim markers survive a reload of the log"):
    onEngine: (fixture, engine) =>
      val manager = engine.translogManager()
      (0 until 6).foreach(i => manager.add(op(s"doc-$i", i, 1)))
      fixture.primaryTerm.set(2)
      manager.trimOperationsFromTranslog(2, 2)
      manager.add(op("doc-6", 6, 1))
      manager.syncTranslog()
      engine.close()
      val reopened = new InternalEngine(fixture.config)
      try
        val seen = mutable.Buffer.empty[Long]
        reopened.translogManager().recoverFromTranslog(recording(seen), -1, Long.MaxValue)
        seen.toSeq shouldBe Seq(0L, 1L, 2L, 6L)
      finally reopened.close()

  atest("trimming fails for a term not below the current one"):
    onEngine: (fixture, engine) =>
      val e = intercept[TranslogException](engine.translogManager().trimOperationsFromTranslog(2, 0))
      e.getCause shouldBe a[IllegalArgumentException]
      engine.translogManager().getTragicExceptionIfClosed shouldBe null

  atest("requiredFullRange fails on a gap"):
    onEngine: (fixture, engine) =>
      val manager = engine.translogManager()
      Seq(0L, 1L, 3L).foreach(s => manager.add(op(s"doc-$s", s, 1)))
      val e = intercept[IllegalStateException](manager.newChangesSnapshot(0, 3, true))
      e.getMessage should include("[2]")
      drain(manager.newChangesSnapshot(0, 1, true)).map(_.seqNo) shouldBe Vector(0L, 1L)

  atest("an open snapshot registers its first position until it is closed"):
    onEngine: (fixture, engine) =>
      val manager = engine.translogManager().asInstanceOf[AspenTranslogManager]
      val first = fixture.index(engine, "doc-0").getTranslogLocation
      fixture.index(engine, "doc-1")
      manager.oldestSnapshotPosition shouldBe None
      val snapshot = manager.newChangesSnapshot(0, Long.MaxValue, false)
      manager.oldestSnapshotPosition shouldBe Some(TranslogRecords.position(first))
      snapshot.next().seqNo shouldBe 0
      snapshot.close()
      manager.oldestSnapshotPosition shouldBe None

  atest("skipTranslogRecovery clears the pending flag"):
    onEngine: (fixture, engine) =>
      engine.close()
      val reopened = new InternalEngine(fixture.config)
      try
        assertThrows[IllegalStateException](reopened.translogManager().ensureCanFlush())
        reopened.translogManager().skipTranslogRecovery()
        reopened.translogManager().ensureCanFlush()
        succeed
      finally reopened.close()
