package io.github.aspen_ddp.lucene.opensearch

import io.github.aspen_ddp.lucene.{AspenDirectory, AspenLogReader, DirectoryOptions, LogOptions}
import org.opensearch.index.engine.{InternalEngine, NoOpEngine}
import org.opensearch.index.translog.Translog
import org.opensearch.threadpool.{TestThreadPool, ThreadPool}

import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.TimeUnit
import scala.concurrent.Future
import scala.concurrent.duration.*
import scala.util.Try

class AspenTranslogTrimSuite extends AspenOpenSearchSuite:
  private val opts = DirectoryOptions(leaseRenewInterval = 200.millis, leaseExpiry = 30.seconds,
    reclaimInterval = 1.hour, reclaimGrace = Duration.Zero, ioTimeout = 20.seconds, holder = "translog-trim")

  /** Runs `body` on a bootstrapped shard's directory, fixture and recovered engine, then closes them */
  private def onEngine[T](body: (AspenDirectory, EngineFixture, InternalEngine) => T): Future[T] =
    onEngineWith(AspenTranslogProvider())(body)

  private def onEngineWith[T](provider: AspenTranslogProvider)
                             (body: (AspenDirectory, EngineFixture, InternalEngine) => T): Future[T] =
    for
      index <- newIndex()
      res <- blockingly:
        val dir = AspenDirectory.open(index, opts)(using executionContext)
        val pool = new TestThreadPool("aspen-translog-trim")
        val fixture = EngineFixture(dir, pool, Translog.Durability.REQUEST, provider)
        try
          fixture.bootstrap()
          val engine = fixture.openEngine()
          try body(dir, fixture, engine)
          finally engine.close()
        finally
          fixture.close()
          ThreadPool.terminate(pool, 10, TimeUnit.SECONDS)
          Try(dir.close())
    yield res

  private def op(id: String, seqNo: Long, term: Long): Translog.Index =
    new Translog.Index(id, seqNo, term, s"""{"id":"$id"}""".getBytes(UTF_8))

  /** The records of the translog log, decoded */
  private def records(dir: AspenDirectory): Seq[TranslogRecord] =
    val reader = AspenLogReader.open(dir, AspenTranslogProvider.LogName).get
    val cursor = reader.read(reader.start)
    try cursor.map((_, bytes) => TranslogRecords.decode(bytes)).toVector
    finally cursor.close()

  private def opSeqNos(dir: AspenDirectory): Seq[Long] = records(dir).collect { case OpRecord(o) => o.seqNo }

  /** The ops of `snapshot`, closing it */
  private def drain(snapshot: Translog.Snapshot): Vector[Translog.Operation] =
    try Iterator.continually(snapshot.next()).takeWhile(_ != null).toVector
    finally snapshot.close()

  /** Indexes docs 0..9, then flushes with the global checkpoint at 9, which makes the new commit the safe one */
  private def indexAndFlush(fixture: EngineFixture, engine: InternalEngine): Unit =
    (0 until 10).foreach(i => fixture.index(engine, s"doc-$i"))
    fixture.globalCheckpoint.set(9)
    engine.flush(true, true)

  atest("a flush trims ops at or below the safe commit's local checkpoint"):
    onEngine: (dir, fixture, engine) =>
      indexAndFlush(fixture, engine)
      engine.translogManager().getDeletionPolicy.getLocalCheckpointOfSafeCommit shouldBe 9
      engine.translogManager().trimUnreferencedTranslogFiles()
      opSeqNos(dir) shouldBe empty
      fixture.provider.readLastSyncedGlobalCheckpoint(fixture.shard.context,
        engine.translogManager().getTranslogUUID) shouldBe 9
      val stats = engine.translogManager().getTranslogStats
      stats.estimatedNumberOfOperations shouldBe 0
      stats.getTranslogSizeInBytes shouldBe 0

  atest("setMinSeqNoToKeep holds ops back"):
    onEngine: (dir, fixture, engine) =>
      // As RemoteFsTranslog's: the operations from this sequence number on are kept
      engine.translogManager().setMinSeqNoToKeep(3)
      indexAndFlush(fixture, engine)
      engine.translogManager().trimUnreferencedTranslogFiles()
      opSeqNos(dir) shouldBe (3L to 9L)
      assertThrows[IllegalArgumentException](engine.translogManager().setMinSeqNoToKeep(2))

  atest("an open snapshot holds the log"):
    onEngine: (dir, fixture, engine) =>
      (0 until 10).foreach(i => fixture.index(engine, s"doc-$i"))
      val snapshot = engine.translogManager().newChangesSnapshot(0, 9, false)
      fixture.globalCheckpoint.set(9)
      engine.flush(true, true)
      engine.translogManager().trimUnreferencedTranslogFiles()
      drain(snapshot).map(_.seqNo) shouldBe (0L to 9L)
      engine.translogManager().trimUnreferencedTranslogFiles()
      opSeqNos(dir) shouldBe empty

  atest("a trim marker that still applies survives the trim"):
    onEngine: (dir, fixture, engine) =>
      val manager = engine.translogManager()
      (0 to 5).foreach(i => manager.add(op(s"doc-$i", i, 1)))
      fixture.primaryTerm.set(2)
      manager.trimOperationsFromTranslog(2, 2)
      (3 to 8).foreach(i => manager.add(op(s"doc-$i-2", i, 2)))
      manager.syncTranslog()
      // These ops bypass the engine, so no commit covers them: the safe commit is moved by hand, and the minimum
      // sequence number to keep is what holds the log back
      manager.getDeletionPolicy.setLocalCheckpointOfSafeCommit(8)
      manager.setMinSeqNoToKeep(1)
      manager.trimUnreferencedTranslogFiles()
      opSeqNos(dir).head shouldBe 1
      assert(records(dir).exists(_.isInstanceOf[TrimRecord]), "the marker was trimmed")
      val ops = drain(manager.newChangesSnapshot(0, 8, false))
      ops.map(o => (o.seqNo, o.primaryTerm)) shouldBe Vector((1L, 1L), (2L, 1L)) ++ (3L to 8L).map((_, 2L))

  atest("a trim with nothing new to free writes nothing"):
    onEngine: (dir, fixture, engine) =>
      indexAndFlush(fixture, engine)
      val before = records(dir)
      engine.translogManager().trimUnreferencedTranslogFiles()
      engine.translogManager().trimUnreferencedTranslogFiles()
      records(dir) shouldBe before

  atest("a trim past the last durable global checkpoint waits for the sync in flight"):
    // A batch lingers a second before it commits, so a sync started just before the trim is still in flight
    onEngineWith(AspenTranslogProvider(LogOptions(linger = 1.second))): (dir, fixture, engine) =>
      val manager = engine.translogManager()
      (0 to 4).foreach(i => manager.add(op(s"doc-$i", i, 1)))
      manager.syncTranslog()
      manager.getDeletionPolicy.setLocalCheckpointOfSafeCommit(4)
      fixture.globalCheckpoint.set(4)
      val syncer = new Thread(() => manager.syncTranslog())
      syncer.start()
      Thread.sleep(300)
      manager.trimUnreferencedReaders()
      // Once the trim returns, the log must still hold a durable global-checkpoint record
      fixture.provider.readLastSyncedGlobalCheckpoint(fixture.shard.context, manager.getTranslogUUID) shouldBe 4
      syncer.join(30000)
      opSeqNos(dir) shouldBe empty

  atest("a closed shard's NoOpEngine reads the stats and trims through the provider"):
    onEngine: (dir, fixture, engine) =>
      // Held back, so the closed shard has operations to trim
      engine.translogManager().setMinSeqNoToKeep(0)
      indexAndFlush(fixture, engine)
      val uuid = engine.translogManager().getTranslogUUID
      engine.close()
      opSeqNos(dir) shouldBe (0L to 9L)
      val noOp = new NoOpEngine(fixture.config)
      try
        val before = noOp.translogManager().getTranslogStats
        before.estimatedNumberOfOperations shouldBe 10
        before.getUncommittedOperations shouldBe 0
        noOp.translogManager().trimUnreferencedTranslogFiles()
        opSeqNos(dir) shouldBe empty
        val after = noOp.translogManager().getTranslogStats
        after.estimatedNumberOfOperations shouldBe 0
        after.getTranslogSizeInBytes shouldBe 0
        fixture.provider.readLastSyncedGlobalCheckpoint(fixture.shard.context, uuid) shouldBe 9
        fixture.shard.translogFiles shouldBe empty
      finally noOp.close()
      // The shard opens again on the trimmed log
      val reopened = fixture.openEngine()
      try
        reopened.getPersistedLocalCheckpoint shouldBe 9
        reopened.translogManager().getLastSyncedGlobalCheckpoint shouldBe 9
      finally reopened.close()

  atest("readOperation of a trimmed location is null, for a realtime get to fall back to Lucene"):
    onEngineWith(AspenTranslogProvider(readWindowBytes = 0)): (dir, fixture, engine) =>
      val location = fixture.index(engine, "doc-0").getTranslogLocation
      engine.translogManager().readOperation(location).seqNo shouldBe 0
      (1 until 10).foreach(i => fixture.index(engine, s"doc-$i"))
      fixture.globalCheckpoint.set(9)
      engine.flush(true, true)
      opSeqNos(dir) shouldBe empty
      engine.translogManager().readOperation(location) shouldBe null
