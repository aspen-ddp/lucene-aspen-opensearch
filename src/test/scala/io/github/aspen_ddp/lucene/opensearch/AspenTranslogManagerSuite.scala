package io.github.aspen_ddp.lucene.opensearch

import io.github.aspen_ddp.lucene.{AspenDirectory, AspenIndex, AspenLogReader, DirectoryOptions, LogOptions}
import org.opensearch.index.engine.InternalEngine
import org.opensearch.index.translog.Translog
import org.opensearch.threadpool.{TestThreadPool, ThreadPool}

import java.util.concurrent.TimeUnit
import scala.concurrent.Future
import scala.concurrent.duration.*
import scala.util.Try

class AspenTranslogManagerSuite extends AspenOpenSearchSuite:
  private val opts = DirectoryOptions(leaseRenewInterval = 200.millis, leaseExpiry = 30.seconds,
    reclaimInterval = 1.hour, reclaimGrace = Duration.Zero, ioTimeout = 20.seconds, holder = "translog-manager")

  private def open(index: AspenIndex): AspenDirectory = AspenDirectory.open(index, opts)(using executionContext)

  /** Runs `body` on a bootstrapped shard's engine, checks that the scratch translog path is still empty, then closes
    * the engine, the fixture and `dir`
    */
  private def withEngine[T](dir: AspenDirectory, durability: Translog.Durability = Translog.Durability.REQUEST,
                            provider: AspenTranslogProvider = AspenTranslogProvider())
                           (body: (EngineFixture, InternalEngine) => T): T =
    val pool = new TestThreadPool("aspen-translog-manager")
    val fixture = EngineFixture(dir, pool, durability, provider)
    try
      fixture.bootstrap()
      val engine = fixture.openEngine()
      try
        val result = body(fixture, engine)
        assert(fixture.shard.translogFiles.isEmpty, "the engine wrote local translog files")
        result
      finally engine.close()
    finally
      fixture.close()
      ThreadPool.terminate(pool, 10, TimeUnit.SECONDS)
      Try(dir.close())

  private def onEngine[T](durability: Translog.Durability = Translog.Durability.REQUEST,
                          provider: AspenTranslogProvider = AspenTranslogProvider(), indexName: String = testName)
                         (body: (EngineFixture, InternalEngine) => T): Future[T] =
    for
      index <- newIndex(indexName)
      res <- blockingly(withEngine(open(index), durability, provider)(body))
    yield res

  /** The records of the translog log, decoded */
  private def records(dir: AspenDirectory): Seq[TranslogRecord] =
    val reader = AspenLogReader.open(dir, AspenTranslogProvider.LogName).get
    val cursor = reader.read(reader.start)
    try cursor.map((_, bytes) => TranslogRecords.decode(bytes)).toVector
    finally cursor.close()

  atest("an acknowledged index is durable in Aspen and marks its seqNo persisted"):
    for
      index <- newIndex()
      res <- blockingly:
        val dir = open(index)
        withEngine(dir): (fixture, engine) =>
          (0 until 10).foreach(i => fixture.index(engine, s"doc-$i"))
          engine.getPersistedLocalCheckpoint shouldBe 9
          val stored = records(dir)
          stored.collect { case OpRecord(op) => op.seqNo }.sorted shouldBe (0L until 10L)
          assert(stored.exists(_.isInstanceOf[GlobalCheckpointRecord]))
    yield res

  atest("readOperation returns the op at its location from the window and from Aspen"):
    def check(provider: AspenTranslogProvider, indexName: String) =
      onEngine(provider = provider, indexName = indexName): (fixture, engine) =>
        val results = (0 until 5).map(i => fixture.index(engine, s"doc-$i", s"""{"n":$i}"""))
        results.zipWithIndex.foreach: (result, i) =>
          engine.translogManager().readOperation(result.getTranslogLocation) match
            case op: Translog.Index =>
              op.id shouldBe s"doc-$i"
              op.seqNo shouldBe i.toLong
              op.source.utf8ToString shouldBe s"""{"n":$i}"""
            case other => fail(s"unexpected $other")
        succeed
    for
      _ <- check(AspenTranslogProvider(), "window")
      res <- check(AspenTranslogProvider(readWindowBytes = 0), "aspen")
    yield res

  atest("an operation over maxRecordBytes fails alone and the log stays usable"):
    onEngine(provider = AspenTranslogProvider(LogOptions(maxRecordBytes = 64 * 1024))): (fixture, engine) =>
      val big = s"""{"f":"${"x" * (100 * 1024)}"}"""
      assertThrows[IllegalArgumentException](fixture.index(engine, "big", big))
      engine.translogManager().getTragicExceptionIfClosed shouldBe null
      val small = fixture.index(engine, "small")
      engine.translogManager().readOperation(small.getTranslogLocation).seqNo shouldBe small.getSeqNo

  atest("stats count total and uncommitted ops"):
    onEngine(): (fixture, engine) =>
      (0 until 5).foreach(i => fixture.index(engine, s"doc-$i"))
      fixture.globalCheckpoint.set(4)
      engine.translogManager().syncTranslog()
      engine.flush(true, true)
      (5 until 8).foreach(i => fixture.index(engine, s"doc-$i"))
      val stats = engine.translogManager().getTranslogStats
      // Trimming after a flush comes with retention: until then the committed ops stay in the log
      stats.estimatedNumberOfOperations shouldBe 8
      stats.getUncommittedOperations shouldBe 3
      assert(stats.getUncommittedSizeInBytes > 0 && stats.getUncommittedSizeInBytes < stats.getTranslogSizeInBytes)
      engine.translogManager().getMaxSeqNo shouldBe 7

  atest("async durability syncs on syncTranslog"):
    onEngine(Translog.Durability.ASYNC): (fixture, engine) =>
      (0 until 5).foreach(i => fixture.index(engine, s"doc-$i"))
      engine.translogManager().isTranslogSyncNeeded shouldBe true
      engine.translogManager().syncTranslog()
      engine.translogManager().isTranslogSyncNeeded shouldBe false
      engine.getPersistedLocalCheckpoint shouldBe 4

  atest("the last synced global checkpoint follows each sync"):
    onEngine(): (fixture, engine) =>
      (0 until 5).foreach(i => fixture.index(engine, s"doc-$i"))
      fixture.globalCheckpoint.set(3)
      engine.translogManager().syncTranslog()
      engine.translogManager().getLastSyncedGlobalCheckpoint shouldBe 3
      val uuid = engine.translogManager().getTranslogUUID
      fixture.provider.readLastSyncedGlobalCheckpoint(fixture.shard.context, uuid) shouldBe 3

  atest("concurrent indexing and syncs persist every seqNo in order"):
    onEngine(): (fixture, engine) =>
      val threads = (0 until 4).map: t =>
        new Thread(() => (0 until 50).foreach(i => fixture.index(engine, s"doc-$t-$i")))
      val syncer = new Thread(() => (0 until 20).foreach(_ => engine.translogManager().syncTranslog()))
      (syncer +: threads).foreach(_.start())
      (syncer +: threads).foreach(_.join(60000))
      engine.getPersistedLocalCheckpoint shouldBe 199
      engine.translogManager().isTranslogSyncNeeded shouldBe false
      engine.translogManager().getTranslogStats.estimatedNumberOfOperations shouldBe 200

  atest("no local translog files are written"):
    onEngine(): (fixture, engine) =>
      (0 until 3).foreach(i => fixture.index(engine, s"doc-$i"))
      fixture.globalCheckpoint.set(2)
      engine.translogManager().syncTranslog()
      engine.flush(true, true)
      fixture.index(engine, "doc-3")
      fixture.shard.translogFiles shouldBe empty
