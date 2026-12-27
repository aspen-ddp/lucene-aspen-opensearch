package io.github.aspen_ddp.lucene.opensearch

import io.github.aspen_ddp.lucene.{AspenDirectory, AspenIndex, AspenLogReader, DirectoryOptions, LogOptions}
import org.opensearch.index.engine.InternalEngine
import org.opensearch.index.translog.{Translog, TranslogException}
import org.opensearch.index.translog.listener.TranslogEventListener
import org.opensearch.threadpool.{TestThreadPool, ThreadPool}

import java.util.concurrent.{CopyOnWriteArrayList, TimeUnit}
import java.util.concurrent.atomic.AtomicBoolean
import java.util.stream.Stream
import scala.concurrent.{Future, blocking}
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
                            provider: AspenTranslogProvider = AspenTranslogProvider(),
                            listener: TranslogEventListener = TranslogEventListener.NOOP_TRANSLOG_EVENT_LISTENER)
                           (body: (EngineFixture, InternalEngine) => T): T =
    val pool = new TestThreadPool("aspen-translog-manager")
    val fixture = EngineFixture(dir, pool, durability, provider)
    try
      fixture.bootstrap()
      val engine = fixture.openEngine(listener)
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
                          provider: AspenTranslogProvider = AspenTranslogProvider(), indexName: String = testName,
                          listener: TranslogEventListener = TranslogEventListener.NOOP_TRANSLOG_EVENT_LISTENER)
                         (body: (EngineFixture, InternalEngine) => T): Future[T] =
    for
      index <- newIndex(indexName)
      res <- blockingly(withEngine(open(index), durability, provider, listener)(body))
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

  atest("stats count total and uncommitted ops"):
    onEngine(): (fixture, engine) =>
      (0 until 5).foreach(i => fixture.index(engine, s"doc-$i"))
      fixture.globalCheckpoint.set(4)
      engine.translogManager().syncTranslog()
      engine.flush(true, true)
      (5 until 8).foreach(i => fixture.index(engine, s"doc-$i"))
      val stats = engine.translogManager().getTranslogStats
      stats.estimatedNumberOfOperations shouldBe 3
      stats.getUncommittedOperations shouldBe 3
      stats.getUncommittedSizeInBytes shouldBe stats.getTranslogSizeInBytes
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

  atest("syncs and a flush go on while syncs are drained, as a relocation hand-off flushes after draining"):
    onEngine(): (fixture, engine) =>
      (0 until 5).foreach(i => fixture.index(engine, s"doc-$i"))
      fixture.globalCheckpoint.set(4)
      // IndexShard.relocated drains syncs, then a shared-store primary flushes (which rolls the translog, syncing)
      // before it hands off; the drain is released only if the hand-off fails
      val drained = engine.translogManager().drainSync()
      try
        val flushed = Future(blocking:
          engine.flush(true, true)
          engine.translogManager().syncTranslog())(using scala.concurrent.ExecutionContext.global)
        scala.concurrent.Await.result(flushed, 20.seconds)
      finally drained.close()
      engine.translogManager().getLastSyncedGlobalCheckpoint shouldBe 4
      engine.translogManager().getTranslogStats.getUncommittedOperations shouldBe 0

  atest("no local translog files are written"):
    onEngine(): (fixture, engine) =>
      (0 until 3).foreach(i => fixture.index(engine, s"doc-$i"))
      fixture.globalCheckpoint.set(2)
      engine.translogManager().syncTranslog()
      engine.flush(true, true)
      fixture.index(engine, "doc-3")
      fixture.shard.translogFiles shouldBe empty

  atest("a failing after-sync listener reaches ensureTranslogSynced's caller without failing the engine"):
    // The engine's own after-sync listener trims the translog; a failing trim is injected as a failing listener
    // after it
    val failing = AtomicBoolean(false)
    val failures = new CopyOnWriteArrayList[String]()
    val listener = new TranslogEventListener:
      override def onAfterTranslogSync(): Unit =
        if failing.get then throw new java.io.IOException("injected trim failure")
      override def onFailure(reason: String, e: Exception): Unit = failures.add(reason)
    onEngine(durability = Translog.Durability.ASYNC, listener = listener): (fixture, engine) =>
      val first = fixture.index(engine, "doc-0")
      engine.translogManager().ensureTranslogSynced(Stream.of(first.getTranslogLocation)) shouldBe true
      failing.set(true)
      val second = fixture.index(engine, "doc-1")
      val e = intercept[TranslogException](
        engine.translogManager().ensureTranslogSynced(Stream.of(second.getTranslogLocation)))
      assert(e.getCause.getMessage.contains("injected trim failure"), e)
      // The sync itself succeeded: the op is durable, nothing reported a failure, and the engine is open
      engine.getPersistedLocalCheckpoint shouldBe 1
      failures shouldBe empty
      failing.set(false)
      val third = fixture.index(engine, "doc-2")
      engine.translogManager().ensureTranslogSynced(Stream.of(third.getTranslogLocation)) shouldBe true
      engine.getPersistedLocalCheckpoint shouldBe 2
      failures shouldBe empty

  atest("a write that asks for its sync once the translog is closed is acknowledged only when it is durable"):
    for
      index <- newIndex()
      res <- blockingly:
        val dir = open(index)
        // The write's batch is still open when the translog is closed
        val provider = AspenTranslogProvider(LogOptions(linger = 2.seconds))
        withEngine(dir, Translog.Durability.ASYNC, provider): (fixture, engine) =>
          val manager = engine.translogManager()
          val location = fixture.index(engine, "doc-0").getTranslogLocation
          manager.close()
          def stored = records(dir).collect { case OpRecord(op) => op.seqNo }
          stored shouldBe empty
          // Not AlreadyClosedException, on which IndexShard acknowledges the write at once
          manager.ensureTranslogSynced(Stream.of(location)) shouldBe false
          stored shouldBe Seq(0L)
          manager.ensureTranslogSynced(Stream.of(location)) shouldBe false
    yield res

  atest("a batch is added contiguously, each op at its own location, and syncs and persists as single adds do"):
    onEngine(provider = AspenTranslogProvider(LogOptions(maxRecordBytes = 4096))): (fixture, engine) =>
      val manager = engine.translogManager()
      def noOp(seqNo: Long, reason: String = "batch") = new Translog.NoOp(seqNo, 1, reason)
      manager.add(java.util.List.of[Translog.Operation]()) shouldBe empty
      // The middle op is oversized: its chunks stay between its neighbours
      val ops = java.util.List.of[Translog.Operation](noOp(0), noOp(1, "x" * 10000), noOp(2))
      val locations = manager.add(ops)
      locations.length shouldBe 3
      locations.toSeq shouldBe locations.toSeq.sorted
      locations.indices.foreach(i => manager.readOperation(locations(i)) shouldBe ops.get(i))
      manager.ensureTranslogSynced(Stream.of(locations(2))) shouldBe true
      engine.getPersistedLocalCheckpoint shouldBe 2
      manager.getTranslogStats.estimatedNumberOfOperations shouldBe 3
      val snapshot = manager.newChangesSnapshot(0, 2, true)
      try Iterator.continually(snapshot.next()).takeWhile(_ != null).map(_.seqNo).toSeq shouldBe Seq(0L, 1L, 2L)
      finally snapshot.close()
      // A term newer than the current one refuses the whole batch before adding any of it
      val before = manager.getTranslogLastWriteLocation
      intercept[IllegalArgumentException](manager.add(java.util.List.of[Translog.Operation](noOp(3),
        new Translog.NoOp(4, 9, "future term"))))
      manager.getTranslogLastWriteLocation shouldBe before
      manager.getTranslogStats.estimatedNumberOfOperations shouldBe 3

  atest("a batch stays contiguous in the log while other threads add single ops"):
    for
      index <- newIndex()
      res <- blockingly:
        val dir = open(index)
        withEngine(dir): (fixture, engine) =>
          val manager = engine.translogManager()
          val stop = new AtomicBoolean(false)
          val singles = (0 until 4).map: t =>
            new Thread(() =>
              var seqNo = 100000L * (t + 1)
              while !stop.get() do
                manager.add(new Translog.NoOp(seqNo, 1, "single"))
                seqNo += 1
            )
          singles.foreach(_.start())
          val batches =
            try
              (0 until 10).map: b =>
                val ops = (0 until 100).map(i => new Translog.NoOp(b * 100L + i, 1, "batch"): Translog.Operation)
                val locations = manager.add(java.util.List.of(ops*))
                Thread.`yield`()
                (ops.map(_.seqNo), locations.toSeq.map(TranslogRecords.position))
            finally
              stop.set(true)
              singles.foreach(_.join(10000))
          manager.syncTranslog()
          // The log's records in order, with their positions
          val reader = AspenLogReader.open(dir, AspenTranslogProvider.LogName).get
          val cursor = reader.read(reader.start)
          val logged =
            try cursor.map((p, bytes) => (p, TranslogRecords.decode(bytes))).toVector
            finally cursor.close()
          assert(logged.exists { case (_, OpRecord(op)) => op.seqNo >= 100000; case _ => false },
            "the other threads added nothing")
          batches.foreach: (seqNos, positions) =>
            val first = logged.indexWhere(_._1 == positions.head)
            // Each op of the batch at its location, one after another: no record of anyone else between them
            logged.slice(first, first + seqNos.size).map {
              case (p, OpRecord(op)) => (p, op.seqNo)
              case (p, other) => (p, -1L)
            } shouldBe positions.zip(seqNos)
          succeed
    yield res
