package io.github.aspen_ddp.lucene.opensearch

import io.github.aspen_ddp.lucene.{AspenDirectory, AspenIndex, AspenNrtReaderManager, BlockCache, DirectoryOptions,
  Prewarm, PrewarmOptions, WriterFenced}
import org.apache.lucene.index.{DirectoryReader, SegmentReader, SoftDeletesDirectoryReaderWrapper, Term}
import org.apache.lucene.search.{IndexSearcher, TermQuery}
import org.apache.lucene.store.{AlreadyClosedException, FilterDirectory}
import org.opensearch.common.lucene.Lucene
import org.opensearch.index.engine.{Engine, InternalEngine}
import org.opensearch.index.mapper.{IdFieldMapper, SourceFieldMapper, Uid}
import org.opensearch.index.seqno.SequenceNumbers
import org.opensearch.index.translog.Translog
import org.opensearch.threadpool.{TestThreadPool, ThreadPool}
import org.scalatest.Assertion

import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.{Future, blocking}
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*
import scala.util.Try

/** `AspenPrimaryEngine` publishes each refresh as the index's NRT checkpoint, read here through an
  * `AspenNrtReaderManager` on a second directory over the same index, as a replica on another node reads it
  */
class AspenPrimaryEngineSuite extends AspenOpenSearchSuite:
  /** Leases of 10 s: renewals run on the suite's serial execution context, with the in-memory Aspen system, and with
    * every suite running at once they have stalled for over 3 s; a directory whose lease lapses fences its own writer
    * (see "Test timing under load" in docs/Design.md)
    */
  private val fast = DirectoryOptions(leaseRenewInterval = 100.millis, leaseExpiry = 10.seconds,
    reclaimInterval = 1.hour, reclaimGrace = Duration.Zero, ioTimeout = 20.seconds, holder = "primary-engine")

  private def open(index: AspenIndex): AspenDirectory = AspenDirectory.open(index, fast)(using executionContext)

  /** Opens a bootstrapped shard's primary engine on directory `a` and runs `body` with it and directory `b`, over the
    * same index
    */
  private def withPrimary(body: (EngineFixture, AspenPrimaryEngine, AspenDirectory) => Unit): Future[Assertion] =
    withPrimaryWarming(fast, Prewarm.warm)(body)

  /** `withPrimary`, with directory `a` opened with `options` and the engine warming through `warm` */
  private def withPrimaryWarming(options: DirectoryOptions, warm: AspenPrimaryEngine.Warm, indexName: String = testName)
                                (body: (EngineFixture, AspenPrimaryEngine, AspenDirectory) => Unit)
      : Future[Assertion] =
    for
      index <- newIndex(indexName)
      _ <- blockingly:
        val pool = new TestThreadPool("aspen-primary-engine")
        val a = AspenDirectory.open(index, options)(using executionContext)
        val b = open(index)
        val fixture = EngineFixture(a, pool, Translog.Durability.REQUEST)
        try
          fixture.bootstrap()
          val engine = fixture.openEngine(warm = warm).asInstanceOf[AspenPrimaryEngine]
          try body(fixture, engine, b)
          finally Try(engine.close())
        finally
          fixture.close()
          ThreadPool.terminate(pool, 10, TimeUnit.SECONDS)
          Try(a.close())
          Try(b.close())
    yield succeed

  /** Runs `body` on the newest point `dir` shows: its live documents (soft deletes applied) */
  private def published[T](dir: AspenDirectory)(body: DirectoryReader => T): T =
    val manager = new AspenNrtReaderManager(dir)
    try
      manager.maybeRefreshBlocking()
      val reader = manager.acquire()
      try body(new SoftDeletesDirectoryReaderWrapper(reader, Lucene.SOFT_DELETES_FIELD))
      finally manager.release(reader)
    finally manager.close()

  private def userData(reader: DirectoryReader): java.util.Map[String, String] =
    AspenNrtReaderManager.segmentInfos(reader).getUserData

  /** The `_source` of each live document with id `id` */
  private def sources(reader: DirectoryReader, id: String): Seq[String] =
    val searcher = new IndexSearcher(reader)
    val hits = searcher.search(new TermQuery(new Term(IdFieldMapper.NAME, Uid.encodeId(id))), 10)
    hits.scoreDocs.toSeq.map: hit =>
      searcher.storedFields().document(hit.doc).getBinaryValue(SourceFieldMapper.NAME).utf8ToString

  private def causes(e: Throwable): Seq[Throwable] =
    if e == null then Seq.empty
    else e +: (causes(e.getCause) ++ e.getSuppressed.toSeq.flatMap(causes))

  atest("each refresh publishes a checkpoint carrying the refreshed local checkpoint and term"):
    withPrimary { (fixture, engine, b) =>
      fixture.primaryTerm.set(3L)
      (0 until 3).foreach(i => fixture.index(engine, s"doc-$i"))
      engine.refresh("test")
      val historyUUID = engine.getHistoryUUID
      published(b) { reader =>
        assert(reader.numDocs == 3)
        val decoded = CheckpointUserData.decode(userData(reader))
        assert(decoded.localCheckpoint == 2L)
        assert(decoded.maxSeqNo == 2L)
        assert(decoded.primaryTerm == Some(3L))
        assert(userData(reader).get(Engine.HISTORY_UUID_KEY) == historyUUID)
      }
    }

  atest("deletes and updates reach the published point"):
    withPrimary { (fixture, engine, b) =>
      (1 to 3).foreach(i => fixture.index(engine, s"doc-$i", s"""{"v":1}"""))
      engine.refresh("test")
      fixture.index(engine, "doc-1", """{"v":2}""")
      val delete = engine.delete(new Engine.Delete("doc-2", new Term(IdFieldMapper.NAME, Uid.encodeId("doc-2")),
        fixture.primaryTerm.get))
      Option(delete.getFailure).foreach(e => throw e)
      engine.refresh("test")
      published(b) { reader =>
        assert(sources(reader, "doc-1") == Seq("""{"v":2}"""))
        assert(sources(reader, "doc-2").isEmpty)
        assert(sources(reader, "doc-3") == Seq("""{"v":1}"""))
        assert(CheckpointUserData.decode(userData(reader)).localCheckpoint == 4L)
      }
    }

  atest("a new primary publishes nothing until its translog replay is done"):
    for
      index <- newIndex()
      _ <- blockingly:
        val pool = new TestThreadPool("aspen-primary-engine")
        val a = open(index)
        // The new engine deletes the files of the old primary's point as it opens. Only the grace keeps them for readers
        // that open the point after that, and `fast` has none
        val b = AspenDirectory.open(index, fast.copy(reclaimGrace = 60.seconds))(using executionContext)
        val c = open(index)
        val oldFixture = EngineFixture(a, pool, Translog.Durability.REQUEST)
        val newFixture = EngineFixture(b, pool, Translog.Durability.REQUEST)
        try
          oldFixture.bootstrap()
          val oldEngine = oldFixture.openEngine().asInstanceOf[AspenPrimaryEngine]
          val docs = 50
          try
            // New documents, then updates of some: the replay looks versions up, which refreshes the new engine's
            // internal reader part way
            (0 until docs).foreach(i => oldFixture.index(oldEngine, s"doc-$i", s"""{"v":1}"""))
            oldEngine.refresh("test")
            (0 until docs by 5).foreach(i => oldFixture.index(oldEngine, s"doc-$i", s"""{"v":2}"""))
            oldEngine.refresh("test")
            published(c)(reader => assert(reader.numDocs == docs))
          finally oldEngine.close()
          // The old primary stopped, committing nothing: its operations are in its published point and its translog
          val newEngine = new AspenPrimaryEngine(newFixture.config)
          try
            // Opened, holding write.lock, not yet replayed: replicas still see the old primary's point
            published(c)(reader => assert(reader.numDocs == docs))
            // The processed checkpoint at each publish: a point published part way through the replay is behind the
            // one the old primary published, and replicas would show it in its place
            val atPublish = new java.util.concurrent.ConcurrentLinkedQueue[Long]()
            newEngine.beforePublish = () => atPublish.add(newEngine.getProcessedLocalCheckpoint)
            val handler = new org.opensearch.index.engine.TranslogHandler(EngineFixture.XContentRegistry,
              newFixture.shard.indexSettings, newEngine)
            newEngine.translogManager().recoverFromTranslog(handler, newEngine.getProcessedLocalCheckpoint,
              Long.MaxValue)
            val last = (docs + docs / 5 - 1).toLong
            newEngine.getProcessedLocalCheckpoint shouldBe last
            withClue("the processed checkpoint at each point published: "):
              atPublish.asScala.toSeq.filter(_ < last) shouldBe empty
            newEngine.refresh("test")
            published(c): reader =>
              assert(reader.numDocs == docs)
              assert(sources(reader, "doc-5") == Seq("""{"v":2}"""))
          finally newEngine.close()
        finally
          oldFixture.close()
          newFixture.close()
          ThreadPool.terminate(pool, 10, TimeUnit.SECONDS)
          Try(a.close())
          Try(b.close())
          Try(c.close())
    yield succeed

  atest("a publish failure other than WriterFenced leaves the refresh successful"):
    withPrimary { (fixture, engine, b) =>
      val failures = AtomicInteger(1)
      engine.beforePublish = () =>
        if failures.getAndDecrement() > 0 then throw new IllegalStateException("injected publish failure")
      fixture.index(engine, "doc-0")
      engine.refresh("test")
      engine.ensureOpen()
      published(b)(reader => assert(reader.numDocs == 0))
      fixture.index(engine, "doc-1")
      engine.refresh("test")
      published(b) { reader =>
        assert(reader.numDocs == 2)
        assert(CheckpointUserData.decode(userData(reader)).localCheckpoint == 1L)
      }
    }

  atest("WriterFenced on publish fails the engine"):
    withPrimary { (fixture, engine, b) =>
      val dirA = AspenTranslogProvider.aspenDirectoryOf(fixture.shard.store)
      // Once the refresh has written its segment, the writer's lease lapses and `b` takes write.lock: the publish that
      // follows is fenced
      engine.beforePublish = () =>
        engine.beforePublish = () => ()
        dirA.stopLeaseRenewal()
        b.setLockToken(fixture.primaryTerm.get) // an equal term: `b` takes the lock once the lease lapses
        val deadline = System.nanoTime() + 30.seconds.toNanos
        def take(): Unit =
          try b.obtainLock(AspenDirectory.WriteLock): Unit
          catch
            case e: Exception if System.nanoTime() < deadline =>
              Thread.sleep(50)
              take()
        take()
      fixture.index(engine, "doc-0")
      Try(engine.refresh("test"))
      val closed = intercept[AlreadyClosedException](engine.ensureOpen())
      assert(causes(closed).exists(_.isInstanceOf[WriterFenced]), s"the engine failed with $closed, not WriterFenced")
    }

  test("CheckpointUserData round trips, and decodes a commit's user data"):
    val encoded = CheckpointUserData.encode(41L, 7L)
    assert(encoded.get(SequenceNumbers.LOCAL_CHECKPOINT_KEY) == "41")
    assert(encoded.get(SequenceNumbers.MAX_SEQ_NO) == "41")
    assert(CheckpointUserData.decode(encoded) == CheckpointUserData.Decoded(41L, 41L, Some(7L)))
    val commit = Map(SequenceNumbers.LOCAL_CHECKPOINT_KEY -> "5", SequenceNumbers.MAX_SEQ_NO -> "9",
      Engine.HISTORY_UUID_KEY -> "h").asJava
    assert(CheckpointUserData.decode(commit) == CheckpointUserData.Decoded(5L, 9L, None))
    assert(CheckpointUserData.decode(java.util.Map.of()) ==
      CheckpointUserData.Decoded(SequenceNumbers.NO_OPS_PERFORMED, SequenceNumbers.NO_OPS_PERFORMED, None))

  /** One call of the engine's warm, summarised while its readers are open */
  private final case class WarmCall(leavesAreSegmentReaders: Boolean, leavesInAspen: Boolean, segments: Set[String],
                                    previous: Option[Set[String]], options: PrewarmOptions, duringRecovery: Boolean)

  private def segmentNames(reader: DirectoryReader): Set[String] =
    reader.leaves.asScala.map(_.reader).collect { case s: SegmentReader => s.getSegmentName }.toSet

  /** A warm that records each call, and the readers it was given */
  private final class RecordingWarm extends AspenPrimaryEngine.Warm:
    val calls = new java.util.concurrent.ConcurrentLinkedQueue[WarmCall]()
    val readers = new java.util.concurrent.ConcurrentLinkedQueue[DirectoryReader]()
    @volatile var failWith: Option[Throwable] = None
    /** Each call's previous reader's reference count, read once the call's hold is opened */
    val previousRefCounts = new java.util.concurrent.ConcurrentLinkedQueue[Int]()
    /** Whether the engine's translog recovery is pending at a call; set by a test that checks it */
    @volatile var recoveryPending: () => Boolean = () => false
    /** Holds each call, once it is recorded, until it is opened; `entered` counts the calls held */
    @volatile var hold: Option[java.util.concurrent.CountDownLatch] = None
    val entered = new java.util.concurrent.Semaphore(0)

    override def apply(reader: DirectoryReader, previous: Option[DirectoryReader], options: PrewarmOptions): Unit =
      readers.add(reader)
      previous.foreach(readers.add)
      val leaves = reader.leaves.asScala.map(_.reader).toSeq
      calls.add(WarmCall(leaves.forall(_.isInstanceOf[SegmentReader]),
        leaves.collect { case s: SegmentReader => s }
          .forall(s => FilterDirectory.unwrap(s.directory()).isInstanceOf[AspenDirectory]),
        segmentNames(reader), previous.map(segmentNames), options, recoveryPending()))
      entered.release()
      hold.foreach(_.await(30, TimeUnit.SECONDS))
      previous.foreach(p => previousRefCounts.add(p.getRefCount))
      failWith.foreach(e => throw e)

    def all: Seq[WarmCall] = calls.asScala.toSeq

    /** Waits until `n` calls have been recorded (the first warm runs in the background), failing after 10 s */
    def awaitCalls(n: Int): Seq[WarmCall] =
      val deadline = System.nanoTime() + 10.seconds.toNanos
      while calls.size < n && System.nanoTime() < deadline do Thread.sleep(10)
      withClue(s"warm calls recorded: ")(calls.size shouldBe n)
      all

  atest("the first refresh after recovery warms the whole index, unwrapped to segment readers"):
    val warm = RecordingWarm()
    withPrimaryWarming(fast, warm) { (fixture, engine, _) =>
      fixture.index(engine, "doc-0")
      fixture.index(engine, "doc-1")
      engine.refresh("test")
      val calls = warm.awaitCalls(1)
      val call = calls.head
      call.previous shouldBe None
      call.segments should not be empty
      call.leavesAreSegmentReaders shouldBe true
      call.leavesInAspen shouldBe true
      call.options shouldBe fast.prewarm
    }

  atest("later refreshes warm against the previous reader"):
    val warm = RecordingWarm()
    withPrimaryWarming(fast, warm) { (fixture, engine, _) =>
      fixture.index(engine, "doc-0")
      engine.refresh("test")
      warm.awaitCalls(1)
      fixture.index(engine, "doc-1")
      engine.refresh("test")
      val calls = warm.awaitCalls(2)
      calls(1).previous shouldBe Some(calls(0).segments)
      calls(1).segments should not equal calls(0).segments
    }

  atest("a refresh that finds nothing new does not warm"):
    val warm = RecordingWarm()
    withPrimaryWarming(fast, warm) { (fixture, engine, _) =>
      fixture.index(engine, "doc-0")
      engine.refresh("test")
      warm.awaitCalls(1)
      engine.refresh("test")
      engine.refresh("test")
      warm.all should have size 1
    }

  atest("refreshes during translog recovery do not warm"):
    for
      index <- newIndex()
      _ <- blockingly:
        val pool = new TestThreadPool("aspen-primary-engine")
        val a = open(index)
        val b = open(index)
        val oldFixture = EngineFixture(a, pool, Translog.Durability.REQUEST)
        val newFixture = EngineFixture(b, pool, Translog.Durability.REQUEST)
        try
          oldFixture.bootstrap()
          val oldEngine = oldFixture.openEngine().asInstanceOf[AspenPrimaryEngine]
          try
            // Updates make the replay look versions up, which refreshes the internal reader part way
            (0 until 20).foreach(i => oldFixture.index(oldEngine, s"doc-$i", s"""{"v":1}"""))
            oldEngine.refresh("test")
            (0 until 20 by 2).foreach(i => oldFixture.index(oldEngine, s"doc-$i", s"""{"v":2}"""))
          finally oldEngine.close()
          val warm = RecordingWarm()
          val newEngine = new AspenPrimaryEngine(newFixture.config, warm = warm)
          warm.recoveryPending = () => Try(newEngine.translogManager().ensureCanFlush()).isFailure
          try
            val handler = new org.opensearch.index.engine.TranslogHandler(EngineFixture.XContentRegistry,
              newFixture.shard.indexSettings, newEngine)
            newEngine.translogManager().recoverFromTranslog(handler, newEngine.getProcessedLocalCheckpoint,
              Long.MaxValue)
            // The replay refreshes the internal reader part way, and the recovery ends with a flush: none of those
            // warms. The first search refresh afterwards warms the whole index
            warm.all shouldBe empty
            newFixture.index(newEngine, "doc-new")
            newEngine.refresh("test")
            val calls = warm.awaitCalls(1)
            calls.head.duringRecovery shouldBe false
            calls.head.previous shouldBe None
          finally newEngine.close()
        finally
          oldFixture.close()
          newFixture.close()
          ThreadPool.terminate(pool, 10, TimeUnit.SECONDS)
          Try(a.close())
          Try(b.close())
    yield succeed

  atest("warming disabled warms nothing"):
    val warm = RecordingWarm()
    withPrimaryWarming(fast.copy(prewarm = PrewarmOptions(maxBytes = 0)), warm) { (fixture, engine, _) =>
      fixture.index(engine, "doc-0")
      engine.refresh("test")
      fixture.index(engine, "doc-1")
      engine.refresh("test")
      warm.all shouldBe empty
    }

  atest("a failing warm fails the refresh and releases its readers"):
    val warm = RecordingWarm()
    withPrimaryWarming(fast, warm) { (fixture, engine, _) =>
      fixture.index(engine, "doc-0")
      engine.refresh("test")
      warm.awaitCalls(1)
      // Prewarm logs its own failures; what reaches the engine is AlreadyClosedException from a closing directory,
      // which InternalEngine treats as an assertion on an open engine, so another failure stands in for it here
      warm.failWith = Some(new IllegalStateException("injected warm failure"))
      fixture.index(engine, "doc-1")
      intercept[Exception](engine.refresh("test"))
      warm.failWith = None
      engine.close()
      all(warm.readers.asScala.map(_.getRefCount)) shouldBe 0
    }

  /** The off-heap bytes a primary's refresh adds to the block cache, after indexing `docs` documents */
  private def cachedAfterRefresh(prewarm: PrewarmOptions, docs: Int): Future[Long] =
    val cache = new BlockCache(64L * 1024 * 1024, None, 1024)
    val options = fast.copy(blockCache = cache, blockSize = 1024, readAheadBlocks = 0, prewarm = prewarm)
    @volatile var used = 0L
    withPrimaryWarming(options, Prewarm.warm, s"$testName-${prewarm.maxBytes}") { (fixture, engine, _) =>
      // The first warm (of the whole index) runs in the background; the second, of the new segment, before the
      // refresh returns
      fixture.index(engine, "warm-doc-first")
      engine.refresh("test")
      Thread.sleep(500)
      val before = cache.memoryStats.used
      (0 until docs).foreach(i => fixture.index(engine, f"warm-doc-$i%010d"))
      engine.refresh("test")
      used = cache.memoryStats.used - before
    }.map(_ => used)

  atest("a refresh fills the block cache with the new segment's warmed files"):
    for
      warmed <- cachedAfterRefresh(PrewarmOptions(), 500)
      cold <- cachedAfterRefresh(PrewarmOptions(maxBytes = 0), 500)
    yield
      withClue(s"cached bytes warmed $warmed, cold $cold: "):
        warmed should be > cold

  atest("an internal refresh (a flush) does not warm; the next search refresh does"):
    val warm = RecordingWarm()
    withPrimaryWarming(fast, warm) { (fixture, engine, _) =>
      fixture.index(engine, "doc-0")
      engine.flush(false, true)
      Thread.sleep(200)
      warm.all shouldBe empty
      engine.refresh("test")
      warm.awaitCalls(1).head.previous shouldBe None
    }

  atest("the first warm runs in the background, not holding up the refresh"):
    val warm = RecordingWarm()
    val gate = new java.util.concurrent.CountDownLatch(1)
    warm.hold = Some(gate)
    withPrimaryWarming(fast, warm) { (fixture, engine, _) =>
      try
        fixture.index(engine, "doc-0")
        val start = System.nanoTime()
        engine.refresh("test")
        (System.nanoTime() - start).nanos should be < 5.seconds
        withClue("the first warm started: ")(warm.entered.tryAcquire(10, TimeUnit.SECONDS) shouldBe true)
        gate.getCount shouldBe 1
      finally gate.countDown()
    }

  atest("closing the engine during a warm releases every reader"):
    val warm = RecordingWarm()
    withPrimaryWarming(fast, warm) { (fixture, engine, _) =>
      fixture.index(engine, "doc-0")
      engine.refresh("test")
      warm.awaitCalls(1)
      warm.entered.drainPermits()
      val gate = new java.util.concurrent.CountDownLatch(1)
      warm.hold = Some(gate)
      fixture.index(engine, "doc-1")
      val refreshing = Future(blocking(Try(engine.refresh("test"))))(using scala.concurrent.ExecutionContext.global)
      withClue("the warm started: ")(warm.entered.tryAcquire(10, TimeUnit.SECONDS) shouldBe true)
      engine.close()
      gate.countDown()
      scala.concurrent.Await.ready(refreshing, 30.seconds)
      all(warm.readers.asScala.map(_.getRefCount)) shouldBe 0
    }

  atest("the previous reader stays referenced through a warm, even as the engine fails"):
    val warm = RecordingWarm()
    withPrimaryWarming(fast, warm) { (fixture, engine, _) =>
      fixture.index(engine, "doc-0")
      engine.refresh("test")
      warm.awaitCalls(1)
      warm.entered.drainPermits()
      val gate = new java.util.concurrent.CountDownLatch(1)
      warm.hold = Some(gate)
      fixture.index(engine, "doc-1")
      given scala.concurrent.ExecutionContext = scala.concurrent.ExecutionContext.global
      val refreshing = Future(blocking(Try(engine.refresh("test"))))
      withClue("the warm started: ")(warm.entered.tryAcquire(10, TimeUnit.SECONDS) shouldBe true)
      // Failing the engine closes its reader managers without waiting for the refresh, unlike close
      engine.failEngine("injected failure during a warm", new Exception("injected"))
      gate.countDown()
      scala.concurrent.Await.ready(refreshing, 30.seconds)
      warm.previousRefCounts.asScala.toSeq.map(_ > 0) shouldBe Seq(true)
      all(warm.readers.asScala.map(_.getRefCount)) shouldBe 0
    }

  atest("an interrupted warm leaves the engine open and the thread interrupted"):
    val warm = RecordingWarm()
    withPrimaryWarming(fast, warm) { (fixture, engine, _) =>
      fixture.index(engine, "doc-0")
      engine.refresh("test")
      warm.awaitCalls(1)
      warm.failWith = Some(new InterruptedException("injected interrupt"))
      fixture.index(engine, "doc-1")
      val interrupted =
        try
          engine.refresh("test")
          Thread.interrupted()
        finally Thread.interrupted(): Unit
      warm.failWith = None
      interrupted shouldBe true
      engine.ensureOpen()
      fixture.index(engine, "doc-2")
      engine.refresh("test")
      warm.awaitCalls(3)
      engine.close()
      all(warm.readers.asScala.map(_.getRefCount)) shouldBe 0
    }
