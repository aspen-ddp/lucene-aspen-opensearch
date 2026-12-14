package io.github.aspen_ddp.lucene.opensearch

import io.github.aspen_ddp.lucene.{AspenDirectory, AspenIndex, AspenNrtReaderManager, DirectoryOptions, WriterFenced}
import org.apache.lucene.index.{DirectoryReader, SoftDeletesDirectoryReaderWrapper, Term}
import org.apache.lucene.search.{IndexSearcher, TermQuery}
import org.apache.lucene.store.AlreadyClosedException
import org.opensearch.common.lucene.Lucene
import org.opensearch.index.engine.{Engine, InternalEngine}
import org.opensearch.index.mapper.{IdFieldMapper, SourceFieldMapper, Uid}
import org.opensearch.index.seqno.SequenceNumbers
import org.opensearch.index.translog.Translog
import org.opensearch.threadpool.{TestThreadPool, ThreadPool}
import org.scalatest.Assertion

import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.Future
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*
import scala.util.Try

/** `AspenPrimaryEngine` publishes each refresh as the index's NRT checkpoint, read here through an
  * `AspenNrtReaderManager` on a second directory over the same index, as a replica on another node reads it
  */
class AspenPrimaryEngineSuite extends AspenOpenSearchSuite:
  private val fast = DirectoryOptions(leaseRenewInterval = 100.millis, leaseExpiry = 1500.millis,
    reclaimInterval = 1.hour, reclaimGrace = Duration.Zero, ioTimeout = 20.seconds, holder = "primary-engine")

  private def open(index: AspenIndex): AspenDirectory = AspenDirectory.open(index, fast)(using executionContext)

  /** Opens a bootstrapped shard's primary engine on directory `a` and runs `body` with it and directory `b`, over the
    * same index
    */
  private def withPrimary(body: (EngineFixture, AspenPrimaryEngine, AspenDirectory) => Unit): Future[Assertion] =
    for
      index <- newIndex()
      _ <- blockingly:
        val pool = new TestThreadPool("aspen-primary-engine")
        val a = open(index)
        val b = open(index)
        val fixture = EngineFixture(a, pool, Translog.Durability.REQUEST)
        try
          fixture.bootstrap()
          val engine = fixture.openEngine().asInstanceOf[AspenPrimaryEngine]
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
        val b = open(index)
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
        val deadline = System.nanoTime() + 10.seconds.toNanos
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
