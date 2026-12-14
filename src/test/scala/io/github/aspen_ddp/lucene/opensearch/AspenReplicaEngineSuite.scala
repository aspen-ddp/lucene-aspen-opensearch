package io.github.aspen_ddp.lucene.opensearch

import io.github.aspen_ddp.lucene.{AspenDirectory, AspenIndex, DirectoryOptions}
import io.github.aspen_ddp.lucene.impl.FileTable
import org.apache.lucene.index.Term
import org.apache.lucene.search.{IndexSearcher, MatchAllDocsQuery, TermQuery}
import org.apache.lucene.store.{FilterDirectory, Lock}
import org.opensearch.cluster.metadata.IndexMetadata
import org.opensearch.common.settings.Settings
import org.opensearch.index.engine.Engine
import org.opensearch.index.mapper.{IdFieldMapper, SourceFieldMapper, Uid}
import org.opensearch.index.seqno.SequenceNumbers
import org.opensearch.index.translog.Translog
import org.opensearch.indices.replication.common.ReplicationType
import org.opensearch.threadpool.{TestThreadPool, ThreadPool}
import org.scalatest.Assertion

import java.util.concurrent.{ConcurrentLinkedQueue, TimeUnit}
import scala.concurrent.duration.*
import scala.concurrent.{Await, Future}
import scala.jdk.CollectionConverters.*
import scala.util.Try

/** `AspenReplicaEngine` on its own directory over the index an `AspenPrimaryEngine` writes through another, as a
  * replica on another node reads its primary's index in place
  */
class AspenReplicaEngineSuite extends AspenOpenSearchSuite:
  private val fast = DirectoryOptions(leaseRenewInterval = 100.millis, leaseExpiry = 1500.millis,
    reclaimInterval = 1.hour, reclaimGrace = Duration.Zero, ioTimeout = 20.seconds, holder = "replica-engine")

  private val shared = Settings.builder()
    .put(IndexMetadata.SETTING_REPLICATION_TYPE, ReplicationType.SHARED_STORE.toString).build()

  private def open(index: AspenIndex): AspenDirectory = AspenDirectory.open(index, fast)(using executionContext)

  /** Records the locks obtained through it */
  private final class RecordingDirectory(dir: AspenDirectory) extends FilterDirectory(dir):
    val locks = new ConcurrentLinkedQueue[String]()

    override def obtainLock(name: String): Lock =
      locks.add(name)
      super.obtainLock(name)

  private final class Shard(val index: AspenIndex, val fixture: EngineFixture, val primary: AspenPrimaryEngine,
                            val a: AspenDirectory, val b: RecordingDirectory, replicaFixture: EngineFixture):
    /** Opens a replica engine on directory `b` */
    def openReplica(): AspenReplicaEngine = new AspenReplicaEngine(replicaFixture.config)

    def index(id: String, source: String = "{}"): Unit = fixture.index(primary, id, source): Unit

    /** The names and file ids of the index's file table */
    def files(): Set[(String, java.util.UUID)] =
      val table = new FileTable(index, fast)(using executionContext)
      Await.result(table.list(), 20.seconds).map((name, entry) => name -> entry.fileId).toSet

  /** Bootstraps a shard, opens its primary engine on directory `a` and runs `body` with directory `b`, over the same
    * index, for the replica
    */
  private def withShard(body: Shard => Unit): Future[Assertion] =
    for
      index <- newIndex()
      _ <- blockingly:
        val pool = new TestThreadPool("aspen-replica-engine")
        val a = open(index)
        val b = new RecordingDirectory(open(index))
        val fixture = EngineFixture(a, pool, Translog.Durability.REQUEST, settings = shared)
        val replicaFixture = EngineFixture(b, pool, Translog.Durability.REQUEST, settings = shared,
          readOnlyReplica = true)
        try
          fixture.bootstrap()
          val engine = fixture.openEngine().asInstanceOf[AspenPrimaryEngine]
          try body(Shard(index, fixture, engine, a, b, replicaFixture))
          finally Try(engine.close())
        finally
          fixture.close()
          replicaFixture.close()
          ThreadPool.terminate(pool, 10, TimeUnit.SECONDS)
          Try(a.close())
          Try(b.close())
    yield succeed

  private def withReplica[T](shard: Shard)(body: AspenReplicaEngine => T): T =
    val replica = shard.openReplica()
    try body(replica)
    finally replica.close()

  private def count(engine: Engine): Int =
    val searcher = engine.acquireSearcher("test")
    try searcher.count(MatchAllDocsQuery.INSTANCE)
    finally searcher.close()

  /** The `_source` of each live document with id `id` the engine shows */
  private def sources(engine: Engine, id: String): Seq[String] =
    val searcher = engine.acquireSearcher("test")
    try
      val hits = searcher.search(new TermQuery(new Term(IdFieldMapper.NAME, Uid.encodeId(id))), 10)
      hits.scoreDocs.toSeq.map: hit =>
        searcher.storedFields().document(hit.doc).getBinaryValue(SourceFieldMapper.NAME).utf8ToString
    finally searcher.close()

  atest("the replica shows each refreshed point of the primary"):
    withShard { shard =>
      withReplica(shard) { replica =>
        assert(replica.isReadOnlyReplica)
        assert(count(replica) == 0)
        assert(replica.getProcessedLocalCheckpoint == SequenceNumbers.NO_OPS_PERFORMED)
        assert(replica.getLastSyncedGlobalCheckpoint == SequenceNumbers.NO_OPS_PERFORMED)
        (1 to 3).foreach { round =>
          (0 until 2).foreach(i => shard.index(s"doc-$round-$i"))
          shard.primary.refresh("test")
          replica.refresh("test")
          assert(count(replica) == 2 * round)
          assert(replica.getProcessedLocalCheckpoint == 2L * round - 1)
          assert(replica.getPersistedLocalCheckpoint == 2L * round - 1)
          assert(replica.getSeqNoStats(-1L).getLocalCheckpoint == 2L * round - 1)
          assert(replica.getLastSyncedGlobalCheckpoint == 2L * round - 3)
          shard.fixture.globalCheckpoint.set(2L * round - 1)
          shard.primary.translogManager().syncTranslog()
        }
      }
    }

  atest("the replica sees updates and deletes"):
    withShard { shard =>
      withReplica(shard) { replica =>
        (1 to 3).foreach(i => shard.index(s"doc-$i", s"""{"v":1}"""))
        shard.primary.refresh("test")
        replica.refresh("test")
        assert(count(replica) == 3)
        shard.index("doc-1", """{"v":2}""")
        val delete = shard.primary.delete(new Engine.Delete("doc-2",
          new Term(IdFieldMapper.NAME, Uid.encodeId("doc-2")), shard.fixture.primaryTerm.get))
        Option(delete.getFailure).foreach(e => throw e)
        shard.primary.refresh("test")
        replica.refresh("test")
        assert(count(replica) == 2)
        assert(sources(replica, "doc-1") == Seq("""{"v":2}"""))
        assert(sources(replica, "doc-2").isEmpty)
        assert(sources(replica, "doc-3") == Seq("""{"v":1}"""))
        assert(replica.getProcessedLocalCheckpoint == 4L)
      }
    }

  atest("the replica sees a primary commit, then a newer checkpoint"):
    withShard { shard =>
      withReplica(shard) { replica =>
        (0 until 2).foreach(i => shard.index(s"doc-$i"))
        shard.primary.flush(true, true)
        replica.refresh("test")
        assert(count(replica) == 2)
        assert(replica.getProcessedLocalCheckpoint == 1L)
        val commit = replica.acquireLastIndexCommit(false)
        try assert(CheckpointUserData.decode(commit.get.getUserData).localCheckpoint == 1L)
        finally commit.close()
        shard.index("doc-2")
        shard.primary.refresh("test")
        replica.refresh("test")
        assert(count(replica) == 3)
        assert(replica.getProcessedLocalCheckpoint == 2L)
      }
    }

  atest("closing the replica leaves the index unchanged"):
    withShard { shard =>
      shard.index("doc-0")
      shard.primary.refresh("test")
      val before = shard.files()
      withReplica(shard) { replica =>
        replica.refresh("test")
        assert(count(replica) == 1)
      }
      assert(shard.files() == before)
      assert(shard.b.locks.isEmpty, s"the replica obtained ${shard.b.locks}")
      // The primary still holds write.lock: its next publish is not fenced
      shard.index("doc-1")
      shard.primary.refresh("test")
      shard.primary.ensureOpen()
    }

  atest("operations on the replica are refused"):
    withShard { shard =>
      withReplica(shard) { replica =>
        val message = "a shared-store replica receives no operations"
        val doc = EngineFixture.parsedDoc("doc-0", "{}")
        val uid = new Term(IdFieldMapper.NAME, Uid.encodeId("doc-0"))
        assert(intercept[UnsupportedOperationException](replica.index(new Engine.Index(uid, 1L, doc))).getMessage ==
          message)
        assert(intercept[UnsupportedOperationException](replica.delete(new Engine.Delete("doc-0", uid, 1L)))
          .getMessage == message)
        assert(intercept[UnsupportedOperationException](replica.noOp(new Engine.NoOp(0L, 1L,
          Engine.Operation.Origin.PRIMARY, System.nanoTime(), "test"))).getMessage == message)
      }
    }

  atest("the replica keeps its reader when the primary stops"):
    withShard { shard =>
      withReplica(shard) { replica =>
        (0 until 2).foreach(i => shard.index(s"doc-$i"))
        shard.primary.refresh("test")
        replica.refresh("test")
        assert(count(replica) == 2)
        shard.a.stopLeaseRenewal()
        Thread.sleep((fast.leaseExpiry + 500.millis).toMillis)
        replica.refresh("test")
        replica.maybeRefresh("test"): Unit
        replica.ensureOpen()
        assert(count(replica) == 2)
        assert(replica.getProcessedLocalCheckpoint == 1L)
      }
    }

  atest("the replica lists the segments of the point it shows"):
    withShard { shard =>
      withReplica(shard) { replica =>
        (0 until 3).foreach(i => shard.index(s"doc-$i"))
        shard.primary.refresh("test")
        replica.refresh("test")
        val primarySegments = shard.primary.segments(false).asScala.filter(_.isSearch).map(_.getName).toSet
        val replicaSegments = replica.segments(false).asScala.filter(_.isSearch)
        assert(replicaSegments.nonEmpty)
        assert(replicaSegments.map(_.getName).toSet == primarySegments)
        assert(replicaSegments.map(_.getNumDocs).sum == 3)
      }
    }

  atest("the replica reports completion stats"):
    withShard { shard =>
      withReplica(shard) { replica =>
        shard.index("doc-0")
        shard.primary.refresh("test")
        replica.refresh("test")
        val stats = replica.completionStats("*")
        assert(stats != null)
        assert(stats.getSizeInBytes == 0L)
        assert(replica.completionStats().getSizeInBytes == 0L)
      }
    }
