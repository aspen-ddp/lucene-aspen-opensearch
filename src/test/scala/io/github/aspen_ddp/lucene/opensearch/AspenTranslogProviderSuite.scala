package io.github.aspen_ddp.lucene.opensearch

import io.github.aspen_ddp.lucene.{AspenDirectory, AspenIndex, AspenLog, AspenLogReader, DirectoryOptions}
import io.github.aspen_ddp.lucene.{LockSuperseded, LogPosition}
import org.apache.lucene.store.{ByteBuffersDirectory, LockObtainFailedException}
import org.opensearch.index.translog.{Translog, TranslogCorruptedException}
import org.opensearch.threadpool.{TestThreadPool, ThreadPool}

import java.util.concurrent.TimeUnit
import scala.concurrent.duration.*
import scala.concurrent.{Await, Future}
import scala.util.Try

class AspenTranslogProviderSuite extends AspenOpenSearchSuite:
  private val opts = DirectoryOptions(leaseRenewInterval = 200.millis, leaseExpiry = 30.seconds,
    reclaimInterval = 1.hour, reclaimGrace = Duration.Zero, ioTimeout = 20.seconds, holder = "translog-provider")
  private val fast = opts.copy(leaseRenewInterval = 100.millis, leaseExpiry = 1500.millis)

  private val provider = AspenTranslogProvider()

  private def open(index: AspenIndex, o: DirectoryOptions = opts): AspenDirectory =
    AspenDirectory.open(index, o)(using executionContext)

  private def await[T](f: Future[T]): T = Await.result(f, 60.seconds)

  /** Runs `body` with a shard over `dir`, then closes the directories */
  private def withShard[T](dir: AspenDirectory, others: AspenDirectory*)(body: ShardFixture => T): T =
    val pool = new TestThreadPool("aspen-translog-provider")
    val shard = ShardFixture(dir, pool)
    try body(shard)
    finally
      shard.close()
      ThreadPool.terminate(pool, 10, TimeUnit.SECONDS)
      (dir +: others).foreach(d => Try(d.close()))

  private def gcp(globalCheckpoint: Long, term: Long): Array[Byte] =
    TranslogRecords.encode(GlobalCheckpointRecord(globalCheckpoint, term))

  private def op(seqNo: Long, sourceBytes: Int = 10): Array[Byte] =
    TranslogRecords.encode(OpRecord(Translog.Index(s"doc-$seqNo", seqNo, 1L, Array.fill[Byte](sourceBytes)(7))))

  /** Writes `records` to the translog log of history `uuid` on `dir`, under write.lock */
  private def writeHistory(dir: AspenDirectory, uuid: String, records: Seq[Array[Byte]]): Unit =
    val lock = dir.obtainLock(AspenDirectory.WriteLock)
    try
      val log = new AspenLog(dir, AspenTranslogProvider.LogName, uuid)
      records.foreach(r => await(log.append(r)))
    finally lock.close()

  private def recordCount(dir: AspenDirectory): Int =
    val reader = AspenLogReader.open(dir, AspenTranslogProvider.LogName).get
    val cursor = reader.read(reader.start)
    try cursor.size
    finally cursor.close()

  atest("a new history reads back its initial global checkpoint"):
    for
      index <- newIndex()
      res <- blockingly:
        withShard(open(index)): shard =>
          val u = provider.createNewHistory(shard.context, 5, 1, null)
          assert(u != null)
          provider.readLastSyncedGlobalCheckpoint(shard.context, u) shouldBe 5
          shard.translogFiles shouldBe empty
    yield res

  atest("a given UUID already stored starts empty at the given checkpoint"):
    for
      index <- newIndex()
      res <- blockingly:
        val dir = open(index)
        withShard(dir): shard =>
          val u = "stored-history"
          writeHistory(dir, u, (0 until 19).map(i => op(i)) :+ gcp(40, 1))
          recordCount(dir) shouldBe 20
          provider.readLastSyncedGlobalCheckpoint(shard.context, u) shouldBe 40
          provider.createNewHistory(shard.context, 7, 2, u) shouldBe u
          provider.readLastSyncedGlobalCheckpoint(shard.context, u) shouldBe 7
          recordCount(dir) shouldBe 1
    yield res

  atest("the newest global checkpoint is found behind a record spanning segments"):
    for
      index <- newIndex(chunkSize = 4096)
      res <- blockingly:
        val dir = open(index)
        withShard(dir): shard =>
          val u = "spanning"
          writeHistory(dir, u, Seq(gcp(3, 1), gcp(9, 1), op(100, 10000)))
          val reader = AspenLogReader.open(dir, AspenTranslogProvider.LogName).get
          // The op record runs through the last segment, so no record starts in it
          reader.firstRecordIn(reader.end.segment) shouldBe None
          provider.readLastSyncedGlobalCheckpoint(shard.context, u) shouldBe 9
    yield res

  atest("a record of another format version or an unknown type in the tail fails TranslogCorruptedException"):
    for
      index <- newIndex()
      res <- blockingly:
        val dir = open(index)
        withShard(dir): shard =>
          def unknown(version: Byte, recordType: Byte) =
            val bytes = gcp(5, 1)
            bytes(0) = version
            bytes(1) = recordType
            bytes
          writeHistory(dir, "u", Seq(gcp(3, 1), op(0)))
          provider.readLastSyncedGlobalCheckpoint(shard.context, "u") shouldBe 3
          // Skipped by type, never decoded, before the checkpoint record: still found
          writeHistory(dir, "u", Seq(op(1)))
          provider.readLastSyncedGlobalCheckpoint(shard.context, "u") shouldBe 3
          writeHistory(dir, "u", Seq(unknown(9, 3)))
          val version = intercept[TranslogCorruptedException](
            provider.readLastSyncedGlobalCheckpoint(shard.context, "u"))
          assert(version.getMessage.contains("aspen log translog of aspen-index"), version.getMessage)
          assert(version.getMessage.contains("not a translog record of format 1"), version.getMessage)
          writeHistory(dir, "v", Seq(gcp(3, 1), unknown(TranslogRecords.FormatVersion, 77)))
          val recordType = intercept[TranslogCorruptedException](
            provider.readLastSyncedGlobalCheckpoint(shard.context, "v"))
          assert(recordType.getMessage.contains("not a translog record of format 1"), recordType.getMessage)
    yield res

  atest("a lock held by a crashed writer fails, then succeeds once its lease expires"):
    for
      index <- newIndex()
      res <- blockingly:
        val a = open(index, fast)
        val b = open(index, fast)
        withShard(b, a): shard =>
          val u = provider.createNewHistory(shard.context, 4, 1, null)
          def view = AspenLogReader.open(b, AspenTranslogProvider.LogName).map(r => (r.historyId, r.start, r.end))
          val before = view
          a.setLockToken(1) // the same term as the history's: a higher one would take the lock from the dead writer
          a.obtainLock(AspenDirectory.WriteLock)
          a.stopLeaseRenewal()
          assertThrows[LockObtainFailedException](provider.createNewHistory(shard.context, 8, 1, null))
          view shouldBe before
          provider.readLastSyncedGlobalCheckpoint(shard.context, u) shouldBe 4
          Thread.sleep(2000)
          val u2 = provider.createNewHistory(shard.context, 8, 1, null)
          assert(u2 != u)
          provider.readLastSyncedGlobalCheckpoint(shard.context, u2) shouldBe 8
    yield res

  atest("no log, another history, or no record fails TranslogCorruptedException"):
    for
      index <- newIndex()
      res <- blockingly:
        val dir = open(index)
        withShard(dir): shard =>
          def failure(): TranslogCorruptedException =
            val e = intercept[TranslogCorruptedException](provider.readLastSyncedGlobalCheckpoint(shard.context, "u"))
            assert(e.getMessage.contains("aspen log translog of aspen-index"), e.getMessage)
            e
          val noLog = failure()
          assert(noLog.getMessage.contains("no log translog"), noLog.getMessage)
          writeHistory(dir, "other", Seq(gcp(3, 1)))
          val otherHistory = failure()
          assert(otherHistory.getMessage.contains("holds translog history other, not u"), otherHistory.getMessage)
          writeHistory(dir, "u", Seq(op(0), op(1)))
          val noRecord = failure()
          assert(noRecord.getMessage.contains("history u holds no global checkpoint record"), noRecord.getMessage)
    yield res

  atest("a store not over an AspenDirectory fails naming the setting"):
    val pool = new TestThreadPool("aspen-translog-provider")
    val shard = ShardFixture(new ByteBuffersDirectory(), pool)
    try
      val e = intercept[IllegalStateException](AspenTranslogProvider.aspenDirectoryOf(shard.store))
      assert(e.getMessage.contains("index.aspen.enabled"), e.getMessage)
      val e2 = intercept[IllegalStateException](provider.readLastSyncedGlobalCheckpoint(shard.context, "u"))
      assert(e2.getMessage.contains("index.aspen.enabled"), e2.getMessage)
      Future.successful(succeed)
    finally
      shard.close()
      ThreadPool.terminate(pool, 10, TimeUnit.SECONDS)

  atest("createNewHistory at a lower term than the lock's fails LockSuperseded"):
    for
      index <- newIndex()
      res <- blockingly:
        val high = open(index)
        val low = open(index)
        withShard(high, low): shard =>
          provider.createNewHistory(shard.context, 5, 2, null)
          val lowShard = ShardFixture(low, shard.threadPool)
          try
            intercept[LockSuperseded](provider.createNewHistory(lowShard.context, 5, 1, null))
            assert(provider.createNewHistory(lowShard.context, 5, 2, null) != null)
          finally lowShard.close()
    yield res
