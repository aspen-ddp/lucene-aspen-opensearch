package io.github.aspen_ddp.lucene.opensearch

import io.github.aspen_ddp.lucene.{AspenDirectory, AspenLog, AspenLogReader, DirectoryOptions, LogOptions, LogPosition}
import org.opensearch.index.engine.InternalEngine
import org.opensearch.index.translog.{Translog, TranslogRecoveryRunner}
import org.opensearch.threadpool.{TestThreadPool, ThreadPool}

import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.TimeUnit
import scala.collection.mutable
import scala.concurrent.{Await, Future}
import scala.concurrent.duration.*
import scala.util.Try

/** Operations larger than the log's record limit, split across chunk records */
class AspenTranslogChunkSuite extends AspenOpenSearchSuite:
  private val opts = DirectoryOptions(leaseRenewInterval = 200.millis, leaseExpiry = 30.seconds,
    reclaimInterval = 1.hour, reclaimGrace = Duration.Zero, ioTimeout = 20.seconds, holder = "translog-chunk")

  private val logOptions = LogOptions(maxRecordBytes = 4096)

  /** Runs `body` on a bootstrapped shard's directory, fixture and recovered engine, then closes them */
  private def onEngine[T](readWindowBytes: Long = 16L * 1024 * 1024, indexName: String = testName)
                         (body: (AspenDirectory, EngineFixture, InternalEngine) => T): Future[T] =
    for
      index <- newIndex(indexName)
      res <- blockingly:
        val dir = AspenDirectory.open(index, opts)(using executionContext)
        val pool = new TestThreadPool("aspen-translog-chunk")
        val fixture = EngineFixture(dir, pool, Translog.Durability.REQUEST,
          AspenTranslogProvider(logOptions, readWindowBytes))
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

  /** A source of about `kib` KiB, naming `id` */
  private def bigSource(id: String, kib: Int = 20): String = s"""{"id":"$id","f":"${id.take(1) * (kib * 1024)}"}"""

  private def bigOp(id: String, seqNo: Long, term: Long = 1): Translog.Index =
    new Translog.Index(id, seqNo, term, bigSource(id).getBytes(UTF_8))

  /** The raw records of the translog log, decoded */
  private def records(dir: AspenDirectory): Seq[(LogPosition, TranslogRecord)] =
    val reader = AspenLogReader.open(dir, AspenTranslogProvider.LogName).get
    val cursor = reader.read(reader.start)
    try cursor.map((p, bytes) => (p, TranslogRecords.decode(bytes))).toVector
    finally cursor.close()

  /** The ops of the log, their chunks put together */
  private def ops(dir: AspenDirectory): Seq[Translog.Operation] =
    val assembler = ChunkAssembler("test")
    val reader = AspenLogReader.open(dir, AspenTranslogProvider.LogName).get
    val cursor = reader.read(reader.start)
    try
      cursor.flatMap((p, bytes) => assembler.offer(p, bytes)).map(_.record)
        .collect { case OpRecord(op) => op }.toVector
    finally cursor.close()

  private def drain(snapshot: Translog.Snapshot): Vector[Translog.Operation] =
    try Iterator.continually(snapshot.next()).takeWhile(_ != null).toVector
    finally snapshot.close()

  /** A runner that records the ops it sees */
  private def recording(seen: mutable.Buffer[Translog.Operation]): TranslogRecoveryRunner = snapshot =>
    val got = Iterator.continually(snapshot.next()).takeWhile(_ != null).toVector
    seen ++= got
    got.size

  private def source(op: Translog.Operation): String = op.asInstanceOf[Translog.Index].source.utf8ToString

  atest("an oversized op is added, read, snapshotted, counted and synced as one op"):
    def check(readWindowBytes: Long, indexName: String) =
      onEngine(readWindowBytes, indexName): (dir, fixture, engine) =>
        val manager = engine.translogManager()
        fixture.index(engine, "small-0")
        val big = fixture.index(engine, "big-1", bigSource("big-1"))
        fixture.index(engine, "small-2")
        engine.getPersistedLocalCheckpoint shouldBe 2
        assert(records(dir).count(_._2.isInstanceOf[ChunkRecord]) > 4, "the op was not chunked")
        val read = manager.readOperation(big.getTranslogLocation)
        read.seqNo shouldBe 1
        source(read) shouldBe bigSource("big-1")
        val snapshot = drain(manager.newChangesSnapshot(1, 1, true))
        snapshot.map(_.seqNo) shouldBe Vector(1L)
        source(snapshot.head) shouldBe bigSource("big-1")
        manager.getTranslogStats.estimatedNumberOfOperations shouldBe 3
        manager.ensureTranslogSynced(java.util.stream.Stream.of(big.getTranslogLocation)) shouldBe false
    for
      _ <- check(16L * 1024 * 1024, "window")
      res <- check(0, "aspen")
    yield res

  atest("oversized ops interleaved with small ones from several threads read back intact"):
    onEngine(): (dir, fixture, engine) =>
      val threads = (0 until 4).map: t =>
        new Thread(() =>
          (0 until 6).foreach: i =>
            if i % 2 == 0 then fixture.index(engine, s"big-$t-$i", bigSource(s"big-$t-$i", 5 + i))
            else fixture.index(engine, s"small-$t-$i"))
      threads.foreach(_.start())
      threads.foreach(_.join(60000))
      engine.getPersistedLocalCheckpoint shouldBe 23
      val got = drain(engine.translogManager().newChangesSnapshot(0, 23, true)).sortBy(_.seqNo)
      got.map(_.seqNo) shouldBe (0L to 23L)
      got.foreach: op =>
        val id = op.asInstanceOf[Translog.Index].id
        if id.startsWith("big") then source(op) shouldBe bigSource(id, 5 + id.last.asDigit)
        else source(op) shouldBe "{}"
      // Each chunk follows the one before it in the log
      val raw = records(dir).map(_._2)
      raw.zip(raw.drop(1)).foreach:
        case (before, ChunkRecord(i, n, _)) if i > 0 =>
          before match
            case ChunkRecord(j, m, _) => (j, m) shouldBe (i - 1, n)
            case other => fail(s"chunk $i of $n follows $other")
        case _ => ()
      succeed

  atest("a reload recovers an oversized op"):
    onEngine(): (dir, fixture, engine) =>
      fixture.index(engine, "small-0")
      fixture.index(engine, "big-1", bigSource("big-1"))
      fixture.index(engine, "small-2")
      engine.close()
      val reopened = new InternalEngine(fixture.config)
      try
        val seen = mutable.Buffer.empty[Translog.Operation]
        reopened.translogManager().recoverFromTranslog(recording(seen), -1, Long.MaxValue) shouldBe 3
        seen.map(_.seqNo).sorted shouldBe Seq(0L, 1L, 2L)
        source(seen.find(_.seqNo == 1).get) shouldBe bigSource("big-1")
        reopened.translogManager().getTranslogStats.estimatedNumberOfOperations shouldBe 3
      finally reopened.close()

  atest("an incomplete chunk set left by a broken writer is ignored, also once a later writer appends after it"):
    onEngine(): (dir, fixture, engine) =>
      fixture.index(engine, "small-0")
      fixture.index(engine, "small-1")
      val uuid = engine.translogManager().getTranslogUUID
      engine.close()
      // A writer that broke between the batches holding an op's chunks
      val lock = dir.obtainLock(AspenDirectory.WriteLock)
      try
        val log = new AspenLog(dir, AspenTranslogProvider.LogName, uuid, logOptions)
        val chunks = TranslogRecords.split(TranslogRecords.encode(OpRecord(bigOp("big-2", 2))), 4096)
        chunks.init.foreach(c => Await.result(log.append(c), 30.seconds))
      finally lock.close()
      def recover(expected: Seq[Long]): Unit =
        val reopened = fixture.openEngine()
        try
          val seen = drain(reopened.translogManager().newChangesSnapshot(0, Long.MaxValue, false))
          seen.map(_.seqNo).sorted shouldBe expected
          if expected.size == 2 then fixture.index(reopened, "small-2")
        finally reopened.close()
      recover(Seq(0L, 1L))
      // The next writer appended after the cut-short set: still no error
      recover(Seq(0L, 1L, 2L))
      succeed

  atest("the last synced global checkpoint is found past oversized ops"):
    onEngine(readWindowBytes = 0): (dir, fixture, engine) =>
      val manager = engine.translogManager()
      fixture.index(engine, "big-0", bigSource("big-0"))
      fixture.globalCheckpoint.set(0)
      manager.syncTranslog()
      // Durable, with no global-checkpoint record after it: the tail walk reads back through its chunks
      val location = manager.add(bigOp("big-1", 1))
      manager.readOperation(location).seqNo shouldBe 1
      // Each chunk's frame (up to the 4096-byte record limit, plus its header) is longer than what a 4096-byte segment
      // holds after its own header, so every chunk but the last runs into the next segment, and the last segment in
      // which a record starts, where the walk begins, starts with the last chunk: in the middle of its set
      val reader = AspenLogReader.open(dir, AspenTranslogProvider.LogName).get
      val walkStart = (reader.end.segment to reader.start.segment by -1).iterator.flatMap(reader.firstRecordIn).next()
      TranslogRecords.decode(reader.readAt(walkStart)) match
        case ChunkRecord(index, count, _) => assert(index > 0 && index == count - 1, s"chunk $index of $count")
        case other => fail(s"the tail walk starts at $other, not a chunk in the middle of its set")
      fixture.provider.readLastSyncedGlobalCheckpoint(fixture.shard.context, manager.getTranslogUUID) shouldBe 0

  atest("a trim past an oversized op frees all of its chunks"):
    onEngine(): (dir, fixture, engine) =>
      val manager = engine.translogManager()
      fixture.index(engine, "small-0")
      fixture.index(engine, "big-1", bigSource("big-1"))
      fixture.globalCheckpoint.set(1)
      engine.flush(true, true)
      fixture.index(engine, "small-2")
      fixture.index(engine, "big-3", bigSource("big-3"))
      manager.trimUnreferencedTranslogFiles()
      val raw = records(dir).map(_._2)
      raw.collectFirst { case c: ChunkRecord => c.index } shouldBe Some(0)
      ops(dir).map(_.seqNo) shouldBe Seq(2L, 3L)
      val snapshot = drain(manager.newChangesSnapshot(2, 3, true))
      snapshot.map(_.seqNo) shouldBe Vector(2L, 3L)
      source(snapshot(1)) shouldBe bigSource("big-3")
      manager.getTranslogStats.estimatedNumberOfOperations shouldBe 2

  test("OpIndex never places a trim target inside an op's records"):
    val index = new OpIndex
    index.add(LogPosition(1, 0), 0, 1, 100)
    index.add(LogPosition(1, 100), 1, 1, 9000, last = LogPosition(3, 50))
    index.add(LogPosition(3, 200), 2, 1, 100)
    index.outsideOps(LogPosition(2, 10)) shouldBe LogPosition(1, 100)
    index.outsideOps(LogPosition(3, 50)) shouldBe LogPosition(1, 100)
    index.outsideOps(LogPosition(3, 100)) shouldBe LogPosition(3, 100)
    index.outsideOps(LogPosition(1, 100)) shouldBe LogPosition(1, 100)
    index.outsideOps(LogPosition(1, 50)) shouldBe LogPosition(1, 50)
