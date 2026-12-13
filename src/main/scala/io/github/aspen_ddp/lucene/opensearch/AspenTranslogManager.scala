package io.github.aspen_ddp.lucene.opensearch

import io.github.aspen_ddp.lucene.{AspenDirectory, AspenLog, LogCursor, LogOptions, LogPosition}
import org.apache.lucene.store.AlreadyClosedException
import org.opensearch.common.lease.Releasable
import org.opensearch.index.engine.MissingHistoryOperationsException
import org.opensearch.index.translog.{Translog, TranslogDeletionPolicy, TranslogException, TranslogManager,
  TranslogManagerContext, TranslogRecoveryRunner, TranslogStats}
import org.opensearch.index.translog.listener.TranslogEventListener

import java.io.IOException
import java.util.concurrent.{Semaphore, TimeoutException}
import java.util.concurrent.atomic.AtomicBoolean
import java.util.stream.Stream
import scala.collection.mutable
import scala.concurrent.{Await, ExecutionContext, Future}
import scala.util.control.NonFatal
import scala.util.{Failure, Success, Try}

/** The translog of an `index.aspen.enabled` shard: OpenSearch's `TranslogManager` over one `AspenLog` named
  * `translog` in the shard's `AspenDirectory`, whose history id is the translog UUID. It keeps no local files. Its
  * semantics follow `InternalTranslogManager` and `Translog`; see "`AspenTranslogManager`" in
  * docs/superpowers/specs/2026-12-12-opensearch-translog-design.md, as revised by
  * 2026-12-13-translog-provider-design.md.
  *
  * '''Binding.''' The `AspenLog` is created here, which touches nothing in Aspen. The log binds, and the `OpIndex` of
  * its retained operations is loaded by one scan, on the first call that needs them: by then the engine's `IndexWriter`
  * holds `write.lock`. The last synced global checkpoint is read here through `AspenLogReader`, so the engine's
  * deletion policy, which asks for it while the writer opens, never binds the log early.
  *
  * '''Adding and syncing.''' `add` joins the log's next batch and returns the operation's location at once. A sync
  * enqueues a `GlobalCheckpointRecord` after the operations it covers and waits until that record is durable; batches
  * commit in order, so every earlier record is durable too. When a record becomes durable, the sequence numbers of the
  * operations up to it go to the engine's persisted-sequence-number consumer, and a global-checkpoint record becomes
  * the last synced global checkpoint.
  *
  * '''Snapshots and trim markers.''' A snapshot (recovery, local history, `newChangesSnapshot`) takes its winning
  * positions from the `OpIndex` under `state`, then reads the log from the first of them, lazily and with no lock
  * held, yielding only those. While open it registers its first position, which trimming the log respects.
  * `trimOperationsFromTranslog` appends a `TrimRecord` whose `appliesBefore` sorts after every record before it and
  * not after the marker itself, and waits for it.
  *
  * '''Locks.''' Three, always taken in this order:
  *  - `syncGate`, a fair semaphore: each sync holds one permit while it runs; `drainSync` takes them all.
  *  - `completion`: serializes the processing of durable records, so that the consumer sees the sequence numbers in log
  *    order and a record's processing ends only once every record before it has been processed. The consumer (the
  *    engine's `LocalCheckpointTracker`) is called under it, never under `state`.
  *  - `state`: guards every mutable field below. `add` enqueues under it, so the order of `pending` is the order of the
  *    positions the log hands out. It is held only for in-memory work, except for the one scan that loads the
  *    `OpIndex`. No call into OpenSearch is made under it.
  * `add` also holds the engine's read lock (`context.readLock`) around all of this, as `Translog.add` does. Log futures
  * run their callbacks on the global execution context, never inline under `state`.
  *
  * '''Failure.''' A failed batch breaks the log, and a sync that times out is treated alike: the cause becomes the
  * tragic exception, thrown as is by the call that met it; every later call throws `AlreadyClosedException` with it as
  * the cause, so the engine fails the shard. An operation larger than `maxRecordBytes` fails `IllegalArgumentException`
  * before it joins a batch, and the log stays usable.
  *
  * @param readWindowBytes how many bytes of the most recently added operations are kept for `readOperation`
  */
final class AspenTranslogManager(directory: AspenDirectory, context: TranslogManagerContext, logOptions: LogOptions,
                                 readWindowBytes: Long) extends TranslogManager:
  import AspenTranslogManager.*

  /** Runs the log futures' callbacks: never inline, as one registered on a completed future under `state` would take
    * `completion` after `state`
    */
  private given ExecutionContext = ExecutionContext.global

  private val config = context.engineConfig
  private val shardId = config.getShardId
  private val translogUUID = context.translogUUID
  private val listener: TranslogEventListener = context.translogEventListener
  private val waitLimit = directory.options.ioTimeout * 4
  private val log = new AspenLog(directory, AspenTranslogProvider.LogName, translogUUID, logOptions)

  private val syncGate = new Semaphore(SyncPermits, true)
  private val completion = new Object
  private val state = new Object

  @volatile private var lastSyncedGlobalCheckpoint: Long =
    AspenTranslogProvider.lastSyncedGlobalCheckpoint(directory, translogUUID, AspenTranslogProvider.source(shardId))
  @volatile private var tragic: Exception = null
  @volatile private var closed = false
  private val pendingTranslogRecovery = new AtomicBoolean(true)

  // Guarded by `state`
  /** Loaded on first need; see `loaded` */
  private var opIndex: OpIndex = null
  /** The most recently added operations' records by position, at most `readWindowBytes` of them */
  private val window = new java.util.TreeMap[LogPosition, Array[Byte]](Ordering[LogPosition])
  private var windowBytes = 0L
  /** Records enqueued and not yet processed as durable, in log order */
  private val pending = new java.util.ArrayDeque[Pending]()
  /** Sorts after the last record written and before the next one; set when the index is loaded */
  private var lastWrite: Translog.Location = null
  /** The last operation this manager added */
  private var lastOp: Option[LogPosition] = None
  /** The last record processed as durable */
  private var durableThrough: Option[LogPosition] = None
  /** The last global-checkpoint record processed as durable */
  private var syncedThrough: Option[LogPosition] = None
  /** The newest global-checkpoint record enqueued and not yet durable, with its value and durable future */
  private var openSync: Option[(LogPosition, Long, Future[Unit])] = None
  /** Completes once the last record enqueued is processed as durable */
  private var lastEnqueued: Future[Unit] = Future.unit
  private var minSeqNoToKeep = Long.MinValue
  /** The first position of each open snapshot */
  private val openSnapshots = mutable.HashMap.empty[Snapshot, LogPosition]

  // --- adding

  override def add(operation: Translog.Operation): Translog.Location =
    val bytes = TranslogRecords.encode(OpRecord(operation))
    if bytes.length > logOptions.maxRecordBytes then
      throw new IllegalArgumentException(s"Translog operation [$operation] of shard $shardId encodes to " +
        s"${bytes.length} bytes, over the translog's limit of ${logOptions.maxRecordBytes} bytes")
    val term = config.getPrimaryTermSupplier.getAsLong
    if operation.primaryTerm > term then
      throw new IllegalArgumentException(
        s"Operation term is newer than the current term; current term[$term], operation term[$operation]")
    val held = context.readLock.acquire()
    try
      ensureOpen()
      val position = state.synchronized:
        val index = loaded()
        val (p, logged) = enqueue(bytes)
        index.add(p, operation.seqNo, operation.primaryTerm, bytes.length)
        remember(p, bytes)
        pending.add(Pending(p, Some(operation.seqNo), None))
        lastOp = Some(p)
        lastWrite = new Translog.Location(p.segment, p.offset.toLong, Int.MaxValue)
        lastEnqueued = afterDurable(p, logged)
        p
      TranslogRecords.location(position, bytes.length)
    finally held.close()

  /** Under `state`: joins `bytes` to the log's next batch. A failure other than the size check, made before, breaks */
  private def enqueue(bytes: Array[Byte]): (LogPosition, Future[Unit]) =
    try
      val (positions, logged) = log.enqueue(Seq(bytes))
      (positions.head, logged)
    catch case NonFatal(e) => throw broken(e)

  /** Under `state`: keeps `bytes` in the read window, dropping the oldest records past `readWindowBytes` */
  private def remember(p: LogPosition, bytes: Array[Byte]): Unit =
    if bytes.length <= readWindowBytes then
      window.put(p, bytes)
      windowBytes += bytes.length
      while windowBytes > readWindowBytes do
        windowBytes -= window.pollFirstEntry().getValue.length

  /** Completes once the record at `p` is durable and processed. A failure breaks the translog, whether of the batch
    * or of the processing: records drained and not reported would leave the persisted checkpoint behind for good
    */
  private def afterDurable(p: LogPosition, logged: Future[Unit]): Future[Unit] =
    logged.transform:
      case Success(_) =>
        Try(processDurable(p)) match
          case Failure(e) => Failure(broken(e))
          case done => done
      case Failure(e) => Failure(broken(e))

  /** The log commits in order, so every record up to `p` is durable: reports them, in order */
  private def processDurable(p: LogPosition): Unit = completion.synchronized:
    val durable = state.synchronized:
      val out = Vector.newBuilder[Pending]
      while !pending.isEmpty && Ordering[LogPosition].lteq(pending.peekFirst().position, p) do
        out += pending.pollFirst()
      out.result()
    durable.foreach: record =>
      record.globalCheckpoint.foreach(gcp => lastSyncedGlobalCheckpoint = gcp)
      record.seqNo.foreach(seqNo => context.persistedSequenceNumberConsumer.accept(seqNo))
    state.synchronized:
      durableThrough = Some(maxOf(durableThrough, p))
      durable.filter(_.globalCheckpoint.isDefined).lastOption.foreach: r =>
        syncedThrough = Some(maxOf(syncedThrough, r.position))
      if openSync.exists((q, _, _) => Ordering[LogPosition].lteq(q, p)) then openSync = None

  // --- syncing

  override def ensureTranslogSynced(locations: Stream[Translog.Location]): Boolean =
    val target = locations.reduce((a, b) => if a.compareTo(b) >= 0 then a else b)
    if target.isEmpty then
      false
    else
      val p = TranslogRecords.position(target.get)
      ensureOpen()
      syncing("translog sync failed"):
        val waitFor = state.synchronized:
          loaded()
          if syncedThrough.exists(s => Ordering[LogPosition].gt(s, p)) then
            None
          else
            openSync match
              case Some((q, _, f)) if Ordering[LogPosition].gt(q, p) => Some(f)
              case _ => Some(enqueueSync(config.getGlobalCheckpointSupplier.getAsLong))
        waitFor.foreach(f => await(f, s"syncing translog location $p"))
        if waitFor.isDefined then listener.onAfterTranslogSync()
        waitFor.isDefined

  override def syncTranslog(): Unit =
    ensureOpen()
    syncing("translog sync failed"):
      val gcp = config.getGlobalCheckpointSupplier.getAsLong
      val waitFor = state.synchronized:
        loaded()
        if !unsyncedLocked(gcp) then
          None
        else
          openSync match
            case Some((q, value, f)) if value == gcp && lastOp.forall(Ordering[LogPosition].gt(q, _)) => Some(f)
            case _ => Some(enqueueSync(gcp))
      waitFor.foreach(f => await(f, "syncing the translog"))
    listener.onAfterTranslogSync()

  /** Runs a sync under a permit of `syncGate`. A failure goes to the event listener (which fails the engine) and is
    * rethrown
    */
  private def syncing[T](reason: String)(body: => T): T =
    syncGate.acquire()
    try body
    catch
      case e: Exception =>
        try listener.onFailure(reason, e)
        catch case inner: Exception => e.addSuppressed(inner)
        throw e
    finally syncGate.release()

  /** Under `state`: enqueues a global-checkpoint record of `gcp`; its future completes once it is processed as
    * durable
    */
  private def enqueueSync(gcp: Long): Future[Unit] =
    val term = config.getPrimaryTermSupplier.getAsLong
    val (p, logged) = enqueue(TranslogRecords.encode(GlobalCheckpointRecord(gcp, term)))
    pending.add(Pending(p, None, Some(gcp)))
    val done = afterDurable(p, logged)
    openSync = Some((p, gcp, done))
    lastEnqueued = done
    done

  /** Under `state`: an operation was added after the last durable global-checkpoint record, or `gcp` differs from it */
  private def unsyncedLocked(gcp: Long): Boolean =
    lastOp.exists(p => syncedThrough.forall(s => Ordering[LogPosition].lt(s, p))) || gcp != lastSyncedGlobalCheckpoint

  override def isTranslogSyncNeeded: Boolean =
    ensureOpen()
    val gcp = config.getGlobalCheckpointSupplier.getAsLong
    state.synchronized(unsyncedLocked(gcp))

  override def drainSync(): Releasable =
    syncGate.acquireUninterruptibly(SyncPermits)
    val released = new AtomicBoolean(false)
    () => if released.compareAndSet(false, true) then syncGate.release(SyncPermits)

  /** Waits for `f`, for as long as the log's own blocking calls; a timeout breaks the translog */
  private def await(f: Future[Unit], what: String): Unit =
    try Await.result(f, waitLimit)
    catch case e: TimeoutException => throw broken(new IOException(s"Timed out after $waitLimit $what", e))

  // --- reading

  override def readOperation(location: Translog.Location): Translog.Operation =
    ensureOpen()
    val p = TranslogRecords.position(location)
    val (inWindow, durable) = state.synchronized:
      val bytes = Option(window.get(p))
      val durable = if durableThrough.exists(Ordering[LogPosition].gteq(_, p)) then Future.unit else lastEnqueued
      (bytes, durable)
    val bytes = inWindow.orElse:
      // A record not yet durable is not readable. Waiting past the limit breaks the translog, as a sync does: the
      // batch holding it has outlasted the log's own failure detection, so the log is as good as broken
      await(durable, s"waiting for translog location $p")
      Option.when(Ordering[LogPosition].gteq(p, log.start))(log.readAt(p))
    bytes.map(TranslogRecords.decode) match
      case Some(OpRecord(op)) => op
      case _ => null

  override def getTranslogLastWriteLocation: Translog.Location =
    ensureOpen()
    state.synchronized:
      loaded()
      lastWrite

  override def getMaxSeqNo: Long =
    ensureOpen()
    state.synchronized(loaded().maxSeqNo)

  override def getTranslogStats: TranslogStats =
    ensureOpen()
    val safeCommit = context.deletionPolicy.getLocalCheckpointOfSafeCommit
    state.synchronized:
      val index = loaded()
      val (uncommittedOps, uncommittedBytes) = index.opsAbove(safeCommit)
      new TranslogStats.Builder()
        .numberOfOperations(index.opCount)
        .translogSizeInBytes(index.bytes)
        .uncommittedOperations(uncommittedOps)
        .uncommittedSizeInBytes(uncommittedBytes)
        .earliestLastModifiedAge(index.oldestAddedAt.fold(0L)(t => math.max(0L, System.currentTimeMillis() - t)))
        .build()

  /** As `InternalTranslogManager`'s: the bytes of the operations above the last commit's local checkpoint reach the
    * threshold, and a new commit would cover more of them (the processed checkpoint is past the last commit's) or all
    * of them
    */
  override def shouldPeriodicallyFlush(localCheckpointOfLastCommit: Long, flushThreshold: Long): Boolean =
    val (_, uncommittedBytes) = state.synchronized(loaded().opsAbove(localCheckpointOfLastCommit))
    if uncommittedBytes < flushThreshold then
      false
    else
      val processed = context.processedCheckpointSupplier.getAsLong
      processed > localCheckpointOfLastCommit || processed == context.maxSeqNoSupplier.getAsLong

  override def getTranslogGeneration: Translog.TranslogGeneration =
    ensureOpen()
    val generation = state.synchronized:
      loaded()
      lastWrite.generation
    new Translog.TranslogGeneration(translogUUID, generation)

  override def getLastSyncedGlobalCheckpoint: Long = lastSyncedGlobalCheckpoint

  override def getTranslogUUID: String = translogUUID

  override def getDeletionPolicy: TranslogDeletionPolicy = context.deletionPolicy

  override def getTragicExceptionIfClosed: Exception = tragic

  // --- generations: a location's generation is its log segment, and trimming is by position, so nothing rolls

  override def shouldRollTranslogGeneration(): Boolean = false

  override def rollTranslogGeneration(): Unit =
    val held = context.readLock.acquire()
    try ensureOpen()
    finally held.close()

  // --- recovery

  override def recoverFromTranslog(runner: TranslogRecoveryRunner, localCheckpoint: Long,
                                   recoverUpToSeqNo: Long): Int =
    listener.onBeginTranslogRecovery()
    val held = context.readLock.acquire()
    try
      ensureOpen()
      if !pendingTranslogRecovery.get() then
        throw new IllegalStateException("Engine has already been recovered")
      try
        val recovered =
          if localCheckpoint < recoverUpToSeqNo then
            try
              val snapshot = newSnapshot(localCheckpoint + 1, recoverUpToSeqNo, requiredFullRange = false)
              try runner.run(snapshot)
              finally snapshot.close()
            catch case NonFatal(e) => throw new TranslogException(shardId, "failed to recover from translog", e)
          else
            0
        pendingTranslogRecovery.set(false)
        listener.onAfterTranslogRecovery()
        recovered
      catch
        case e: Exception =>
          pendingTranslogRecovery.set(true)
          try listener.onFailure("failed to recover from translog", e)
          catch case inner: Exception => e.addSuppressed(inner)
          throw e
    finally held.close()

  override def restoreLocalHistoryFromTranslog(processedCheckpoint: Long, runner: TranslogRecoveryRunner): Int =
    val held = context.readLock.acquire()
    try
      ensureOpen()
      val snapshot = newSnapshot(processedCheckpoint + 1, Long.MaxValue, requiredFullRange = false)
      try runner.run(snapshot)
      finally snapshot.close()
    finally held.close()

  override def newChangesSnapshot(fromSeqNo: Long, toSeqNo: Long, requiredFullRange: Boolean): Translog.Snapshot =
    ensureOpen()
    newSnapshot(fromSeqNo, toSeqNo, requiredFullRange)

  /** As `Translog.trimOperations`: operations of terms below `belowTerm` and above `aboveSeqNo`, added before now, are
    * dropped from every later read. Appends a `TrimRecord` saying so and waits until it is durable
    */
  override def trimOperationsFromTranslog(belowTerm: Long, aboveSeqNo: Long): Unit =
    val held = context.readLock.acquire()
    try
      ensureOpen()
      val term = config.getPrimaryTermSupplier.getAsLong
      if term < belowTerm then
        throw new IllegalArgumentException("Trimming the translog can only be done for terms lower than the current " +
          s"one. Trim requested for term [ $belowTerm ] , current is [ $term ]")
      val done = state.synchronized:
        val index = loaded()
        // Sorts after the last operation added (or, after a load, the last record) and not after the marker
        val before = LogPosition(lastWrite.generation, lastWrite.translogLocation.toInt + 1)
        val trim = TrimRecord(belowTerm, aboveSeqNo, before)
        val (p, logged) = enqueue(TranslogRecords.encode(trim))
        index.addTrim(trim, p)
        pending.add(Pending(p, None, None))
        lastEnqueued = afterDurable(p, logged)
        lastEnqueued
      await(done, s"trimming operations below term $belowTerm above seqNo $aboveSeqNo")
    catch
      case e: AlreadyClosedException =>
        listener.onFailure("translog operations trimming failed", e)
        throw e
      case e: Exception =>
        try listener.onFailure("translog operations trimming failed", e)
        catch case inner: Exception => e.addSuppressed(inner)
        throw new TranslogException(shardId, "failed to trim translog operations", e)
    finally held.close()

  /** A snapshot of the winning operations of sequence numbers `from` to `to`, registered while open. Fails as
    * `Translog.newSnapshot` does, but at once, when `requiredFullRange` and a sequence number in range is missing
    */
  private def newSnapshot(from: Long, to: Long, requiredFullRange: Boolean): Snapshot =
    require(from <= to, s"from_seq_no [$from] > to_seq_no [$to]")
    require(from >= 0, s"from_seq_no must be non-negative [$from]")
    state.synchronized:
      val winners = loaded().winners(from, to)
      val last = winners.positions.lastOption
      val durable =
        if last.forall(l => durableThrough.exists(Ordering[LogPosition].gteq(_, l))) then Future.unit
        else lastEnqueued
      if requiredFullRange then
        firstMissing(winners.seqNos, from, to).foreach: missing =>
          throw new MissingHistoryOperationsException(s"Not all operations between from_seqno [$from] and to_seqno " +
            s"[$to] found; the first missing is [$missing]")
      val snapshot = new Snapshot(winners, durable)
      winners.positions.headOption.foreach(first => openSnapshots.put(snapshot, first))
      snapshot

  /** The first position an open snapshot still reads, if any: the log is never trimmed past it */
  private[opensearch] def oldestSnapshotPosition: Option[LogPosition] = state.synchronized:
    openSnapshots.valuesIterator.minOption

  /** Reads the winners' records from the log in order, once every one of them is durable. It holds no lock while
    * reading. `close` releases its registration and its cursor
    */
  private final class Snapshot(winners: OpIndex.Winners, durable: Future[Unit]) extends Translog.Snapshot:
    private var cursor: LogCursor = null
    private var nextIndex = 0
    private val closedOnce = new AtomicBoolean(false)

    override def totalOperations(): Int = winners.positions.size

    override def skippedOperations(): Int = winners.dropped

    override def next(): Translog.Operation =
      if nextIndex >= winners.positions.size then
        null
      else
        if cursor == null then
          await(durable, "waiting for the positions of a translog snapshot")
          cursor = log.read(winners.positions.head)
        val wanted = winners.positions(nextIndex)
        var found: Translog.Operation = null
        while found == null do
          if !cursor.hasNext then
            throw new IOException(s"The translog of $shardId ended before position $wanted")
          val (p, bytes) = cursor.next()
          if p == wanted then
            TranslogRecords.decode(bytes) match
              case OpRecord(op) => found = op
              case other => throw new IOException(s"Expected an operation at $p of the translog of $shardId: $other")
          else if Ordering[LogPosition].gt(p, wanted) then
            throw new IOException(s"Position $wanted of the translog of $shardId is gone")
        nextIndex += 1
        if nextIndex == winners.positions.size then closeCursor()
        found

    override def close(): Unit =
      if closedOnce.compareAndSet(false, true) then
        closeCursor()
        state.synchronized(openSnapshots.remove(this))

    private def closeCursor(): Unit =
      if cursor != null then
        cursor.close()
        cursor = null

  override def skipTranslogRecovery(): Unit =
    assert(pendingTranslogRecovery.get(), "translogRecovery is not pending but should be")
    pendingTranslogRecovery.set(false)

  override def ensureCanFlush(): Unit =
    if pendingTranslogRecovery.get() then
      throw new IllegalStateException(s"$shardId flushes are disabled - pending translog recovery")

  // --- retention: the deletion policy is not applied yet, so the log keeps every operation

  override def trimUnreferencedTranslogFiles(): Unit = ()

  override def trimUnreferencedReaders(): Unit = ()

  override def setMinSeqNoToKeep(seqNo: Long): Unit = state.synchronized:
    minSeqNoToKeep = seqNo

  /** Nothing to do in Aspen: the index's store owns the log */
  override def onDelete(): Unit = ()

  /** Crash-only: nothing is released, and batches in flight complete or fail on their own */
  override def close(): Unit = closed = true

  // --- state

  /** Under `state`: the `OpIndex`, loaded by scanning the retained log on first use. The scan also finds the newest
    * global-checkpoint record, newer than the one read at construction if a fenced writer appended one in between
    */
  private def loaded(): OpIndex =
    if opIndex == null then
      val index = new OpIndex
      val start = log.start
      val cursor = log.read(start)
      try
        cursor.foreach: (p, bytes) =>
          TranslogRecords.decode(bytes) match
            case OpRecord(op) => index.add(p, op.seqNo, op.primaryTerm, bytes.length)
            case trim: TrimRecord => index.addTrim(trim, p)
            case GlobalCheckpointRecord(gcp, _) =>
              if syncedThrough.forall(Ordering[LogPosition].lt(_, p)) then
                syncedThrough = Some(p)
                lastSyncedGlobalCheckpoint = gcp
          durableThrough = Some(maxOf(durableThrough, p))
      finally cursor.close()
      val end = log.end
      lastWrite = new Translog.Location(end.segment, end.offset - 1L, Int.MaxValue)
      opIndex = index
    opIndex

  /** Throws once the engine is closed, the translog is closed, or the log has broken */
  private def ensureOpen(): Unit =
    val t = tragic
    if t != null then
      throw new AlreadyClosedException(s"The translog of $shardId is closed by a tragic event", t)
    context.lifecycle.ensureOpen()
    if closed then
      throw new AlreadyClosedException(s"The translog of $shardId is already closed")

  /** Records `e` as the tragic exception unless one is already recorded, and returns the one to throw */
  private def broken(e: Throwable): Exception = state.synchronized:
    if tragic == null then
      tragic = e match
        case ex: Exception => ex
        case other => new IOException(s"The translog of $shardId failed", other)
    e match
      case ex: Exception => ex
      case _ => tragic

object AspenTranslogManager:
  private val SyncPermits = Int.MaxValue

  /** A record enqueued and not yet processed as durable: an operation's `seqNo`, a global checkpoint, or neither (a
    * trim marker)
    */
  private final case class Pending(position: LogPosition, seqNo: Option[Long], globalCheckpoint: Option[Long])

  /** The first sequence number from `from` to `to` that `seqNos` (in order, all in range) lacks */
  private def firstMissing(seqNos: IndexedSeq[Long], from: Long, to: Long): Option[Long] =
    val gap = seqNos.indices.find(i => seqNos(i) != from + i)
    gap match
      case Some(i) => Some(from + i)
      case None => Option.when(from + seqNos.size <= to)(from + seqNos.size)

  private def maxOf(current: Option[LogPosition], p: LogPosition): LogPosition =
    current.fold(p)(Ordering[LogPosition].max(_, p))
