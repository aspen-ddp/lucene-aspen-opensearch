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
  * '''Oversized operations.''' InternalEngine adds an operation to the translog only after indexing it into Lucene, so
  * refusing one would leave a gap in the sequence numbers that holds the checkpoints back. An operation whose record
  * would exceed the log's `maxRecordBytes` is split into `ChunkRecord`s instead, enqueued under `state` so that they
  * are contiguous, one `enqueue` call each: one call's records are one batch, so commit atomically, but one call holds
  * at most `maxRecordBytes`. The chunks may therefore commit in separate batches, and a writer that breaks between them
  * leaves a set cut short; `ChunkAssembler` drops it on reading. The operation is one operation everywhere: at its first
  * chunk's position, as large as all its chunks, and processed as durable (its sequence number persisted) at its last.
  * Trimming never cuts inside it (`OpIndex.outsideOps`).
  *
  * '''Snapshots and trim markers.''' A snapshot (recovery, local history, `newChangesSnapshot`) takes its winning
  * positions from the `OpIndex` under `state`, then reads the log from the first of them, lazily and with no lock
  * held, yielding only those. While open it registers its first position, which trimming the log respects.
  * `trimOperationsFromTranslog` appends a `TrimRecord` whose `appliesBefore` sorts after every record before it and
  * not after the marker itself, and waits for it.
  *
  * '''Retention.''' Trimming frees the log before the first operation above `min(the safe commit's local
  * checkpoint, setMinSeqNoToKeep's value - 1)`, or up to the log's end if there is none, but never past the first
  * position of an open snapshot. If that passes the last durable global-checkpoint record, the trim first waits for a
  * record after it to be durable (one in flight, else a re-appended copy), so the log always holds a durable one for
  * the provider to find in the tail, even if the trim commits before a batch in flight. A trim marker needs no such
  * care: it covers only operations before itself, so once the log is trimmed past it no retained operation matches
  * it. The `OpIndex` drops what is trimmed before the log is trimmed, so no snapshot opened meanwhile reads it.
  * `rollTranslogGeneration` syncs, as `Translog.rollGeneration` does, so the trim that follows a flush's commit frees
  * what the commit covers at once.
  *
  * '''Locks.''' Three, always taken in this order:
  *  - `syncGate`, a fair semaphore: each sync holds one permit while it runs; `drainSync` takes them all, to wait for
  *    the syncs in progress, and gives them back at once.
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
  * the cause, so the engine fails the shard, but `ensureTranslogSynced` throws an `IOException` for a write that is not
  * durable, so that it is not acknowledged. A failed or timed-out trim does not break the log, which keeps the
  * records, but fails the engine as in `InternalTranslogManager`: through the event listener from
  * `trimUnreferencedTranslogFiles` and `rollTranslogGeneration`, and thrown to the engine from
  * `trimUnreferencedReaders`.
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
  private val source = AspenTranslogProvider.source(shardId)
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
  /** Set by `setMinSeqNoToKeep`: the operations from this sequence number on are kept */
  private var minSeqNoToKeep: Option[Long] = None
  /** The sequence number the last trim kept the operations above, unless a snapshot held it back */
  private var trimmedAbove: Option[Long] = None
  /** The first position of each open snapshot */
  private val openSnapshots = mutable.HashMap.empty[Snapshot, LogPosition]

  // --- adding

  override def add(operation: Translog.Operation): Translog.Location =
    add(java.util.List.of(operation))(0)

  /** As `Translog.add(List)`: every operation's term is checked before any is added, and the operations are added in
    * one critical section (the engine's read lock, then `state`, each taken once), so they are contiguous in the log.
    * Each is processed exactly as a lone `add` would: its own pending record and durable future, in log order.
    * Encoding and splitting happen before the locks are taken
    */
  override def add(operations: java.util.List[Translog.Operation]): Array[Translog.Location] =
    if operations.isEmpty then Array.empty else addAll(operations)

  private def addAll(operations: java.util.List[Translog.Operation]): Array[Translog.Location] =
    val encoded = Array.tabulate(operations.size): i =>
      val operation = operations.get(i)
      val bytes = TranslogRecords.encode(OpRecord(operation))
      Encoded(operation, bytes, TranslogRecords.split(bytes, logOptions.maxRecordBytes))
    val term = config.getPrimaryTermSupplier.getAsLong
    encoded.foreach: e =>
      if e.operation.primaryTerm > term then
        throw new IllegalArgumentException(
          s"Operation term is newer than the current term; current term[$term], operation term[${e.operation}]")
    val held = context.readLock.acquire()
    try
      ensureOpen()
      val positions = state.synchronized:
        val index = loaded()
        encoded.map(addLocked(index, _))
      encoded.indices.map(i => TranslogRecords.location(positions(i), encoded(i).size)).toArray
    finally held.close()

  /** Under `state`: enqueues `e`'s records, contiguous, and records the operation; gives its first position */
  private def addLocked(index: OpIndex, e: Encoded): LogPosition =
    val (p, last, logged) = enqueueAll(e.records)
    index.add(p, e.operation.seqNo, e.operation.primaryTerm, e.size, last = last)
    remember(p, e.bytes)
    pending.add(Pending(last, Some(e.operation.seqNo), None))
    lastOp = Some(last)
    lastWrite = new Translog.Location(last.segment, last.offset.toLong, Int.MaxValue)
    lastEnqueued = afterDurable(last, logged)
    p

  /** Under `state`: joins `bytes` to the log's batches. Any failure breaks: the records are within the size limit */
  private def enqueue(bytes: Array[Byte]): (LogPosition, Future[Unit]) =
    val (p, _, logged) = enqueueAll(Seq(bytes))
    (p, logged)

  /** Under `state`: enqueues `records`, contiguous, one call each; gives the first and last positions and the last
    * one's durable future, which, as batches commit in order, completes once all of them are durable
    */
  private def enqueueAll(records: Seq[Array[Byte]]): (LogPosition, LogPosition, Future[Unit]) =
    try
      val enqueued = records.map(r => log.enqueue(Seq(r)))
      (enqueued.head._1.head, enqueued.last._1.head, enqueued.last._2)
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
      // Only ever raised: a trim's re-appended copy carries the newest value known, but a record in flight may still
      // land after a newer one is processed
      record.globalCheckpoint.foreach(gcp => lastSyncedGlobalCheckpoint = math.max(lastSyncedGlobalCheckpoint, gcp))
      record.seqNo.foreach(seqNo => context.persistedSequenceNumberConsumer.accept(seqNo))
    state.synchronized:
      durableThrough = Some(maxOf(durableThrough, p))
      durable.filter(_.globalCheckpoint.isDefined).lastOption.foreach: r =>
        syncedThrough = Some(maxOf(syncedThrough, r.position))
      if openSync.exists((q, _, _) => Ordering[LogPosition].lteq(q, p)) then openSync = None

  // --- syncing

  /** As `InternalTranslogManager.ensureTranslogSynced`. On a translog that broke or was closed, what counts is whether
    * the write is durable, never how the translog ended: `IndexShard` takes `AlreadyClosedException` for "everything
    * was synced as it closed", and acknowledges the writes waiting, but `close` here syncs nothing. So a write gets no
    * such exception: it waits for its batch if that is in flight, then succeeds if it is durable, or fails with an
    * `IOException`
    */
  override def ensureTranslogSynced(locations: Stream[Translog.Location]): Boolean =
    val target = locations.reduce((a, b) => if a.compareTo(b) >= 0 then a else b)
    if target.isEmpty then
      false
    else
      val p = TranslogRecords.position(target.get)
      val synced =
        try syncThrough(p)
        catch
          case e: AlreadyClosedException =>
            awaitDurableAfterEnd(p, e)
            false
      // Outside `syncing`, as in syncTranslog and InternalTranslogManager: the listener (which trims) runs without a
      // sync permit, and its failure reaches the caller without failing the engine
      if synced then listener.onAfterTranslogSync()
      synced

  /** Returns once a durable global-checkpoint record follows `p`. True if this call synced */
  private def syncThrough(p: LogPosition): Boolean =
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
      waitFor.isDefined

  /** Returns if the record at `p` is durable, though the translog has ended with `end`, else throws an `IOException`.
    * Batches in flight when a translog is closed complete or fail on their own, so this waits for them first
    */
  private def awaitDurableAfterEnd(p: LogPosition, end: AlreadyClosedException): Unit =
    def durable = state.synchronized(durableThrough.exists(Ordering[LogPosition].gteq(_, p)))
    if !durable && tragic == null then
      try Await.ready(state.synchronized(lastEnqueued), waitLimit)
      catch case _: TimeoutException => ()
    if !durable then
      throw new IOException(s"The translog of $shardId ended before location $p was known to be durable",
        Option(tragic).getOrElse(end))

  override def syncTranslog(): Unit =
    ensureOpen()
    syncing("translog sync failed")(syncAll())
    listener.onAfterTranslogSync()

  /** Makes every operation added and the current global checkpoint durable, unless they already are */
  private def syncAll(): Unit =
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

  /** Waits for the syncs in progress to finish, and pauses none after it: `IndexShard.relocated` drains syncs, then a
    * shared-store primary flushes before the hand-off, and the flush's roll syncs, on the same thread. Pausing syncs
    * until the drain is released (as `RemoteFsTranslog`'s skips them, so a relocation source stops uploading) would
    * hang that flush. Nothing needs the pause: once the source releases `write.lock`, its translog can no longer append
    * (lucene-aspen's fence), as a local translog, whose drain does nothing, needs none either
    */
  override def drainSync(): Releasable =
    syncGate.acquireUninterruptibly(SyncPermits)
    syncGate.release(SyncPermits)
    () => ()

  /** Waits for `f`, for as long as the log's own blocking calls. A timeout breaks the translog if `breaks` */
  private def await(f: Future[Unit], what: String, breaks: Boolean = true): Unit =
    try Await.result(f, waitLimit)
    catch
      case e: TimeoutException =>
        val timedOut = new IOException(s"Timed out after $waitLimit $what", e)
        throw (if breaks then broken(timedOut) else timedOut)

  /** Runs `body` as `InternalTranslogManager` runs its translog calls: a failure goes to the event listener (which
    * fails the engine) and is rethrown, wrapped in a `TranslogException` saying `message` unless the translog is closed
    */
  private def failing[T](reason: String, message: String)(body: => T): T =
    try body
    catch
      case e: AlreadyClosedException =>
        listener.onFailure(reason, e)
        throw e
      case e: Exception =>
        try listener.onFailure(reason, e)
        catch case inner: Exception => e.addSuppressed(inner)
        throw new TranslogException(shardId, message, e)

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
      readRetained(p)
    bytes.map(TranslogRecords.decode) match
      case Some(OpRecord(op)) => op
      case _ => null

  /** The record at `p`, its chunks put together, unless the log was trimmed past it. A trim racing the read makes it
    * fail: if `p` is then before the start, it is gone (as a trimmed location is, for a realtime get to fall back to
    * Lucene), else the failure stands
    */
  private def readRetained(p: LogPosition): Option[Array[Byte]] =
    def trimmed = Ordering[LogPosition].lt(p, log.start)
    if trimmed then
      None
    else
      try Some(readWhole(p))
      catch case e: IOException if trimmed => None

  /** The record at `p`, its chunks put together */
  private def readWhole(p: LogPosition): Array[Byte] =
    val cursor = log.read(p)
    try
      val assembler = ChunkAssembler(source)
      cursor.flatMap((q, bytes) => assembler.offer(q, bytes)).nextOption().filter(_.first == p).map(_.bytes)
        .getOrElse(throw new IOException(s"No whole record at position $p of the translog of $shardId"))
    finally cursor.close()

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
    state.synchronized(loaded().stats(safeCommit))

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

  /** As `InternalTranslogManager`'s, where `Translog.rollGeneration` syncs first: syncs, without telling the event
    * listener (so the flush that calls this commits with a fresh last synced global checkpoint), then trims
    */
  override def rollTranslogGeneration(): Unit =
    val held = context.readLock.acquire()
    try
      failing("translog roll generation failed", "failed to roll translog"):
        ensureOpen()
        syncGate.acquire()
        try syncAll()
        finally syncGate.release()
        trimUnreferencedReaders()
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
      failing("translog operations trimming failed", "failed to trim translog operations"):
        ensureOpen()
        val term = config.getPrimaryTermSupplier.getAsLong
        if term < belowTerm then
          throw new IllegalArgumentException("Trimming the translog can only be done for terms lower than the " +
            s"current one. Trim requested for term [ $belowTerm ] , current is [ $term ]")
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
    finally held.close()

  /** A snapshot of the winning operations of sequence numbers `from` to `to`, registered while open. Fails as
    * `Translog.newSnapshot` does, but at once, when `requiredFullRange` and a sequence number in range is missing
    */
  private def newSnapshot(from: Long, to: Long, requiredFullRange: Boolean): Snapshot =
    // Assertions, as in Translog.newSnapshot: the callers' arguments, never input read from the log
    assert(from <= to, s"from_seq_no [$from] > to_seq_no [$to]")
    assert(from >= 0, s"from_seq_no must be non-negative [$from]")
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
    private val assembler = ChunkAssembler(source)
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
          // A chunk set before the wanted position is a loser's: it is checked but not put together
          assembler.offer(p, bytes, Ordering[LogPosition].gteq(_, wanted)).foreach: whole =>
            if whole.first == wanted then
              whole.record match
                case OpRecord(op) => found = op
                case other => throw new IOException(s"Expected an operation at $p of the translog of $shardId: $other")
            else if Ordering[LogPosition].gt(whole.first, wanted) then
              throw new IOException(s"Position $wanted of the translog of $shardId is gone")
        nextIndex += 1
        if nextIndex == winners.positions.size then closeCursor()
        found

    override def close(): Unit =
      if closedOnce.compareAndSet(false, true) then
        try closeCursor()
        finally state.synchronized(openSnapshots.remove(this))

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

  // --- retention: by the safe commit's local checkpoint and `setMinSeqNoToKeep`; not by size or age

  override def trimUnreferencedTranslogFiles(): Unit =
    val held = context.readLock.acquire()
    try
      failing("translog trimming unreferenced translog failed", "failed to trim unreferenced translog translog"):
        ensureOpen()
        trimUnreferencedReaders()
    finally held.close()

  /** Trims the log by the deletion policy, as the class describes; does nothing once the translog is closed */
  override def trimUnreferencedReaders(): Unit =
    if tragic == null && !closed then
      val safeCommit = context.deletionPolicy.getLocalCheckpointOfSafeCommit
      val planned = state.synchronized:
        val keepAbove = minSeqNoToKeep.fold(safeCommit)(s => math.min(safeCommit, s - 1))
        if trimmedAbove.contains(keepAbove) then None else planTrim(keepAbove)
      planned.foreach: plan =>
        plan.checkpointed.foreach(f => await(f, "a global-checkpoint record before a trim"))
        await(log.trimBefore(plan.target), s"trimming the translog before ${plan.target}", breaks = false)
        if !plan.heldBack then state.synchronized { trimmedAbove = Some(plan.keepAbove) }

  /** Under `state`: where to trim to keep the operations above `keepAbove`. Drops what goes from the `OpIndex` and the
    * read window. If the trim passes the last durable global-checkpoint record, the trim waits first for one after the
    * target: the record in flight, if any, else a re-appended copy. `None` if nothing goes
    */
  private def planTrim(keepAbove: Long): Option[Trim] =
    val index = loaded()
    val end = log.end
    // Capped by the end, the position after the last durable record: a trim never passes records still in flight. The
    // end may fall between the batches of an operation's chunks, hence `outsideOps`. A capped trim still records
    // `keepAbove` in `trimmedAbove`, so later calls with the same value skip, though records then in flight at or below
    // it, now durable, could go too. That only keeps more than retention needs, never less, and only until `keepAbove`
    // next moves (with a new safe commit or `setMinSeqNoToKeep`), when the trim after it takes them
    val wanted = index.outsideOps(index.firstPositionAbove(keepAbove).fold(end)(Ordering[LogPosition].min(_, end)))
    val oldestSnapshot = openSnapshots.valuesIterator.minOption
    val heldBack = oldestSnapshot.exists(Ordering[LogPosition].lt(_, wanted))
    val target = if heldBack then oldestSnapshot.get else wanted
    if Ordering[LogPosition].lteq(target, log.start) then
      if !heldBack then trimmedAbove = Some(keepAbove)
      None
    else
      index.trimmedBefore(target)
      val gone = window.headMap(target)
      gone.values.forEach(bytes => windowBytes -= bytes.length)
      gone.clear()
      // The trim may commit before a batch in flight: unless a durable global-checkpoint record stays, it waits for
      // the one in flight after the target, or re-appends one
      val checkpointed =
        if syncedThrough.exists(Ordering[LogPosition].gteq(_, target)) then
          None
        else
          val inFlight = openSync.collect { case (q, _, f) if Ordering[LogPosition].gteq(q, target) => f }
          // The newest value known: a sync record before the target may be durable and not yet processed
          val newest = openSync.fold(lastSyncedGlobalCheckpoint)((_, gcp, _) => math.max(gcp, lastSyncedGlobalCheckpoint))
          Some(inFlight.getOrElse(enqueueSync(newest)))
      Some(Trim(target, keepAbove, heldBack, checkpointed))

  /** As `RemoteFsTranslog`'s: the operations from `seqNo` on are kept, and the value never goes backwards */
  override def setMinSeqNoToKeep(seqNo: Long): Unit = state.synchronized:
    minSeqNoToKeep.filter(seqNo < _).foreach: current =>
      throw new IllegalArgumentException(
        s"$shardId min seq number required can't go backwards: current [$current] new [$seqNo]")
    minSeqNoToKeep = Some(seqNo)

  /** Nothing to do in Aspen: the index's store owns the log */
  override def onDelete(): Unit = ()

  /** Crash-only: nothing is released, and batches in flight complete or fail on their own */
  override def close(): Unit = closed = true

  // --- state

  /** Under `state`: the `OpIndex`, loaded by scanning the retained log on first use. The scan also finds the newest
    * global-checkpoint record, newer than the one read at construction if a fenced writer appended one in between. A
    * chunk set cut short by a broken writer is dropped (`ChunkAssembler`)
    */
  private def loaded(): OpIndex =
    if opIndex == null then
      val index = new OpIndex
      val cursor = log.read(log.start)
      val found =
        try OpIndex.load(index, cursor, source)
        finally cursor.close()
      found.newestCheckpoint.foreach: (p, gcp) =>
        if syncedThrough.forall(Ordering[LogPosition].lt(_, p)) then
          syncedThrough = Some(p)
          lastSyncedGlobalCheckpoint = gcp
      found.lastRecord.foreach(p => durableThrough = Some(maxOf(durableThrough, p)))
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

  /** An operation to add: its `OpRecord` encoding `bytes`, and the `records` holding it (itself, or its chunks) */
  private final case class Encoded(operation: Translog.Operation, bytes: Array[Byte], records: Seq[Array[Byte]]):
    val size: Int = records.iterator.map(_.length).sum

  /** A record enqueued and not yet processed as durable: an operation's `seqNo`, a global checkpoint, or neither (a
    * trim marker)
    */
  private final case class Pending(position: LogPosition, seqNo: Option[Long], globalCheckpoint: Option[Long])

  /** A trim to `target`, keeping the operations above `keepAbove` unless `heldBack` by a snapshot, once
    * `checkpointed`, a global-checkpoint record after the target (in flight or re-appended), is durable
    */
  private final case class Trim(target: LogPosition, keepAbove: Long, heldBack: Boolean,
                                checkpointed: Option[Future[Unit]])

  /** The first sequence number from `from` to `to` that `seqNos` (in order, all in range) lacks */
  private def firstMissing(seqNos: IndexedSeq[Long], from: Long, to: Long): Option[Long] =
    val gap = seqNos.indices.find(i => seqNos(i) != from + i)
    gap match
      case Some(i) => Some(from + i)
      case None => Option.when(from + seqNos.size <= to)(from + seqNos.size)

  private def maxOf(current: Option[LogPosition], p: LogPosition): LogPosition =
    current.fold(p)(Ordering[LogPosition].max(_, p))
