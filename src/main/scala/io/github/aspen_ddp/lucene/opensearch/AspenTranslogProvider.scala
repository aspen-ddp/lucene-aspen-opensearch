package io.github.aspen_ddp.lucene.opensearch

import io.github.aspen_ddp.lucene.{AspenDirectory, AspenLog, AspenLogReader, LogOptions, LogPosition}
import org.apache.lucene.store.{FilterDirectory, LockObtainFailedException}
import org.opensearch.common.UUIDs
import org.opensearch.core.index.shard.ShardId
import org.opensearch.index.store.Store
import org.opensearch.index.engine.EngineConfig
import org.opensearch.index.translog.{ShardTranslogContext, TranslogCorruptedException, TranslogDeletionPolicy,
  TranslogManager, TranslogManagerContext, TranslogProvider, TranslogStats}

import java.io.IOException
import java.util.concurrent.TimeoutException
import scala.annotation.tailrec
import scala.concurrent.{Await, Future}

/** The translog of an `index.aspen.enabled` shard: one `AspenLog` named `translog` in the shard's `AspenDirectory`,
  * whose history id is the translog UUID. It keeps no local files: the `TranslogConfig`'s path is never touched. See
  * "`AspenTranslogProvider`" in docs/superpowers/specs/2026-12-13-translog-provider-design.md
  *
  * @param logOptions      batching and limits of the translog's `AspenLog`
  * @param readWindowBytes how many bytes of the most recent operations the manager keeps for reads by location
  */
final class AspenTranslogProvider(logOptions: LogOptions = LogOptions(), readWindowBytes: Long = 16L * 1024 * 1024)
    extends TranslogProvider:
  import AspenTranslogProvider.*

  override def newTranslogManager(context: TranslogManagerContext): TranslogManager =
    new AspenTranslogManager(aspenDirectoryOf(context.engineConfig.getStore), context, logOptions, readWindowBytes)

  /** See `AspenTranslogProvider.lastSyncedGlobalCheckpoint` */
  override def readLastSyncedGlobalCheckpoint(shard: ShardTranslogContext, translogUUID: String): Long =
    lastSyncedGlobalCheckpoint(aspenDirectoryOf(shard.store), translogUUID, source(shard.shardId))

  /** Under `write.lock`, which no engine holds at any call site: opens the log under the new history id (starting a new
    * history if it holds another), appends a global-checkpoint record and trims everything before it, so a history
    * whose id was given and is already stored also starts empty. The directory's lock token is set to `primaryTerm`
    * first: a lock last taken at a higher term fails `LockSuperseded` at once, a lower one is taken at once, and at an
    * equal term a crashed writer's live lease on the lock is waited out for up to the directory's `lockWait`, then
    * fails `LockObtainFailedException`, as does a directory that refuses the token (one below its own)
    */
  override def createNewHistory(shard: ShardTranslogContext, initialGlobalCheckpoint: Long, primaryTerm: Long,
                                translogUUID: String): String =
    val dir = aspenDirectoryOf(shard.store)
    val uuid = Option(translogUUID).getOrElse(UUIDs.randomBase64UUID())
    try dir.setLockToken(primaryTerm)
    catch
      case e: IllegalArgumentException =>
        throw new LockObtainFailedException(s"cannot set the lock token to primary term $primaryTerm", e)
    val lock = dir.obtainLock(AspenDirectory.WriteLock)
    try
      val log = new AspenLog(dir, LogName, uuid, logOptions)
      val record = TranslogRecords.encode(GlobalCheckpointRecord(initialGlobalCheckpoint, primaryTerm))
      val position = await(dir, log.append(record), s"appending the first record of translog history $uuid")
      await(dir, log.trimBefore(position), s"trimming translog history $uuid")
    finally lock.close()
    uuid

  /** For a read-only or closed shard's engine: the stats of the log's history `translogUUID`, read through the
    * read-only view (no `write.lock` needed), as `AspenTranslogManager` counts them. A missing log or another history
    * fails `TranslogCorruptedException`
    */
  override def readTranslogStats(engineConfig: EngineConfig, translogUUID: String,
                                 deletionPolicy: TranslogDeletionPolicy): TranslogStats =
    val dir = aspenDirectoryOf(engineConfig.getStore)
    val reader = openReader(dir, translogUUID, source(engineConfig.getShardId))
    val index = new OpIndex
    val cursor = reader.read(reader.start)
    try OpIndex.load(index, cursor, source(engineConfig.getShardId))
    finally cursor.close()
    index.stats(deletionPolicy.getLocalCheckpointOfSafeCommit)

  /** For a closed shard's `NoOpEngine`, which holds `write.lock`: binds the log of history `translogUUID` (checked
    * first through the read-only view, so a mismatch fails `TranslogCorruptedException` rather than starting a new
    * history) and trims it before the first operation above the safe commit's local checkpoint, or to its end, as
    * `AspenTranslogManager` trims. A global-checkpoint record re-appended first, with the last synced value, keeps one
    * after the trim for `readLastSyncedGlobalCheckpoint`. Returns the stats after the trim
    */
  override def trimUnreferencedTranslog(engineConfig: EngineConfig, translogUUID: String,
                                        deletionPolicy: TranslogDeletionPolicy): TranslogStats =
    val dir = aspenDirectoryOf(engineConfig.getStore)
    val src = source(engineConfig.getShardId)
    val globalCheckpoint = lastSyncedGlobalCheckpoint(dir, translogUUID, src)
    val log = new AspenLog(dir, LogName, translogUUID, logOptions)
    val index = new OpIndex
    val cursor = log.read(log.start)
    val found =
      try OpIndex.load(index, cursor, src)
      finally cursor.close()
    val safeCommit = deletionPolicy.getLocalCheckpointOfSafeCommit
    val end = log.end
    val target = index.outsideOps(index.firstPositionAbove(safeCommit).fold(end)(Ordering[LogPosition].min(_, end)))
    if Ordering[LogPosition].gt(target, log.start) then
      if !found.newestCheckpoint.exists((p, _) => Ordering[LogPosition].gteq(p, target)) then
        val record = TranslogRecords.encode(
          GlobalCheckpointRecord(globalCheckpoint, engineConfig.getPrimaryTermSupplier.getAsLong))
        await(dir, log.append(record), s"appending a global checkpoint record to translog history $translogUUID")
      await(dir, log.trimBefore(target), s"trimming translog history $translogUUID")
      index.trimmedBefore(target)
    index.stats(safeCommit)

object AspenTranslogProvider:
  /** The name of the shard's translog log */
  val LogName = "translog"

  /** The `AspenDirectory` under the store's wrappers. `IllegalStateException` if the store is not over one */
  def aspenDirectoryOf(store: Store): AspenDirectory =
    FilterDirectory.unwrap(store.directory()) match
      case dir: AspenDirectory => dir
      case other =>
        throw new IllegalStateException(s"The store of shard ${store.shardId} is over ${other.getClass.getName}, " +
          "not an AspenDirectory: the Aspen translog is for index.aspen.enabled indices, whose store is in Aspen")

  /** The source named by the translog's `TranslogCorruptedException`s */
  def source(shardId: ShardId): String = s"aspen log $LogName of ${shardId.getIndexName}"

  /** The newest global-checkpoint record of the log's history `translogUUID` in `dir`. A missing log, another history
    * or no global-checkpoint record fails `TranslogCorruptedException`: `createNewHistory` always leaves one, so its
    * absence means the commit and the log disagree
    */
  def lastSyncedGlobalCheckpoint(dir: AspenDirectory, translogUUID: String, source: String): Long =
    val reader = openReader(dir, translogUUID, source)
    newestGlobalCheckpoint(reader, source).getOrElse:
      throw new TranslogCorruptedException(source,
        s"history $translogUUID holds no global checkpoint record in [${reader.start}, ${reader.end})")

  /** The read-only view of the log, which must hold history `translogUUID`, else `TranslogCorruptedException` */
  private def openReader(dir: AspenDirectory, translogUUID: String, source: String): AspenLogReader =
    val reader = AspenLogReader.open(dir, LogName).getOrElse:
      throw new TranslogCorruptedException(source, s"the shard has no log $LogName")
    if reader.historyId != translogUUID then
      throw new TranslogCorruptedException(source,
        s"the log holds translog history ${reader.historyId}, not $translogUUID")
    reader

  /** Reads the tail segment by segment, from the last back to the start's, stopping at the first segment in which a
    * record starts and whose records (up to where the later segment's were read from) hold a global-checkpoint record.
    * Only global-checkpoint records are decoded: the others, ops and chunks (a segment's first record may be a chunk in
    * the middle of its set), are told apart by their type byte and skipped. A record of another format version or of
    * an unknown type (or too short to have a header) fails `TranslogCorruptedException` naming `source`, where
    * decoding it would have failed too
    */
  private def newestGlobalCheckpoint(reader: AspenLogReader, source: String): Option[Long] =
    def lastIn(from: LogPosition, until: LogPosition): Option[Long] =
      val cursor = reader.read(from)
      try
        cursor
          .takeWhile((position, _) => Ordering[LogPosition].lt(position, until))
          .tapEach: (position, bytes) =>
            if !TranslogRecords.isKnownRecord(bytes) then
              throw new TranslogCorruptedException(source, s"the record at $position is not a translog record of " +
                s"format ${TranslogRecords.FormatVersion}")
          .collect { case (_, bytes) if TranslogRecords.isGlobalCheckpoint(bytes) => bytes }
          .foldLeft(Option.empty[Array[Byte]])((_, bytes) => Some(bytes))
          .map(TranslogRecords.decode)
          .collect { case GlobalCheckpointRecord(globalCheckpoint, _) => globalCheckpoint }
      finally cursor.close()

    @tailrec def search(segment: Long, until: LogPosition): Option[Long] =
      if segment < reader.start.segment then
        None
      else
        reader.firstRecordIn(segment) match
          case None => search(segment - 1, until)
          case Some(from) =>
            lastIn(from, until) match
              case found @ Some(_) => found
              case None => search(segment - 1, from)

    search(reader.end.segment, reader.end)

  /** Waits for a log call for as long as the log's own blocking calls do, failing `IOException` */
  private def await[T](dir: AspenDirectory, f: Future[T], what: String): T =
    val limit = dir.options.ioTimeout * 4
    try Await.result(f, limit)
    catch
      case e: TimeoutException => throw new IOException(s"Timed out after $limit $what", e)
