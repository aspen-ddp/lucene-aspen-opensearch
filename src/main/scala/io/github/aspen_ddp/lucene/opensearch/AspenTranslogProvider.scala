package io.github.aspen_ddp.lucene.opensearch

import io.github.aspen_ddp.lucene.{AspenDirectory, AspenLog, AspenLogReader, LogOptions, LogPosition}
import org.apache.lucene.store.FilterDirectory
import org.opensearch.common.UUIDs
import org.opensearch.core.index.shard.ShardId
import org.opensearch.index.store.Store
import org.opensearch.index.translog.{ShardTranslogContext, TranslogCorruptedException, TranslogManager,
  TranslogManagerContext, TranslogProvider}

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
    * whose id was given and is already stored also starts empty. A crashed writer's live lease on the lock fails
    * `LockObtainFailedException` at once
    */
  override def createNewHistory(shard: ShardTranslogContext, initialGlobalCheckpoint: Long, primaryTerm: Long,
                                translogUUID: String): String =
    val dir = aspenDirectoryOf(shard.store)
    val uuid = Option(translogUUID).getOrElse(UUIDs.randomBase64UUID())
    val lock = dir.obtainLock(AspenDirectory.WriteLock)
    try
      val log = new AspenLog(dir, LogName, uuid, logOptions)
      val record = TranslogRecords.encode(GlobalCheckpointRecord(initialGlobalCheckpoint, primaryTerm))
      val position = await(dir, log.append(record), s"appending the first record of translog history $uuid")
      await(dir, log.trimBefore(position), s"trimming translog history $uuid")
    finally lock.close()
    uuid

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
    val reader = AspenLogReader.open(dir, LogName).getOrElse:
      throw new TranslogCorruptedException(source, s"the shard has no log $LogName")
    if reader.historyId != translogUUID then
      throw new TranslogCorruptedException(source,
        s"the log holds translog history ${reader.historyId}, not $translogUUID")
    newestGlobalCheckpoint(reader).getOrElse:
      throw new TranslogCorruptedException(source,
        s"history $translogUUID holds no global checkpoint record in [${reader.start}, ${reader.end})")

  /** Reads the tail segment by segment, from the last back to the start's, stopping at the first segment in which a
    * record starts and whose records (up to where the later segment's were read from) hold a global-checkpoint record
    */
  private def newestGlobalCheckpoint(reader: AspenLogReader): Option[Long] =
    def lastIn(from: LogPosition, until: LogPosition): Option[Long] =
      val cursor = reader.read(from)
      try
        cursor
          .takeWhile((position, _) => Ordering[LogPosition].lt(position, until))
          .map((_, bytes) => TranslogRecords.decode(bytes))
          .collect { case GlobalCheckpointRecord(globalCheckpoint, _) => globalCheckpoint }
          .foldLeft(Option.empty[Long])((_, gcp) => Some(gcp))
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
