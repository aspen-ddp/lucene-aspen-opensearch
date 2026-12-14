package io.github.aspen_ddp.lucene.opensearch

import io.github.aspen_ddp.lucene.AspenNrtReaderManager
import org.apache.lucene.index.{DirectoryReader, FilterDirectoryReader, IndexCommit, SegmentInfos,
  SoftDeletesDirectoryReaderWrapper}
import org.apache.lucene.search.ReferenceManager
import org.apache.lucene.search.suggest.document.CompletionTerms
import org.apache.lucene.store.AlreadyClosedException
import org.opensearch.common.FieldMemoryStats
import org.opensearch.common.concurrent.GatedCloseable
import org.opensearch.common.lucene.Lucene
import org.opensearch.common.lucene.index.OpenSearchDirectoryReader
import org.opensearch.common.regex.Regex
import org.opensearch.common.util.io.IOUtils
import org.opensearch.core.index.shard.ShardId
import org.opensearch.index.engine.{Engine, EngineConfig, EngineCreationFailureException, EngineException,
  SafeCommitInfo, Segment}
import org.opensearch.index.seqno.{LocalCheckpointTracker, SeqNoStats}
import org.opensearch.index.translog.{NoOpTranslogManager, ShardTranslogContext, Translog, TranslogManager,
  TranslogStats}
import org.opensearch.search.suggest.completion.CompletionStats

import java.io.Closeable
import java.util.concurrent.CountDownLatch
import java.util.concurrent.atomic.AtomicLong
import java.util.function.BiFunction
import scala.jdk.CollectionConverters.*
import scala.util.control.NonFatal

/** The engine of a read-only replica of an Aspen index (`EngineConfig.isReadOnlyReplica`): it reads the primary's index
  * in place through an `AspenNrtReaderManager` on the shard's own `AspenDirectory`, showing the newer of the primary's
  * latest published NRT checkpoint and its newest commit. It never writes to the index nor takes `write.lock`, and
  * receives no operations: the primary's translog in Aspen is the replica's too.
  *
  * Readers are wrapped as `ReadOnlyEngine` wraps them (soft deletes applied, then `OpenSearchDirectoryReader`), by a
  * `ReferenceManager` over the Aspen manager that both searcher scopes use, and on which the config's internal refresh
  * listeners are wired, as `NRTReplicationEngine` wires them. `refresh` refreshes it blocking (the fork's forced sync of
  * a shared-store recovery target calls it), `maybeRefresh` without blocking, and `refreshNeeded` is always true, so
  * the scheduled refresh polls Aspen. Each new reader fast-forwards the processed local checkpoint to the local
  * checkpoint in its user data (`CheckpointUserData`); the persisted checkpoint is the processed one, the data being
  * durable in Aspen. The last synced global checkpoint is read from the translog through the provider's read-only
  * view at open and after each refresh. A failing refresh, or read of the global checkpoint, is logged at warn and
  * keeps what was shown: Aspen being unreachable never fails the engine.
  *
  * Closing closes the reader manager only. Nothing depends on it: the readers' open files are registered under the
  * directory's lease, which expires on its own
  */
final class AspenReplicaEngine(config: EngineConfig) extends Engine(config):
  import AspenReplicaEngine.*

  private val translogContext = new ShardTranslogContext(config.getShardId, config.getIndexSettings,
    config.getTranslogConfig, store)

  /** The global checkpoint last read from the translog */
  private val lastSyncedGlobalCheckpoint = new AtomicLong()

  /** How many times the shown reader changed: `maybeRefresh` reports whether it did */
  private val generation = new AtomicLong()

  /** The newest commit, read at open and whenever the shown reader changes */
  @volatile private var lastCommitted: SegmentInfos = scala.compiletime.uninitialized

  // Set once by the constructor; volatile so other threads see them, as final fields would be seen
  @volatile private var tracker: LocalCheckpointTracker = scala.compiletime.uninitialized
  @volatile private var readerManager: ReplicaReaderManager = scala.compiletime.uninitialized
  @volatile private var noOpTranslogManager: TranslogManager = scala.compiletime.uninitialized

  store.incRef()
  private var aspenManager: AspenNrtReaderManager = null
  try
    lastCommitted = store.readLastCommittedSegmentsInfo()
    aspenManager = new AspenNrtReaderManager(AspenTranslogProvider.aspenDirectoryOf(store))
    readerManager = new ReplicaReaderManager(aspenManager, config.getShardId, warm)
    val shown = CheckpointUserData.decode(withReader(r => AspenNrtReaderManager.segmentInfos(r).getUserData))
    tracker = new LocalCheckpointTracker(shown.maxSeqNo, shown.localCheckpoint)
    lastSyncedGlobalCheckpoint.set(readGlobalCheckpoint())
    noOpTranslogManager = new NoOpTranslogManager(shardId, readLock, () => ensureOpen(), new TranslogStats(),
      Translog.EMPTY_TRANSLOG_SNAPSHOT)
    // Before the config's listeners, so they see the checkpoint of the reader they are told of
    readerManager.addListener(new ReferenceManager.RefreshListener:
      override def beforeRefresh(): Unit = ()
      override def afterRefresh(didRefresh: Boolean): Unit = if didRefresh then shownChanged()
    )
    config.getInternalRefreshListener.forEach(l => readerManager.addListener(l))
  catch
    case NonFatal(e) =>
      IOUtils.closeWhileHandlingException(Option(readerManager).orNull, aspenManager)
      store.decRef()
      throw new EngineCreationFailureException(shardId, "failed to open the read-only replica engine", e)

  override def isReadOnlyReplica: Boolean = true

  /** Runs `body` on the shown reader */
  private def withReader[T](body: DirectoryReader => T): T =
    val reader = readerManager.acquire()
    try body(reader)
    finally readerManager.release(reader)

  /** Warms a new reader before it is shown, as `InternalEngine` warms its external readers */
  private def warm(reader: OpenSearchDirectoryReader): Unit =
    try config.getWarmer.warm(reader)
    catch
      case NonFatal(e) =>
        if !isClosed.get then logger.warn(s"Warming a new reader of ${shardId} failed", e)

  /** The shown reader changed: fast-forwards the processed checkpoint and re-reads the newest commit */
  private def shownChanged(): Unit =
    generation.incrementAndGet()
    try
      val shown = CheckpointUserData.decode(withReader(r => AspenNrtReaderManager.segmentInfos(r).getUserData))
      tracker.advanceMaxSeqNo(shown.maxSeqNo)
      tracker.fastForwardProcessedSeqNo(shown.localCheckpoint)
      lastCommitted = store.readLastCommittedSegmentsInfo()
    catch
      case NonFatal(e) =>
        if !isClosed.get then logger.warn(s"Reading the state of the new reader of ${shardId} failed", e)

  /** The newest global checkpoint in the translog history of the shown point */
  private def readGlobalCheckpoint(): Long =
    val translogUUID = withReader(r => AspenNrtReaderManager.segmentInfos(r).getUserData.get(Translog.TRANSLOG_UUID_KEY))
    if translogUUID == null then
      throw new IllegalStateException(s"The index of ${shardId} names no translog history")
    config.getTranslogProvider.readLastSyncedGlobalCheckpoint(translogContext, translogUUID)

  /** Reads the global checkpoint again after a refresh, keeping the previous value if the read fails */
  private def updateGlobalCheckpoint(): Unit =
    try lastSyncedGlobalCheckpoint.set(readGlobalCheckpoint())
    catch
      case NonFatal(e) =>
        if !isClosed.get then
          logger.warn(s"Reading the global checkpoint of ${shardId} failed; keeping ${lastSyncedGlobalCheckpoint.get}",
            e)

  /** Runs a refresh of the reader manager under the read lock (a close waits), then reads the global checkpoint. A
    * failure is logged and keeps the shown reader, unless the engine is closed
    */
  private def refreshing(source: String)(refresh: ReplicaReaderManager => Unit): Unit =
    val lock = readLock.acquire()
    try
      ensureOpen()
      try refresh(readerManager)
      catch
        case e: AlreadyClosedException if isClosed.get => throw e
        case NonFatal(e) =>
          logger.warn(s"Refreshing ${shardId} ($source) failed; the current reader stays", e)
      updateGlobalCheckpoint()
    finally lock.close()

  override def refresh(source: String): Unit = refreshing(source)(_.maybeRefreshBlocking())

  override def maybeRefresh(source: String): Boolean =
    val before = generation.get
    refreshing(source)(_.maybeRefresh(): Unit)
    generation.get != before

  override def refreshNeeded(): Boolean = true

  override protected def getReferenceManager(scope: Engine.SearcherScope): ReferenceManager[OpenSearchDirectoryReader] =
    readerManager

  override def get(get: Engine.Get,
                   searcherFactory: BiFunction[String, Engine.SearcherScope, Engine.Searcher]): Engine.GetResult =
    getFromSearcher(get, searcherFactory, Engine.SearcherScope.EXTERNAL)

  override def translogManager(): TranslogManager = noOpTranslogManager

  override protected def getLastCommittedSegmentInfos: SegmentInfos = lastCommitted

  override protected def getLatestSegmentInfos: SegmentInfos = withReader(AspenNrtReaderManager.segmentInfos)

  override def getHistoryUUID: String = lastCommitted.getUserData.get(Engine.HISTORY_UUID_KEY)

  override def getWritingBytes: Long = 0

  override def getIndexThrottleTimeInMillis: Long = 0

  override def isThrottled: Boolean = false

  override def index(index: Engine.Index): Engine.IndexResult = throw new UnsupportedOperationException(NoOperations)

  override def delete(delete: Engine.Delete): Engine.DeleteResult = throw new UnsupportedOperationException(NoOperations)

  override def noOp(noOp: Engine.NoOp): Engine.NoOpResult = throw new UnsupportedOperationException(NoOperations)

  override def acquireHistoryRetentionLock(): Closeable = () => ()

  override def newChangesSnapshot(source: String, fromSeqNo: Long, toSeqNo: Long, requiredFullRange: Boolean,
                                  accurateCount: Boolean): Translog.Snapshot = Translog.EMPTY_TRANSLOG_SNAPSHOT

  override def countNumberOfHistoryOperations(source: String, fromSeqNo: Long, toSeqNumber: Long): Int = 0

  override def hasCompleteOperationHistory(reason: String, startingSeqNo: Long): Boolean = false

  override def getMinRetainedSeqNo: Long = tracker.getProcessedCheckpoint

  override def getPersistedLocalCheckpoint: Long = tracker.getProcessedCheckpoint

  override def getProcessedLocalCheckpoint: Long = tracker.getProcessedCheckpoint

  override def getSeqNoStats(globalCheckpoint: Long): SeqNoStats =
    new SeqNoStats(tracker.getMaxSeqNo, tracker.getProcessedCheckpoint, globalCheckpoint)

  override def getLastSyncedGlobalCheckpoint: Long = lastSyncedGlobalCheckpoint.get

  override def getIndexBufferRAMBytesUsed: Long = 0

  /** Empty for now: `Engine.getSegmentInfo`, which every engine's `segments` uses, is package-private, and the fork
    * does not expose it yet
    */
  override def segments(verbose: Boolean): java.util.List[Segment] = java.util.List.of()

  override def writeIndexingBuffer(): Unit = ()

  override def shouldPeriodicallyFlush(): Boolean = false

  override def flush(force: Boolean, waitIfOngoing: Boolean): Unit = ()

  override def forceMerge(flush: Boolean, maxNumSegments: Int, onlyExpungeDeletes: Boolean, upgrade: Boolean,
                          upgradeOnlyAncientSegments: Boolean, forceMergeUUID: String): Unit = ()

  /** The newest commit, read now; nothing keeps its files but the primary's deletion policy */
  override def acquireLastIndexCommit(flushFirst: Boolean): GatedCloseable[IndexCommit] =
    store.incRef()
    try
      val commit = Lucene.getIndexCommit(store.readLastCommittedSegmentsInfo(), store.directory())
      new GatedCloseable[IndexCommit](commit, () => store.decRef())
    catch
      case NonFatal(e) =>
        store.decRef()
        throw new EngineException(shardId, "Unable to read the newest commit", e)

  override def acquireSafeIndexCommit(): GatedCloseable[IndexCommit] = acquireLastIndexCommit(false)

  override def getSafeCommitInfo: SafeCommitInfo =
    val committed = lastCommitted
    new SafeCommitInfo(CheckpointUserData.decode(committed.getUserData).localCheckpoint, committed.totalMaxDoc)

  override protected def closeNoLock(reason: String, closedLatch: CountDownLatch): Unit =
    if isClosed.compareAndSet(false, true) then
      try IOUtils.close(readerManager)
      catch case NonFatal(e) => logger.warn(s"Closing the reader manager of ${shardId} failed", e)
      finally
        try store.decRef()
        finally closedLatch.countDown()

  override def activateThrottling(): Unit = ()

  override def deactivateThrottling(): Unit = ()

  override def fillSeqNoGaps(primaryTerm: Long): Int = 0

  override def maybePruneDeletes(): Unit = ()

  override def updateMaxUnsafeAutoIdTimestamp(newTimestamp: Long): Unit = ()

  override def getMaxSeqNoOfUpdatesOrDeletes: Long = tracker.getMaxSeqNo

  override def advanceMaxSeqNoOfUpdatesOrDeletes(maxSeqNoOfUpdatesOnPrimary: Long): Unit = ()

  /** Computed on each call, as `CompletionStatsCache` (not public) computes it, without the cache */
  override def completionStats(fieldNamePatterns: String*): CompletionStats =
    val searcher = acquireSearcher("completion_stats")
    val fields =
      try
        val sizes = for
          leaf <- searcher.getIndexReader.leaves().asScala
          info <- leaf.reader().getFieldInfos.asScala
          size <- leaf.reader().terms(info.name) match
            case terms: CompletionTerms => Some(terms.suggester().ramBytesUsed())
            case _ => None
        yield info.name -> size
        sizes.groupMapReduce(_._1)(_._2)(_ + _)
      finally searcher.close()
    val filtered =
      if fieldNamePatterns.isEmpty then null
      else
        val matching = fields.filter((name, _) => Regex.simpleMatch(fieldNamePatterns.toArray, name))
        new FieldMemoryStats(matching.map((k, v) => k -> java.lang.Long.valueOf(v)).asJava)
    new CompletionStats.Builder().sizeInBytes(fields.values.sum).fieldMemoryStats(filtered).build()

object AspenReplicaEngine:
  val NoOperations: String = "a shared-store replica receives no operations"

  /** The readers OpenSearch searches: each reader of `inner`, its soft deletes applied, wrapped in an
    * `OpenSearchDirectoryReader`, as `ReadOnlyEngine` wraps its reader. A refresh refreshes `inner` and wraps its reader
    * if it changed, warming it with `warm` before it is shown. Each wrapper owns one reference to the reader of `inner`
    * it wraps, released when it closes. Closing closes `inner`
    */
  private final class ReplicaReaderManager(inner: AspenNrtReaderManager, shardId: ShardId,
                                           warm: OpenSearchDirectoryReader => Unit)
      extends ReferenceManager[OpenSearchDirectoryReader]:
    current = wrap(inner.acquire())

    /** Wraps `reader`, taking over the reference acquired on it */
    private def wrap(reader: DirectoryReader): OpenSearchDirectoryReader =
      try OpenSearchDirectoryReader.wrap(new SoftDeletesDirectoryReaderWrapper(reader, Lucene.SOFT_DELETES_FIELD),
        shardId)
      catch
        case e: Throwable =>
          inner.release(reader)
          throw e

    override protected def refreshIfNeeded(old: OpenSearchDirectoryReader): OpenSearchDirectoryReader =
      inner.maybeRefreshBlocking()
      val next = inner.acquire()
      if next.eq(unwrap(old)) then
        inner.release(next)
        null
      else
        val wrapped = wrap(next)
        warm(wrapped)
        wrapped

    override protected def decRef(reference: OpenSearchDirectoryReader): Unit = reference.decRef()

    override protected def tryIncRef(reference: OpenSearchDirectoryReader): Boolean = reference.tryIncRef()

    override protected def getRefCount(reference: OpenSearchDirectoryReader): Int = reference.getRefCount

    override protected def afterClose(): Unit = inner.close()

  /** The reader of the Aspen manager under the wrappers */
  private def unwrap(reader: DirectoryReader): DirectoryReader =
    reader match
      case f: FilterDirectoryReader => unwrap(f.getDelegate)
      case other => other
