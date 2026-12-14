package io.github.aspen_ddp.lucene.opensearch

import io.github.aspen_ddp.lucene.{AspenDirectory, AspenNrtPublisher, Prewarm, PrewarmOptions, WriterFenced}
import org.apache.lucene.index.{DirectoryReader, FilterDirectoryReader, SegmentInfos}
import org.apache.lucene.search.ReferenceManager
import org.opensearch.common.lucene.index.OpenSearchDirectoryReader
import org.opensearch.index.engine.{Engine, EngineConfig, EngineCreationFailureException, InternalEngine}
import org.opensearch.index.translog.listener.TranslogEventListener

import java.io.IOException
import java.util.concurrent.atomic.AtomicReference

/** The engine of an Aspen primary: OpenSearch's `InternalEngine`, whose every internal refresh also publishes the
  * writer's point as the index's NRT checkpoint (`AspenNrtPublisher`), which read-only replicas on other nodes open in
  * place. Each checkpoint's user data carries `CheckpointUserData`: the processed local checkpoint captured before the
  * refresh (every operation up to it is in the point) and the primary term at the publish.
  *
  * Nothing is published until the engine's translog recovery is done (`TranslogManager.ensureCanFlush`): the publisher
  * is built, which publishes the writer's point, at the first refresh after it. Until then the writer holds only the
  * last commit and the part of the translog replayed so far, which may be far behind the point the previous writer
  * published; as checkpoints are ordered by writer epoch, replicas would show it in place of that point.
  *
  * A `WriterFenced` publish (another writer took `write.lock`) fails the engine; any other publish failure is logged
  * and leaves the refresh successful, the next refresh publishing again. The publisher is closed first on close (the
  * fork's relocation hand-off swaps the engine by closing it) and on failure; a publish failing once the engine is
  * stopping is ignored. Nothing depends on the close: the publisher's holds are in the writer, and vanish with it.
  *
  * Before `InternalEngine`'s constructor runs, the engine takes the shard's `write.lock` and releases it at once
  * (`AspenPrimaryEngine.fenceOtherWriters`). `InternalEngine` reads the last commit (its unsafe-commit trim, its
  * checkpoint tracker) before its `IndexWriter` takes the lock, so a previous writer still holding the lock under a
  * live lease (a crashed or partitioned primary) could commit and trim the translog
  * after that read, leaving the new engine with a stale checkpoint and a gap. Taking the lock first moves the fence:
  * the previous writer's revision is superseded for good (the release and the writer's own takeover only move it
  * further), so it can no longer commit or append, and the commit read afterwards is the last one it made.
  *
  * The shard directory's lock token is the engine's primary term, so the takeover is ordered by it: a higher term takes
  * the lock at once, fencing a live holder (a promotion does not wait for the old primary's lease); an equal term waits
  * for the holder's lease as before (a relocation's aborted hand-off); a lower term, an engine built from a stale
  * cluster state, fails `EngineCreationFailureException` at once
  *
  * Each internal refresh that brings new segments also warms them (`Prewarm`, within the shard directory's
  * `prewarm` limits), after publishing, so replicas are not held up. The internal reference manager is the one to
  * hook: `InternalEngine`'s external manager refreshes it, then swaps in its reader, so the warm completes before
  * searches see the reader, as `AspenNrtReaderManager` warms replicas' readers before showing them. The first warm
  * after the engine opens (after a restart, promotion or relocation) covers the whole index, as a replica's first
  * reader does; refreshes during translog recovery do not warm, so the replay is not slowed. The engine keeps a
  * reference to the last reader it warmed, and each warm covers the segments that reader did not have. The cost: an
  * internal refresh that a realtime get or a flush triggers waits for the warm too, up to `prewarm.timeout`. With
  * warming disabled no listener is registered.
  *
  * @param translogEventListener told of translog events, as `InternalEngine`'s
  * @param warm                  warms a new reader's segments that the previous reader did not have (`Prewarm.warm`;
  *                              tests record the calls)
  */
final class AspenPrimaryEngine(config: EngineConfig,
                               translogEventListener: TranslogEventListener =
                                 TranslogEventListener.NOOP_TRANSLOG_EVENT_LISTENER,
                               warm: AspenPrimaryEngine.Warm = Prewarm.warm)
    extends InternalEngine(AspenPrimaryEngine.fenceOtherWriters(config), translogEventListener):

  /** Set once the engine begins to close or fail: publishing stops, and its failures are ignored */
  @volatile private var stopping = false

  /** The processed local checkpoint the next publish records. Written under the internal reader manager's refresh
    * lock, before each publish
    */
  @volatile private var publishing: Long = localCheckpointTracker.getProcessedCheckpoint

  /** Whether the last publish failed, so the next refresh publishes even if the engine's reader is unchanged */
  @volatile private var retry = false

  /** Tests: runs as each point is published, before its record is written; an exception fails that publish */
  @volatile private[opensearch] var beforePublish: () => Unit = () => ()

  private def userData(infos: SegmentInfos): java.util.Map[String, String] =
    beforePublish()
    CheckpointUserData.encode(publishing, config.getPrimaryTermSupplier.getAsLong)

  /** The shard's directory, found as the translog provider finds it; checked at construction */
  private val aspenDirectory: AspenDirectory =
    try AspenTranslogProvider.aspenDirectoryOf(config.getStore)
    catch
      case e: Throwable =>
        try super.close()
        catch case e2: Throwable => e.addSuppressed(e2)
        throw e

  /** Built at the first refresh once translog recovery is done; null until then. Guarded by `publisherLock` */
  private var publisher: AspenNrtPublisher = null
  private val publisherLock = new Object

  getReferenceManager(Engine.SearcherScope.INTERNAL).addListener(new ReferenceManager.RefreshListener:
    override def beforeRefresh(): Unit = publishing = localCheckpointTracker.getProcessedCheckpoint

    override def afterRefresh(didRefresh: Boolean): Unit =
      if didRefresh || retry || publisherLock.synchronized(publisher == null) then publish()
  )

  /** The last internal reader warmed, referenced (acquired) until a newer one replaces it or the engine stops; null
    * before the first warm. Taken with `getAndSet` by whoever releases it, so it is released exactly once
    */
  private val lastWarmed = AtomicReference[OpenSearchDirectoryReader](null)

  if aspenDirectory.options.prewarm.enabled then
    val internal = getReferenceManager(Engine.SearcherScope.INTERNAL)
    internal.addListener(new ReferenceManager.RefreshListener:
      override def beforeRefresh(): Unit = ()

      override def afterRefresh(didRefresh: Boolean): Unit =
        if !stopping && !recoveryPending then warmNewSegments(internal)
    )

  /** Warms the internal reader's segments that the last reader warmed did not have, then keeps it as the last one.
    * Runs inside the internal reader manager's refresh, after publishing. A failure of the warm (lucene-aspen's
    * `Prewarm` logs its own; `AlreadyClosedException` from a closing directory propagates) releases the reader and
    * propagates
    */
  private def warmNewSegments(internal: ReferenceManager[OpenSearchDirectoryReader]): Unit =
    val current = internal.acquire()
    val previous = lastWarmed.get
    if current eq previous then
      internal.release(current)
    else
      try warm(FilterDirectoryReader.unwrap(current), Option(previous).map(FilterDirectoryReader.unwrap),
        aspenDirectory.options.prewarm)
      catch
        case e: Throwable =>
          internal.release(current)
          throw e
      Option(lastWarmed.getAndSet(current)).foreach(_.decRef())
      if stopping then releaseLastWarmed()

  /** Releases the last reader warmed, if any; called once the engine stops */
  private def releaseLastWarmed(): Unit =
    Option(lastWarmed.getAndSet(null)).foreach: r =>
      try r.decRef()
      catch case e: Exception => logger.debug(s"Releasing the last warmed reader of ${shardId}", e)

  /** Whether the engine's translog recovery is still to run or running */
  private def recoveryPending: Boolean =
    try
      translogManager().ensureCanFlush()
      false
    catch case _: IllegalStateException => true

  /** Publishes the writer's newest point, building the publisher (which publishes it) on the first call once translog
    * recovery is done. Runs inside the internal reader manager's refresh, after `beforeRefresh`
    */
  private def publish(): Unit =
    if !stopping && !recoveryPending then
      try
        publisherLock.synchronized:
          if publisher == null then
            if !stopping then
              publisher = new AspenNrtPublisher(documentIndexWriter.getAccumulatingIndexWriter, aspenDirectory,
                Some(userData))
          else
            publisher.publish()
        retry = false
      catch
        case e: Exception if stopping || isClosed.get =>
          logger.debug(s"Publishing the NRT checkpoint of ${shardId} failed while the engine is closing", e)
        case e: WriterFenced =>
          retry = true
          failEngine("the NRT checkpoint publish was fenced: another writer took over the index", e)
          // Deliberate: the refresh fails too, so its caller sees the fence. failEngine already logged the failure, and
          // the caller may log it again; the double log is expected
          throw e
        case e: Exception =>
          // A lost lease surfaces as WriterFenced (above), failing the engine; an IllegalStateException that the lock is
          // "not held" arises only once the engine is closed, which the stopping guard above covers. Anything else here
          // (an Aspen I/O failure) is transient: the next refresh publishes again
          retry = true
          logger.warn(s"Publishing the NRT checkpoint of ${shardId} failed; the next refresh publishes again", e)

  private def closePublisher(): Unit =
    stopping = true
    // Null until translog recovery is done, or if it could not be built; publisherLock is null while InternalEngine's
    // constructor runs (a failure there closes the engine)
    if publisherLock != null then
      publisherLock.synchronized:
        if publisher != null then
          try publisher.close()
          catch case e: Exception => logger.debug(s"Closing the NRT publisher of ${shardId}", e)

  override def close(): Unit =
    closePublisher()
    if lastWarmed != null then releaseLastWarmed()
    super.close()

  override def failEngine(reason: String, failure: Exception): Unit =
    closePublisher()
    if lastWarmed != null then releaseLastWarmed()
    super.failEngine(reason, failure)

object AspenPrimaryEngine:
  /** Warms the segments of a reader (the first) that the previous reader (the second) did not have, within the
    * options' limits: `Prewarm.warm`'s shape
    */
  type Warm = (DirectoryReader, Option[DirectoryReader], PrewarmOptions) => Unit

  /** Sets the store directory's lock token to the engine's primary term, takes the shard's `write.lock` through it and
    * releases it, so that every earlier holder is fenced; gives `config` back. A higher term than the fence's takes
    * the lock at once, without waiting for a live holder's lease (the holder is fenced); an equal term waits for a live
    * holder's lease up to the directory's `lockWait`, as a relocation's aborted hand-off does; a lower term is refused
    * at once (`LockSuperseded`, or `IllegalArgumentException` from a directory that already used a higher term).
    * Between the release and the `IndexWriter`'s own obtain only another writer of this shard could take the lock, and
    * the writer would then wait for it, or fail, as it does without this step. A failure to obtain the lock fails
    * engine creation, as `InternalEngine` fails it when its writer cannot obtain the lock
    */
  def fenceOtherWriters(config: EngineConfig): EngineConfig =
    try
      AspenTranslogProvider.aspenDirectoryOf(config.getStore).setLockToken(config.getPrimaryTermSupplier.getAsLong)
      config.getStore.directory().obtainLock(AspenDirectory.WriteLock).close()
    catch
      case e @ (_: IOException | _: IllegalArgumentException) =>
        throw new EngineCreationFailureException(config.getShardId,
          "could not take write.lock to fence the previous writer", e)
    config
