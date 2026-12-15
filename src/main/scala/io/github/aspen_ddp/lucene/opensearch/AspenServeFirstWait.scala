package io.github.aspen_ddp.lucene.opensearch

import io.github.aspen_ddp.lucene.AspenDirectory
import org.apache.logging.log4j.LogManager
import org.apache.lucene.store.FilterDirectory
import org.opensearch.cluster.routing.{RecoverySource, ShardRouting}
import org.opensearch.core.index.shard.ShardId
import org.opensearch.index.IndexSettings
import org.opensearch.index.shard.{IndexEventListener, IndexShard, IndexShardState}

import scala.concurrent.duration.*
import scala.util.Try
import scala.util.control.NonFatal

/** `aspen.mirror.serve_first: false` on a hot node: a peer recovery target (a new replica, or a relocation target)
  * waits, up to `waitFor()` (`AspenNodeSettings.effectiveWait`, read at each wait as it follows the dynamic
  * `indices.recovery.recovery_activity_timeout`), for its local mirror to hold the commit it shows, so that it serves
  * from local files from the start and a relocation hands off only once its copy is local. Past the wait, or while the
  * free-space floor holds the download back, it serves anyway, reading remotely, and logs a warning: the setting is a
  * preference, never a failed recovery. Promotion and a primary's recovery from its store never wait (neither is a
  * peer recovery). See "Serve-first off is a preference, not a guarantee" in
  * docs/superpowers/specs/2026-12-14-hot-tier-design.md
  *
  * The wait runs in `beforeIndexShardRecovery`, which a peer recovery calls on the target's `generic` thread before
  * it asks its source to start: never the cluster applier thread nor a transport thread. Not in the engine factory,
  * where the target opens its engine while its source waits for the answer to its prepare-translog request: that
  * request times out after `indices.recovery.internal_action_retry_timeout` (1 minute by default), failing the
  * recovery. Before the source is contacted only the recovery activity timeout applies, which `effectiveWait` stays
  * under
  */
final class AspenServeFirstWait(waitFor: () => FiniteDuration) extends IndexEventListener:
  override def beforeIndexShardRecovery(shard: IndexShard, indexSettings: IndexSettings): Unit =
    if AspenServeFirstWait.waits(shard.routingEntry, indexSettings) then
      AspenServeFirstWait.directoryOf(shard).foreach(dir =>
        AspenServeFirstWait.await(shard.shardId, dir, waitFor(), () => shard.state == IndexShardState.CLOSED))

object AspenServeFirstWait:
  private val log = LogManager.getLogger(classOf[AspenServeFirstWait])

  /** How long each wait on the directory lasts before checking whether the shard was closed meanwhile (a cancelled
    * relocation, a removed replica): the recovery holds the shard's store open while it waits, so the directory alone
    * would not end the wait. Several seconds: `waitUntilLocal` refreshes the mirror, retrying failed downloads, only
    * after it has waited a second
    */
  val CloseCheckInterval: FiniteDuration = 5.seconds

  /** Whether the copy `routing` recovers waits: a peer recovery target (a replica, or a primary's relocation target)
    * of a shared-store index; the copies whose engines `EngineConfig.isReadOnlyReplica` opens read-only
    */
  def waits(routing: ShardRouting, indexSettings: IndexSettings): Boolean =
    indexSettings.isSharedStore && routing.recoverySource != null &&
      routing.recoverySource.getType == RecoverySource.Type.PEER &&
      (!routing.primary || routing.isRelocationTarget)

  /** The shard's `AspenDirectory`, or `None` once its store is closed */
  private def directoryOf(shard: IndexShard): Option[AspenDirectory] =
    val store = shard.store()
    if store.tryIncRef() then
      try
        FilterDirectory.unwrap(store.directory()) match
          case dir: AspenDirectory => Some(dir)
          case _ => None
      finally store.decRef()
    else None

  /** Waits up to `wait` until `dir`'s shown commit is local, in steps of `CloseCheckInterval`, ending early once
    * `closed()`; whether it is local. Logs one warning if it is not, unless the shard was closed: naming the shard,
    * the bytes still remote and why (the time limit or the free-space floor). Never throws
    */
  def await(shardId: ShardId, dir: AspenDirectory, wait: FiniteDuration, closed: () => Boolean): Boolean =
    val deadline = wait.fromNow
    var local = false
    var floor = false
    var done = false
    while !done do
      val step = deadline.timeLeft.max(Duration.Zero).min(CloseCheckInterval)
      val start = System.nanoTime()
      local = dir.waitUntilLocal(step)
      // `waitUntilLocal` returns false before its timeout only when the floor holds the download back, or on close
      floor = !local && (System.nanoTime() - start).nanos < step
      done = local || floor || closed() || deadline.isOverdue()
    if local then
      log.debug(s"$shardId: its local copy is complete; it serves from local files")
    else if closed() then
      log.debug(s"$shardId: closed while waiting for its local copy")
    else
      val reason =
        if floor then "the free-space floor (the high disk watermark) holds the download back"
        else s"its wait reached the time limit of ${wait.toMillis} ms (aspen.mirror.wait_timeout, at most one " +
          "minute under indices.recovery.recovery_activity_timeout)"
      log.warn(s"$shardId: aspen.mirror.serve_first is false, but this copy serves before it is local: $reason. " +
        s"About ${remoteBytes(dir).fold("an unknown number of")(_.toString)} bytes are read from Aspen until the " +
        "download completes")
    local

  /** The bytes of the directory's files not yet local, best effort: their total length less `localBytes` */
  private def remoteBytes(dir: AspenDirectory): Option[Long] =
    try
      val total = dir.listAll().iterator.map(name => Try(dir.fileLength(name)).getOrElse(0L)).sum
      Some(math.max(0L, total - dir.localBytes))
    catch case NonFatal(_) => None
