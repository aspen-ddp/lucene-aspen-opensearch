package io.github.aspen_ddp.lucene.opensearch

import io.github.aspen_ddp.lucene.{AspenIndex, IndexInUse, NoSuchIndex}
import org.apache.logging.log4j.LogManager
import org.opensearch.cluster.{ClusterChangedEvent, ClusterState, ClusterStateListener, ClusterStateUpdateTask,
  NotClusterManagerException}
import org.opensearch.cluster.service.ClusterService
import org.opensearch.common.unit.TimeValue
import org.opensearch.threadpool.ThreadPool

import java.util.concurrent.{ConcurrentHashMap, RejectedExecutionException}
import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*
import scala.util.control.NonFatal
import scala.util.{Failure, Success, Try}

/** Deletes the shards' Aspen indexes of deleted `index.aspen.enabled` indices. Registered on every node, it acts only
  * while the node is the elected cluster manager, from cluster state, so deletions survive crashes and cluster-manager
  * failover; a node merely dropping a shard deletes nothing:
  *
  *   - when a cluster state deletes Aspen indices, it submits a task adding each one's UUID and shard count (from the
  *     previous state's `IndexMetadata`) to `AspenDeletions`;
  *   - a pending entry whose index UUID is an index of the cluster state again (a dangling index imported) is dropped
  *     from `AspenDeletions`, and its Aspen indexes kept;
  *   - for each other pending entry not already being deleted on this node, on the `generic` pool, it deletes
  *     `opensearch/<uuid>/<n>` for every shard number (`NoSuchIndex` counts as done): unforced, retried every second
  *     while `IndexInUse`, until `leaseExpiry + ForceMargin` after this node first saw the entry, then forced; any other
  *     failure is retried with backoff (1 s doubling to 30 s), logged at warn. When every shard is done it logs so at
  *     info and submits a task removing the entry.
  *
  * A newly elected cluster manager processes every entry already pending, with its own clock for the force deadline
  * (leases may still be live). On a node without `aspen.client.config` it warns once per entry and tries again on the
  * next cluster state change. See "Deleting Aspen indexes" in docs/Design.md
  *
  * @param node the node's Aspen client (`AspenEnginePlugin.aspenNode`): `None` without `aspen.client.config`; may block
  *             and fail `IOException` while Aspen is unreachable, so it is only called on the `generic` pool
  */
final class AspenIndexCleaner(clusterService: ClusterService, threadPool: ThreadPool, node: () => Option[AspenNode])
    extends ClusterStateListener:
  import AspenIndexCleaner.*

  /** Whether the last cluster state applied had this node as elected cluster manager. Applier thread only */
  private var managing = false

  /** Bumped each time this node stops being the elected cluster manager: a deletion started before stops */
  @volatile private var term = 0L

  /** The deletions running on this node, by index UUID */
  private val inFlight = new ConcurrentHashMap[String, Deletion]()

  /** When this node, as cluster manager, first saw each pending entry (`System.nanoTime`) */
  private val firstSeen = new ConcurrentHashMap[String, java.lang.Long]()

  /** The entries this node has warned it cannot delete, having no Aspen client */
  private val warnedNoClient = ConcurrentHashMap.newKeySet[String]()

  /** The entries whose index is in the cluster state again, with a task removing them submitted and not yet done */
  private val dropping = ConcurrentHashMap.newKeySet[String]()

  override def clusterChanged(event: ClusterChangedEvent): Unit =
    if !event.localNodeClusterManager then
      if managing then
        managing = false
        term += 1
        inFlight.clear()
        firstSeen.clear()
        warnedNoClient.clear()
        dropping.clear()
    else
      managing = true
      val deleted = event.indicesDeleted.asScala.flatMap(i => Option(event.previousState.metadata.index(i)))
        .filter(m => AspenEnginePlugin.Enabled.get(m.getSettings).booleanValue)
        .map(m => m.getIndexUUID -> m.getNumberOfShards)
        .toMap
      if deleted.nonEmpty then
        record(deleted)
      val pending = AspenDeletions.get(event.state).pending
      firstSeen.keySet.retainAll(pending.keySet.asJava)
      warnedNoClient.retainAll(pending.keySet.asJava)
      if pending.nonEmpty then
        val live = liveIndexUUIDs(event.state)
        pending.foreach: (uuid, shards) =>
          if live.contains(uuid) then
            // A deletion already running stops at its next step
            inFlight.remove(uuid)
            firstSeen.remove(uuid)
            drop(uuid)
          else
            firstSeen.putIfAbsent(uuid, System.nanoTime())
            val deletion = Deletion(uuid, shards, term)
            if inFlight.putIfAbsent(uuid, deletion) == null then
              onGeneric(deletion.attempt())

  /** Submits the task adding `entries` (index UUID to shard count) to `AspenDeletions`, skipping any whose index is in
    * the cluster state (again). A failure is retried after `backoff` (doubled for the next time, up to `MaxBackoff`)
    * while this node is still the cluster manager; `NotClusterManagerException`, or any failure once it is not, ends
    * it: the next cluster manager does not know of them (the known gap in docs/Design.md)
    */
  private def record(entries: Map[String, Int], backoff: FiniteDuration = InitialBackoff): Unit =
    val uuids = entries.keys.toSeq.sorted.mkString("[", ", ", "]")
    def lost(e: Exception): Unit =
      log.info(s"This node is no longer the cluster manager, so it leaves the Aspen indexes of deleted indices " +
        s"$uuids to the next one, which deletes them only if it saw the deletion (see \"A cluster manager crash between the " +
        s"deletion and its entry\" in docs/Design.md): $e")
    clusterService.submitStateUpdateTask(s"aspen-deletions: add $uuids", new ClusterStateUpdateTask:
      override def execute(state: ClusterState): ClusterState =
        val live = liveIndexUUIDs(state)
        AspenDeletions.put(state, AspenDeletions.get(state).adding(entries.filter((uuid, _) => !live.contains(uuid))))

      override def onFailure(source: String, e: Exception): Unit =
        e match
          case _: NotClusterManagerException => lost(e)
          case _ if !stillManager => lost(e)
          case _ =>
            log.warn(s"Recording the Aspen indexes of deleted indices $uuids for deletion failed; retrying in $backoff",
              e)
            later(backoff):
              if stillManager then record(entries, (backoff * 2).min(MaxBackoff)) else lost(e)
    )

  /** Submits the task removing the entry of `uuid`, an index in the cluster state again, unless one is in flight */
  private def drop(uuid: String): Unit =
    if dropping.add(uuid) then
      log.warn(s"Index $uuid, pending deletion of its Aspen indexes, is in the cluster state again (a dangling index " +
        "imported): its Aspen indexes are kept and its entry is removed from aspen_deletions")
      clusterService.submitStateUpdateTask(s"aspen-deletions: drop [$uuid]", new ClusterStateUpdateTask:
        override def execute(state: ClusterState): ClusterState =
          AspenDeletions.put(state, AspenDeletions.get(state).removing(uuid))

        // Tried again on the next cluster state change, while the entry is still there
        override def onFailure(source: String, e: Exception): Unit = dropping.remove(uuid)

        override def clusterStateProcessed(source: String, oldState: ClusterState, newState: ClusterState): Unit =
          dropping.remove(uuid)
      )

  private def stillManager: Boolean = Try(clusterService.state.nodes.isLocalNodeElectedClusterManager).getOrElse(false)

  /** Runs `f` on the `generic` pool; nothing if the node is closing */
  private def onGeneric(f: => Unit): Unit =
    try threadPool.generic().execute(() => f)
    catch case _: RejectedExecutionException => ()

  /** Runs `f` on the `generic` pool after `delay`; nothing if the node is closing */
  private def later(delay: FiniteDuration)(f: => Unit): Unit =
    try threadPool.scheduleUnlessShuttingDown(TimeValue.timeValueMillis(delay.toMillis), ThreadPool.Names.GENERIC,
      () => f)
    catch case _: RejectedExecutionException => ()

  /** Deleting one pending entry's Aspen indexes, while this node is the cluster manager of `term` */
  private final class Deletion(uuid: String, shards: Int, term: Long):
    /** The shard numbers whose Aspen index may still exist */
    private val remaining = ConcurrentHashMap.newKeySet[Int]()
    (0 until shards).foreach(remaining.add)

    /** The delay before retrying after a failure other than `IndexInUse` */
    @volatile private var backoff: FiniteDuration = InitialBackoff

    /** Whether this deletion is still this node's for its entry: the node has stayed cluster manager */
    private def current: Boolean = term == AspenIndexCleaner.this.term && (inFlight.get(uuid) eq this)

    private def finish(): Unit = inFlight.remove(uuid, this)

    /** One attempt at every remaining shard; on the `generic` pool */
    def attempt(): Unit =
      if current then
        try
          node() match
            case None =>
              if warnedNoClient.add(uuid) then
                log.warn(s"Cannot delete the Aspen indexes of deleted index $uuid: this cluster manager has no " +
                  s"${AspenNodeSettings.ClientConfig.getKey}. It tries again on the next cluster state change")
              finish()
            case Some(n) => deleteRemaining(n)
        catch case NonFatal(e) => failed(Seq(e))

    private def deleteRemaining(n: AspenNode): Unit =
      given ExecutionContext = n.executionContext
      val seen = Option(firstSeen.get(uuid)).map(_.longValue).getOrElse(System.nanoTime())
      val force = (System.nanoTime() - seen).nanos >= n.options.leaseExpiry + ForceMargin
      if force && !remaining.isEmpty then
        log.info(s"Deleting the Aspen indexes of deleted index $uuid forcibly: leaseExpiry and $ForceMargin have " +
          "passed, so any node still holding one is fenced")
      val attempts = remaining.asScala.toSeq.sorted.map: shard =>
        val name = AspenDirectoryFactory.indexName(uuid, shard)
        Future.unit.flatMap(_ => AspenIndex.delete(n.client, name, force, n.options))
          .recover { case _: NoSuchIndex => () }
          .transform(result => Success(shard -> result))
      Future.sequence(attempts).foreach: results =>
        onGeneric:
          results.foreach:
            case (shard, Success(_)) => remaining.remove(shard)
            case _ => ()
          val failures = results.collect { case (_, Failure(e)) => e }
          if failures.isEmpty then
            remove()
          else if !force && failures.forall(_.isInstanceOf[IndexInUse]) then
            val untilForce = n.options.leaseExpiry + ForceMargin - (System.nanoTime() - seen).nanos
            later(InUseRetry.min(untilForce.max(Duration.Zero)))(attempt())
          else
            failed(failures)

    /** Logs `failures` and retries after the backoff, doubled for the next time up to `MaxBackoff` */
    private def failed(failures: Seq[Throwable]): Unit =
      if current then
        val e = failures.head
        failures.tail.foreach(e.addSuppressed)
        log.warn(s"Deleting the Aspen indexes of deleted index $uuid failed; retrying in $backoff", e)
        val delay = backoff
        backoff = (backoff * 2).min(MaxBackoff)
        later(delay)(attempt())

    /** Submits the task removing the entry, every shard's Aspen index being gone */
    private def remove(): Unit =
      if current then
        log.info(s"deleted the Aspen indexes of index [$uuid]")
        clusterService.submitStateUpdateTask(s"aspen-deletions: remove [$uuid]", new ClusterStateUpdateTask:
          override def execute(state: ClusterState): ClusterState =
            AspenDeletions.put(state, AspenDeletions.get(state).removing(uuid))

          override def onFailure(source: String, e: Exception): Unit =
            e match
              // The next cluster manager finds the entry and completes it, quickly as the indexes are gone
              case _: NotClusterManagerException => finish()
              case _ => failed(Seq(e))

          override def clusterStateProcessed(source: String, oldState: ClusterState, newState: ClusterState): Unit =
            finish()
        )

object AspenIndexCleaner:
  private val log = LogManager.getLogger(classOf[AspenIndexCleaner])

  /** The UUIDs of the indices in `state` */
  private def liveIndexUUIDs(state: ClusterState): Set[String] =
    state.metadata.indices.values.asScala.map(_.getIndexUUID).toSet

  /** How long past `leaseExpiry`, from when the cluster manager first saw an entry, deletion stays unforced */
  val ForceMargin: FiniteDuration = 5.seconds

  /** How soon an unforced deletion that found an index in use tries again */
  private val InUseRetry: FiniteDuration = 1.second

  private val InitialBackoff: FiniteDuration = 1.second
  private val MaxBackoff: FiniteDuration = 30.seconds
