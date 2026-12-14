package io.github.aspen_ddp.lucene.opensearch

import io.github.aspen_ddp.lucene.{AspenDirectory, AspenIndex, DirectoryOptions, NoSuchIndex}
import org.opensearch.action.index.IndexRequest
import org.opensearch.action.support.WriteRequest
import org.opensearch.common.Priority
import org.opensearch.common.settings.Settings

import scala.concurrent.Await
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*
import scala.util.{Failure, Try}

/** Deleting an OpenSearch index deletes its shards' Aspen indexes, done by the elected cluster manager from cluster
  * state (`AspenIndexCleaner`, `AspenDeletions`): whether or not the shards are assigned, across a cluster-manager
  * failover, and forcibly past a straggler's live lease
  */
class AspenDeletionSuite extends AspenOpenSearchSuite:
  /** Short leases, as AspenRestartSuite's, so crashed and straggling leases matter for seconds, not a minute */
  private val deletionOptions: DirectoryOptions =
    clusterOptions.copy(leaseRenewInterval = 200.millis, leaseExpiry = 3.seconds, lockWait = 4.seconds)

  private val Shards = 3

  /** A stopped or crashed node's shards stay with it: these tests need a shard left unassigned, or a crashed node's
    * lease keeping its shard's Aspen index in use, which a lost primary allocated on another node at a higher term
    * (the default, see AspenLostPrimarySuite) would end at once
    */
  private val aspenIndex = Settings.builder()
    .put("index.number_of_shards", Shards)
    .put("index.number_of_replicas", 0)
    .put(AspenEnginePlugin.Enabled.getKey, true)
    .put("index.shared_store.allocate_lost_primary", false)
    .build()

  private def create(cluster: TestCluster, index: String, settings: Settings = aspenIndex): Unit =
    cluster.client().admin().indices().prepareCreate(index).setSettings(settings).get()
    cluster.waitForGreen(index)

  private def indexDocs(cluster: TestCluster, index: String, n: Int): Unit =
    val bulk = cluster.client().prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.WAIT_UNTIL)
    for i <- 0 until n do
      bulk.add(new IndexRequest(index).id(i.toString).source(Map[String, Any]("n" -> i).asJava))
    val response = bulk.get()
    withClue(response.buildFailureMessage()):
      response.hasFailures shouldBe false

  /** Deletes `index` through a running node other than `avoid`, then waits until the cluster manager has run every
    * task queued so far (the cleaner's, submitted while the deletion was applied, included)
    */
  private def delete(cluster: TestCluster, index: String, avoid: Option[Int] = None): Unit =
    val via = cluster.running.find(i => !avoid.contains(i)).get
    cluster.client(via).admin().indices().prepareDelete(index).get().isAcknowledged shouldBe true
    settle(cluster, via)

  private def settle(cluster: TestCluster, via: Int): Unit =
    cluster.client(via).admin().cluster().prepareHealth().setWaitForEvents(Priority.LANGUID).get()

  private def pending(cluster: TestCluster): Map[String, Int] = AspenDeletions.get(cluster.appliedState).pending

  private def aspenIndexExists(name: String): Boolean =
    Try(Await.result(AspenIndex.open(client, name)(using executionContext), 30.seconds)) match
      case Failure(_: NoSuchIndex) => false
      case Failure(e) => throw e
      case _ => true

  /** Polls `condition` every 100 ms until it holds, failing after `timeout` */
  private def eventually(timeout: FiniteDuration, what: String)(condition: => Boolean): Unit =
    val deadline = timeout.fromNow
    while !condition do
      if deadline.isOverdue() then
        fail(s"$what did not happen within $timeout")
      Thread.sleep(100)

  /** Waits until every shard's Aspen index of `uuid` is gone and no deletion is pending */
  private def awaitDeleted(cluster: TestCluster, uuid: String, timeout: FiniteDuration = 30.seconds): Unit =
    eventually(timeout, s"deleting the Aspen indexes of $uuid"):
      (0 until Shards).forall(s => !aspenIndexExists(AspenDirectoryFactory.indexName(uuid, s))) &&
        pending(cluster).isEmpty

  /** A shard holder that is not the elected cluster manager */
  private def nonManagerHolder(cluster: TestCluster, index: String): Int =
    val manager = cluster.clusterManager
    (0 until Shards).map(cluster.nodeOf(index, _)).find(_ != manager)
      .getOrElse(fail(s"Every shard of $index is on the cluster manager"))

  atest("deleting an index deletes every shard's Aspen index and clears the entry"):
    withCluster(3, deletionOptions): cluster =>
      create(cluster, "doomed")
      indexDocs(cluster, "doomed", 20)
      val uuid = cluster.indexUUID("doomed")
      (0 until Shards).foreach(s => aspenIndexExists(AspenDirectoryFactory.indexName(uuid, s)) shouldBe true)
      delete(cluster, "doomed")
      awaitDeleted(cluster, uuid)
      succeed

  atest("deleting an index with an unassigned shard still deletes its Aspen indexes"):
    withCluster(3, deletionOptions): cluster =>
      create(cluster, "red")
      indexDocs(cluster, "red", 20)
      val uuid = cluster.indexUUID("red")
      val node = nonManagerHolder(cluster, "red")
      cluster.stopNode(node)
      cluster.state.routingTable.index("red").allPrimaryShardsActive shouldBe false
      delete(cluster, "red")
      awaitDeleted(cluster, uuid)
      succeed

  atest("a cluster manager failover during deletion still completes it"):
    // Five nodes: with one crashed and the cluster manager stopped, three remain, a majority of any voting
    // configuration the cluster can have by then
    withCluster(5, deletionOptions): cluster =>
      create(cluster, "failover")
      indexDocs(cluster, "failover", 20)
      val uuid = cluster.indexUUID("failover")
      // The crashed node's lease keeps its shard's Aspen index in use for up to leaseExpiry, so the deletion is slow
      cluster.crashNode(nonManagerHolder(cluster, "failover"))
      val manager = cluster.clusterManager
      delete(cluster, "failover", avoid = Some(manager))
      pending(cluster) shouldBe Map(uuid -> Shards)
      cluster.stopNode(manager)
      cluster.clusterManager should not be manager
      awaitDeleted(cluster, uuid)
      succeed

  atest("a straggler's live lease is overridden by a forced delete once leaseExpiry and the margin have passed"):
    withCluster(3, deletionOptions): cluster =>
      create(cluster, "straggler")
      val uuid = cluster.indexUUID("straggler")
      val name = AspenDirectoryFactory.indexName(uuid, 0)
      // A directory that keeps renewing its lease, as a node that has not noticed the deletion would
      val index = Await.result(AspenIndex.open(client, name)(using executionContext), 30.seconds)
      val straggler = AspenDirectory.open(index, deletionOptions.copy(holder = "straggler"))(using executionContext)
      try
        val start = System.nanoTime()
        delete(cluster, "straggler")
        awaitDeleted(cluster, uuid)
        val took = (System.nanoTime() - start).nanos
        info(s"deleted past the straggler's lease in ${took.toMillis} ms")
        // Unforced attempts fail while its lease lives; the forced one comes leaseExpiry + 5 s after the entry
        took should be >= (deletionOptions.leaseExpiry + AspenIndexCleaner.ForceMargin - 1.second)
      finally
        straggler.stopLeaseRenewal()
        Try(straggler.close())
      succeed

  atest("deleting a non-Aspen index adds no entry"):
    withCluster(3, deletionOptions): cluster =>
      create(cluster, "plain", Settings.builder().put("index.number_of_shards", 1)
        .put("index.number_of_replicas", 0).build())
      // Deleted together with an Aspen index whose entry stays a while (a crashed node's lease keeps a shard's Aspen
      // index in use), so the entries the deletion added can be seen
      create(cluster, "slow")
      val slow = cluster.indexUUID("slow")
      cluster.crashNode(nonManagerHolder(cluster, "slow"))
      cluster.client(cluster.clusterManager).admin().indices().prepareDelete("plain", "slow").get()
        .isAcknowledged shouldBe true
      settle(cluster, cluster.clusterManager)
      pending(cluster) shouldBe Map(slow -> Shards)
      awaitDeleted(cluster, slow)
      succeed
