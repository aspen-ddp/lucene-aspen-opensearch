package io.github.aspen_ddp.lucene.opensearch

import io.github.aspen_ddp.lucene.DirectoryOptions
import org.opensearch.action.index.IndexRequest
import org.opensearch.action.support.WriteRequest
import org.opensearch.cluster.health.ClusterHealthStatus
import org.opensearch.common.settings.Settings

import java.util.concurrent.ConcurrentLinkedQueue
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

/** A primary whose node is lost, with no replica, is allocated on another node at once (the fork's
  * `index.shared_store.allocate_lost_primary`, on by default): every node opens the shard's one Aspen index, and the new
  * primary's raised term takes `write.lock` without waiting for the crashed node's lease. Three nodes; the node crashed
  * holds a shard and is not the cluster manager
  */
class AspenLostPrimarySuite extends AspenOpenSearchSuite:
  /** Short leases, so a lease wait would show against `leaseExpiry` */
  private val lostOptions: DirectoryOptions =
    clusterOptions.copy(leaseRenewInterval = 200.millis, leaseExpiry = 3.seconds, lockWait = 4.seconds)

  private val Shards = 3

  private val AllocateLostPrimary = "index.shared_store.allocate_lost_primary"

  private def aspenIndex(extra: (String, String)*): Settings =
    val b = Settings.builder()
      .put("index.number_of_shards", Shards)
      .put("index.number_of_replicas", 0)
      .put(AspenEnginePlugin.Enabled.getKey, true)
      .put("index.translog.durability", "request")
    extra.foreach((k, v) => b.put(k, v))
    b.build()

  private def create(cluster: TestCluster, index: String, settings: Settings): Unit =
    cluster.client().admin().indices().prepareCreate(index).setSettings(settings).get()
    cluster.waitForGreen(index)

  /** Indexes `n` documents in one bulk request, waiting until they are searchable */
  private def indexDocs(cluster: TestCluster, index: String, n: Int): Unit =
    val bulk = cluster.client().prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.WAIT_UNTIL)
    for i <- 0 until n do
      bulk.add(new IndexRequest(index).id(i.toString).source(Map[String, Any]("n" -> i).asJava))
    val response = bulk.get()
    withClue(response.buildFailureMessage()):
      response.hasFailures shouldBe false

  private def count(cluster: TestCluster, index: String): Long =
    cluster.client(cluster.clusterManager).prepareSearch(index).setSize(0).setTrackTotalHits(true).get()
      .getHits.getTotalHits.value()

  /** The node holding a shard of `index`, which is not the elected cluster manager */
  private def victim(cluster: TestCluster, index: String): Int =
    val manager = cluster.clusterManager
    (0 until Shards).map(cluster.nodeOf(index, _)).find(_ != manager)
      .getOrElse(fail(s"Every shard of $index is on the cluster manager"))

  /** The node's shards of `index` */
  private def shardsOn(cluster: TestCluster, index: String, node: Int): Set[Int] =
    (0 until Shards).filter(cluster.nodeOf(index, _) == node).toSet

  /** Every copy of `index` the cluster manager sees with a failed allocation behind it, from now on */
  private def watchFailedAllocations(cluster: TestCluster, index: String): ConcurrentLinkedQueue[String] =
    val failed = ConcurrentLinkedQueue[String]()
    cluster.clusterService(cluster.clusterManager).addListener: event =>
      Option(event.state.routingTable.index(index)).foreach: _ =>
        event.state.routingTable.allShards(index).asScala.foreach: shard =>
          Option(shard.unassignedInfo).filter(_.getNumFailedAllocations > 0)
            .foreach(info => failed.add(s"$shard: $info"))
    failed

  private def addDoc(cluster: TestCluster, index: String, id: String): Unit =
    cluster.client(cluster.clusterManager).prepareIndex(index).setId(id).setSource(Map[String, Any]("n" -> -1).asJava)
      .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE).get()

  /** Crashes the victim of `index`, which stays down, and waits until its shards are green on the other nodes; checks
    * they took `write.lock` at once, with no failed allocation. Returns the victim
    */
  private def crashAndReallocate(cluster: TestCluster, index: String): Int =
    val node = victim(cluster, index)
    val owned = shardsOn(cluster, index, node)
    val others = cluster.running.filter(_ != node)
    def waitsOn(n: Int) = TestAspenSystems.writeLockWaits(cluster.systemId, cluster.nodeName(n))
    val waitsBefore = others.map(n => n -> waitsOn(n).size).toMap
    val failedAllocations = watchFailedAllocations(cluster, index)
    val crashed = System.nanoTime()
    cluster.crashNode(node)
    cluster.waitForGreen(index, 30.seconds)
    val sinceCrash = (System.nanoTime() - crashed).nanos
    val waits = others.flatMap(n => waitsOn(n).drop(waitsBefore(n)))
    info(s"crash to green ${sinceCrash.toMillis} ms, write.lock waits of the new primaries " +
      s"${waits.map(_.toMillis).mkString("[", ", ", "]")} ms")
    owned.foreach(shard => others should contain(cluster.nodeOf(index, shard)))
    // The new primaries took write.lock at once, at a raised term, without waiting for the crashed node's lease. Their
    // lock waits are the measure, not the time to green, which under a loaded test run includes seconds of failure
    // detection, rerouting and recovery
    waits should not be empty
    waits.max should be < lostOptions.lockWait / 2
    failedAllocations.asScala.toSeq shouldBe empty
    node

  atest("a crashed node's shards are allocated on the other nodes and keep every document"):
    withCluster(3, lostOptions): cluster =>
      create(cluster, "lost", aspenIndex())
      indexDocs(cluster, "lost", 100)
      crashAndReallocate(cluster, "lost")
      count(cluster, "lost") shouldBe 100
      addDoc(cluster, "lost", "new")
      cluster.client(cluster.clusterManager).prepareGet("lost", "new").get().isExists shouldBe true

  atest("the crashed node rejoins without getting its shards back as a second primary"):
    withCluster(3, lostOptions): cluster =>
      create(cluster, "rejoin", aspenIndex())
      indexDocs(cluster, "rejoin", 100)
      val node = crashAndReallocate(cluster, "rejoin")
      cluster.startNode(node)
      cluster.waitForGreen("rejoin")
      // The balancer may move shards back onto the rejoined node: a copy-free hand-off, waited for here
      val settled = cluster.client(cluster.clusterManager).admin().cluster().prepareHealth("rejoin")
        .setWaitForNoRelocatingShards(true).setWaitForGreenStatus()
        .setTimeout(org.opensearch.common.unit.TimeValue.timeValueSeconds(30)).get()
      settled.isTimedOut shouldBe false
      val shards = cluster.state.routingTable.allShards("rejoin").asScala
      shards.count(_.primary) shouldBe Shards
      shards.foreach(shard => assert(shard.started, s"$shard"))
      count(cluster, "rejoin") shouldBe 100
      // The rejoined node's cleanup of its old local shard directories left the Aspen indexes in place
      addDoc(cluster, "rejoin", "new")
      count(cluster, "rejoin") shouldBe 101

  atest("with allocate_lost_primary off a crashed node's shard stays red, and turning it on allocates it"):
    withCluster(3, lostOptions): cluster =>
      create(cluster, "optout", aspenIndex(AllocateLostPrimary -> "false"))
      indexDocs(cluster, "optout", 100)
      cluster.crashNode(victim(cluster, "optout"))
      Thread.sleep(5000)
      cluster.client(cluster.clusterManager).admin().cluster().prepareHealth("optout").get()
        .getStatus shouldBe ClusterHealthStatus.RED
      cluster.client(cluster.clusterManager).admin().indices().prepareUpdateSettings("optout")
        .setSettings(Settings.builder().put(AllocateLostPrimary, true).build()).get().isAcknowledged shouldBe true
      cluster.waitForGreen("optout", 30.seconds)
      count(cluster, "optout") shouldBe 100

  atest("a closed index's shard is allocated on another node, and the index opens with every document"):
    withCluster(3, lostOptions): cluster =>
      create(cluster, "closed", aspenIndex())
      indexDocs(cluster, "closed", 100)
      cluster.client().admin().indices().prepareClose("closed").get().isAcknowledged shouldBe true
      cluster.waitForGreen("closed")
      val node = victim(cluster, "closed")
      cluster.crashNode(node)
      cluster.waitForGreen("closed", 30.seconds)
      (0 until Shards).foreach(shard => cluster.nodeOf("closed", shard) should not be node)
      cluster.client(cluster.clusterManager).admin().indices().prepareOpen("closed").get().isAcknowledged shouldBe true
      cluster.waitForGreen("closed", 30.seconds)
      count(cluster, "closed") shouldBe 100
