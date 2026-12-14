package io.github.aspen_ddp.lucene.opensearch

import io.github.aspen_ddp.lucene.DirectoryOptions
import org.opensearch.action.index.IndexRequest
import org.opensearch.action.support.WriteRequest
import org.opensearch.common.settings.Settings

import java.util.concurrent.ConcurrentLinkedQueue
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

/** A node's Aspen shards come back after the node restarts, from Aspen alone (the node keeps no Lucene files): after a
  * clean stop at once, and after a crash once the crashed directories' `write.lock` leases have expired. Three nodes,
  * so the cluster keeps a cluster manager while one is down; the node stopped holds a shard and is not the cluster
  * manager
  */
class AspenRestartSuite extends AspenOpenSearchSuite:
  /** Short leases, so a crashed node's `write.lock` is free a few seconds after its renewals stop */
  private val restartOptions: DirectoryOptions =
    clusterOptions.copy(leaseRenewInterval = 200.millis, leaseExpiry = 3.seconds, lockWait = 4.seconds)

  private val Shards = 3

  /** These tests are about the node coming back: with the default, a lost primary is allocated on another node at
    * once (AspenLostPrimarySuite), so the shards would have moved before the node returns
    */
  private val WaitForNode = "index.shared_store.allocate_lost_primary" -> "false"

  private def aspenIndex(extra: (String, String)*): Settings =
    val b = Settings.builder()
      .put("index.number_of_shards", Shards)
      .put("index.number_of_replicas", 0)
      .put(AspenEnginePlugin.Enabled.getKey, true)
      .put(WaitForNode._1, WaitForNode._2)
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

  private def count(cluster: TestCluster, index: String, preference: Option[String] = None): Long =
    val search = cluster.client(cluster.clusterManager).prepareSearch(index).setSize(0).setTrackTotalHits(true)
    preference.foreach(search.setPreference)
    search.get().getHits.getTotalHits.value()

  /** A shard of `index` and the node holding it, which is not the elected cluster manager */
  private def victim(cluster: TestCluster, index: String): (Int, Int) =
    val manager = cluster.clusterManager
    (0 until Shards).map(s => (s, cluster.nodeOf(index, s))).find(_._2 != manager)
      .getOrElse(fail(s"Every shard of $index is on the cluster manager"))

  /** The node's shards of `index` */
  private def shardsOn(cluster: TestCluster, index: String, node: Int): Set[Int] =
    (0 until Shards).filter(cluster.nodeOf(index, _) == node).toSet

  /** Operations the last recovery of `index`'s `shard` replayed from its translog */
  private def translogOpsRecovered(cluster: TestCluster, index: String, shard: Int): Int =
    cluster.client().admin().indices().prepareRecoveries(index).get().shardRecoveryStates().get(index).asScala
      .find(_.getShardId.id == shard).getOrElse(fail(s"No recovery of $index[$shard]"))
      .getTranslog.recoveredOperations()

  atest("a node restarted cleanly gets its Aspen shards back with every document"):
    withCluster(3, restartOptions): cluster =>
      create(cluster, "clean", aspenIndex())
      indexDocs(cluster, "clean", 100)
      val (_, node) = victim(cluster, "clean")
      val owned = shardsOn(cluster, "clean", node)
      cluster.stopNode(node)
      cluster.startNode(node)
      cluster.waitForGreen("clean")
      count(cluster, "clean") shouldBe 100
      shardsOn(cluster, "clean", node) shouldBe owned

  atest("a closed Aspen index opens again with every document"):
    // Closing makes each shard's engine a `NoOpEngine`, whose `ReadOnlyEngine` takes `write.lock` itself on a new
    // directory (token 0 until the factory sets the metadata's term), over a fence an engine's term has been stored in
    withCluster(3, restartOptions): cluster =>
      create(cluster, "closed", aspenIndex())
      indexDocs(cluster, "closed", 100)
      cluster.client().admin().indices().prepareClose("closed").get().isAcknowledged shouldBe true
      cluster.waitForGreen("closed")
      cluster.client().admin().indices().prepareOpen("closed").get().isAcknowledged shouldBe true
      cluster.waitForGreen("closed")
      count(cluster, "closed") shouldBe 100

  atest("a forced empty primary on another node takes a crashed node's shard, and the index takes writes"):
    // `allocate_empty_primary` runs `Store.createEmpty` (an `IndexWriter`) before the engine, on a new directory
    withCluster(3, restartOptions): cluster =>
      cluster.client().admin().indices().prepareCreate("forced").setSettings(
        Settings.builder().put("index.number_of_shards", 1).put("index.number_of_replicas", 0)
          .put(AspenEnginePlugin.Enabled.getKey, true)
          // The shard must still be unassigned when the command runs
          .put(WaitForNode._1, WaitForNode._2).build()).get()
      cluster.waitForGreen("forced")
      indexDocs(cluster, "forced", 20)
      val node = cluster.nodeOf("forced", 0)
      cluster.crashNode(node)
      val target = cluster.running.find(_ != node).get
      val waitsBefore = TestAspenSystems.writeLockWaits(cluster.systemId, cluster.nodeName(target)).size
      cluster.client(target).admin().cluster().prepareReroute()
        .add(new org.opensearch.cluster.routing.allocation.command.AllocateEmptyPrimaryAllocationCommand(
          "forced", 0, cluster.nodeId(target), true)).get()
      cluster.waitForGreen("forced")
      cluster.nodeOf("forced", 0) shouldBe target
      // The takeover did not wait for the crashed node's lease (a lock wait would be a second or more)
      val waits = TestAspenSystems.writeLockWaits(cluster.systemId, cluster.nodeName(target)).drop(waitsBefore)
      waits.foreach(w => assert(w < restartOptions.lockWait / 2, s"a write.lock wait of $w"))
      cluster.client(target).prepareIndex("forced").setId("new").setSource(Map[String, Any]("n" -> -1).asJava)
        .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE).get()
      cluster.client(target).prepareGet("forced", "new").get().isExists shouldBe true

  atest("a node restarted after a crash recovers its shards without waiting for its lease, and without retry_failed"):
    withCluster(3, restartOptions): cluster =>
      create(cluster, "crash", aspenIndex("index.translog.durability" -> "request"))
      indexDocs(cluster, "crash", 100)
      val (_, node) = victim(cluster, "crash")
      val owned = shardsOn(cluster, "crash", node)
      val waitsBefore = TestAspenSystems.writeLockWaits(cluster.systemId, cluster.nodeName(node)).size
      // Every shard copy of the index the cluster manager sees with a failed allocation behind it: a failed shard is
      // unassigned, and initializing again, with UnassignedInfo counting the failure until it starts
      val failedAllocations = ConcurrentLinkedQueue[String]()
      cluster.clusterService(cluster.clusterManager).addListener: event =>
        event.state.routingTable.allShards("crash").asScala.foreach: shard =>
          Option(shard.unassignedInfo).filter(_.getNumFailedAllocations > 0)
            .foreach(info => failedAllocations.add(s"$shard: $info"))
      val crashed = System.nanoTime()
      cluster.crashNode(node)
      val started = System.nanoTime()
      cluster.startNode(node)
      // No reroute: the shards must be allocated within OpenSearch's own retries
      cluster.waitForGreen("crash", 30.seconds)
      val green = System.nanoTime()
      val sinceCrash = (green - crashed).nanos
      val sinceStart = (green - started).nanos
      val waits = TestAspenSystems.writeLockWaits(cluster.systemId, cluster.nodeName(node)).drop(waitsBefore)
      info(s"crash to green ${sinceCrash.toMillis} ms, start to green ${sinceStart.toMillis} ms, " +
        s"write.lock waits after the restart ${waits.map(_.toMillis).mkString("[", ", ", "]")} ms")
      count(cluster, "crash") shouldBe 100
      shardsOn(cluster, "crash", node) shouldBe owned
      // The restarted node's recovery took write.lock at once, without waiting for the crashed node's lease: its
      // shards' primary term was raised by the crash
      waits should not be empty
      waits.max should be < restartOptions.lockWait / 2
      // and the restart did not wait out the lease: green came before the crashed node's lease could have expired
      sinceCrash should be < (restartOptions.leaseExpiry - restartOptions.leaseRenewInterval)
      // and no allocation of the restarted node's shards failed
      failedAllocations.asScala.toSeq shouldBe empty

  atest("after a crash, unflushed documents come back from the Aspen translog"):
    withCluster(3, restartOptions): cluster =>
      create(cluster, "unflushed", aspenIndex("index.translog.flush_threshold_size" -> "1gb"))
      indexDocs(cluster, "unflushed", 100)
      val (shard, node) = victim(cluster, "unflushed")
      val onShard = count(cluster, "unflushed", Some(s"_shards:$shard"))
      onShard should be > 0L
      cluster.crashNode(node)
      cluster.startNode(node)
      cluster.waitForGreen("unflushed")
      count(cluster, "unflushed") shouldBe 100
      count(cluster, "unflushed", Some(s"_shards:$shard")) shouldBe onShard
      // Nothing was committed: the crashed node's close could not flush, so every document is replayed
      translogOpsRecovered(cluster, "unflushed", shard) shouldBe onShard
