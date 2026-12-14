package io.github.aspen_ddp.lucene.opensearch

import org.opensearch.action.admin.cluster.allocation.ClusterAllocationExplainRequest
import org.opensearch.cluster.routing.allocation.command.{AllocationCommands, MoveAllocationCommand}
import org.opensearch.common.settings.Settings

import scala.util.Try

/** Shards of Aspen indices stay where they are: relocation is refused until replicas exist */
class AspenRelocationSuite extends AspenOpenSearchSuite:
  private val aspenIndex = Settings.builder()
    .put("index.number_of_shards", 3)
    .put("index.number_of_replicas", 0)
    .put(AspenEnginePlugin.Enabled.getKey, true)
    .build()

  private def create(cluster: TestCluster, index: String, shards: Int = 3): Unit =
    cluster.client().admin().indices().prepareCreate(index)
      .setSettings(Settings.builder().put(aspenIndex).put("index.number_of_shards", shards)).get()
    cluster.waitForGreen(index)

  /** Waits until no shard is relocating, then a little longer for a relocation that has not started to start */
  private def settle(cluster: TestCluster, index: String): Unit =
    Thread.sleep(2000)
    cluster.client().admin().cluster().prepareHealth(index).setWaitForNoRelocatingShards(true)
      .setWaitForGreenStatus().get()
    Thread.sleep(1000)
    cluster.waitForGreen(index)

  private def assignments(cluster: TestCluster, index: String): Seq[Int] =
    (0 until cluster.state.metadata.index(index).getNumberOfShards).map(cluster.nodeOf(index, _))

  private def explanation(cluster: TestCluster, index: String, shard: Int): String =
    cluster.client().admin().cluster().allocationExplain(
      new ClusterAllocationExplainRequest().setIndex(index).setShard(shard).setPrimary(true)).get()
      .getExplanation.toXContent(org.opensearch.common.xcontent.json.JsonXContent.contentBuilder(),
        org.opensearch.core.xcontent.ToXContent.EMPTY_PARAMS).toString

  atest("initial allocation of a new Aspen index still places every shard"):
    withCluster(3): cluster =>
      create(cluster, "aspen")
      assignments(cluster, "aspen") should have size 3
      succeed

  atest("an exclude filter on a node leaves its Aspen shards in place"):
    withCluster(3): cluster =>
      create(cluster, "aspen")
      val before = assignments(cluster, "aspen")
      val shard = 0
      val excluded = cluster.nodeName(before(shard))
      cluster.client().admin().cluster().prepareUpdateSettings().setPersistentSettings(
        Settings.builder().put("cluster.routing.allocation.exclude._name", excluded)).get()
      cluster.client().admin().cluster().prepareReroute().get()
      settle(cluster, "aspen")
      assignments(cluster, "aspen") shouldBe before
      explanation(cluster, "aspen", shard) should include(AspenRelocationDecider.Message)

  atest("a reroute move command on an Aspen shard is refused"):
    withCluster(3): cluster =>
      create(cluster, "aspen")
      val before = assignments(cluster, "aspen")
      val to = cluster.nodeName((before(0) + 1) % 3)
      val result = Try(cluster.client().admin().cluster().prepareReroute()
        .add(new MoveAllocationCommand("aspen", 0, cluster.nodeName(before(0)), to)).get())
      val failure = result.failed.get
      failure.getMessage should include(AspenRelocationDecider.Message)
      assignments(cluster, "aspen") shouldBe before

  atest("adding a node does not rebalance Aspen shards onto it"):
    withCluster(3): cluster =>
      create(cluster, "aspen", shards = 6)
      val before = assignments(cluster, "aspen")
      val added = cluster.addNode()
      cluster.client().admin().cluster().prepareReroute().get()
      settle(cluster, "aspen")
      assignments(cluster, "aspen") shouldBe before
      cluster.state.getRoutingNodes.node(cluster.nodeId(added)).numberOfOwningShards() shouldBe 0
