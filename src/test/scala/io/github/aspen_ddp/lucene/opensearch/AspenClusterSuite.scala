package io.github.aspen_ddp.lucene.opensearch

import io.github.aspen_ddp.lucene.{AspenIndex, NoSuchIndex}
import org.opensearch.action.admin.indices.template.put.PutComposableIndexTemplateAction
import org.opensearch.action.index.IndexRequest
import org.opensearch.action.support.WriteRequest
import org.opensearch.cluster.metadata.{ComposableIndexTemplate, Template}
import org.opensearch.common.settings.Settings
import org.opensearch.index.query.QueryBuilders

import java.nio.file.{Files, Path}
import scala.concurrent.Await
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*
import scala.util.{Failure, Try}

/** Aspen indices in a cluster of three in-process nodes: creation, indexing and search end to end */
class AspenClusterSuite extends AspenOpenSearchSuite:
  private val aspenIndex = Settings.builder()
    .put("index.number_of_shards", 3)
    .put("index.number_of_replicas", 0)
    .put(AspenEnginePlugin.Enabled.getKey, true)
    .build()

  private def create(cluster: TestCluster, index: String, settings: Settings): Unit =
    cluster.client().admin().indices().prepareCreate(index).setSettings(settings).get()
    cluster.waitForGreen(index)

  private def storeType(cluster: TestCluster, index: String): String =
    cluster.client().admin().indices().prepareGetSettings(index).get().getSetting(index, "index.store.type")

  /** Opens the Aspen index `name`, from a test thread (blocks on the in-memory system) */
  private def openAspenIndex(name: String): Try[AspenIndex] =
    Try(Await.result(AspenIndex.open(client, name)(using executionContext), 30.seconds))

  /** The files under `dir`, recursively; none if it does not exist */
  private def filesUnder(dir: Path): Seq[Path] =
    if Files.exists(dir) then
      val s = Files.walk(dir)
      try s.iterator.asScala.filter(Files.isRegularFile(_)).toSeq
      finally s.close()
    else
      Seq.empty

  atest("an index.aspen.enabled index gets index.store.type aspen and a shard Aspen index each"):
    withCluster(3): cluster =>
      create(cluster, "aspen", aspenIndex)
      storeType(cluster, "aspen") shouldBe AspenStoreSettings.StoreType
      val uuid = cluster.indexUUID("aspen")
      for shard <- 0 until 3 do
        val name = AspenDirectoryFactory.indexName(uuid, shard)
        openAspenIndex(name).get.name shouldBe name
        val owner = cluster.nodeOf("aspen", shard)
        val paths = cluster.shardPaths(owner, "aspen", shard)
        paths should not be empty
        for path <- paths do
          withClue(s"shard $shard's local index directory on ${cluster.nodeName(owner)}: "):
            filesUnder(path.resolve("index")) shouldBe empty
      succeed

  atest("an index template may enable Aspen without naming the store type, and its indices get the aspen store"):
    withCluster(1): cluster =>
      val templateSettings = Settings.builder()
        .put("index.number_of_shards", 1)
        .put("index.number_of_replicas", 0)
        .put(AspenEnginePlugin.Enabled.getKey, true)
        .build()
      val composable = new ComposableIndexTemplate(java.util.List.of("composable-*"),
        new Template(templateSettings, null, null), null, null, null, null)
      cluster.client().execute(PutComposableIndexTemplateAction.INSTANCE,
        new PutComposableIndexTemplateAction.Request("aspen-composable").indexTemplate(composable)).get()
      cluster.client().admin().indices().preparePutTemplate("aspen-legacy")
        .setPatterns(java.util.List.of("legacy-*")).setSettings(templateSettings).get()
      for index <- Seq("composable-1", "legacy-1") do
        cluster.client().admin().indices().prepareCreate(index).get()
        cluster.waitForGreen(index)
        withClue(index):
          storeType(cluster, index) shouldBe AspenStoreSettings.StoreType
      succeed

  atest("an Aspen index gets SHARED_STORE whatever the cluster's default replication strategy"):
    withCluster(1, settings = Settings.builder().put("cluster.indices.replication.strategy", "SEGMENT").build()): cluster =>
      create(cluster, "aspen", Settings.builder().put(aspenIndex).put("index.number_of_shards", 1).build())
      val s = cluster.client().admin().indices().prepareGetSettings("aspen").get()
      s.getSetting("aspen", "index.replication.type") shouldBe "SHARED_STORE"
      create(cluster, "plain", Settings.builder().put("index.number_of_shards", 1).put("index.number_of_replicas", 0).build())
      cluster.client().admin().indices().prepareGetSettings("plain").get()
        .getSetting("plain", "index.replication.type") shouldBe "SEGMENT"

  atest("documents indexed into an Aspen index are found by search and get after a refresh"):
    withCluster(3): cluster =>
      create(cluster, "docs", aspenIndex)
      val bulk = cluster.client().prepareBulk()
      for i <- 0 until 200 do
        bulk.add(new IndexRequest("docs").id(i.toString)
          .source(Map[String, Any]("n" -> i, "tag" -> (if i % 10 == 0 then "tens" else "other")).asJava))
      val response = bulk.get()
      withClue(response.buildFailureMessage()):
        response.hasFailures shouldBe false
      cluster.client().admin().indices().prepareRefresh("docs").get()

      def count(query: org.opensearch.index.query.QueryBuilder): Long =
        cluster.client(1).prepareSearch("docs").setQuery(query).setSize(0).setTrackTotalHits(true).get()
          .getHits.getTotalHits.value()

      count(QueryBuilders.matchAllQuery()) shouldBe 200
      count(QueryBuilders.termQuery("tag.keyword", "tens")) shouldBe 20
      val hits = cluster.client(2).prepareSearch("docs").setQuery(QueryBuilders.termQuery("n", 42)).get().getHits
      hits.getTotalHits.value() shouldBe 1
      hits.getAt(0).getId shouldBe "42"
      val got = cluster.client(2).prepareGet("docs", "137").get()
      got.isExists shouldBe true
      got.getSourceAsMap.get("n") shouldBe Integer.valueOf(137)

  atest("an index without index.aspen.enabled is unaffected"):
    withCluster(3): cluster =>
      create(cluster, "plain", Settings.builder()
        .put("index.number_of_shards", 2).put("index.number_of_replicas", 0).build())
      storeType(cluster, "plain") should not be AspenStoreSettings.StoreType
      val uuid = cluster.indexUUID("plain")
      for shard <- 0 until 2 do
        openAspenIndex(AspenDirectoryFactory.indexName(uuid, shard)) match
          case Failure(_: NoSuchIndex) => ()
          case other => fail(s"Expected no Aspen index for shard $shard, got $other")
      cluster.client().prepareIndex("plain").setId("1").setSource(Map[String, Any]("n" -> 1).asJava)
        .setRefreshPolicy(WriteRequest.RefreshPolicy.IMMEDIATE).get()
      cluster.client().prepareSearch("plain").setSize(0).get().getHits.getTotalHits.value() shouldBe 1
      // The local index directory the Aspen index's shards leave empty: here it holds the shard's Lucene files
      cluster.client().admin().indices().prepareFlush("plain").get()
      val local = cluster.shardPaths(cluster.nodeOf("plain", 0), "plain", 0)
        .flatMap(p => filesUnder(p.resolve("index")))
      local should not be empty
      succeed

  atest("a node stopped and started again rejoins the cluster with its name and node id"):
    withCluster(3): cluster =>
      val stopped = (cluster.clusterManager + 1) % 3
      val id = cluster.nodeId(stopped)
      cluster.stopNode(stopped)
      cluster.running should have size 2
      cluster.state.nodes.getSize shouldBe 2
      cluster.startNode(stopped)
      cluster.nodeId(stopped) shouldBe id
      cluster.state.nodes.get(id).getName shouldBe cluster.nodeName(stopped)
