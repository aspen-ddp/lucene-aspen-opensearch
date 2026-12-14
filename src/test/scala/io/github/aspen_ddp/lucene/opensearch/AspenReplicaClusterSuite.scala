package io.github.aspen_ddp.lucene.opensearch

import io.github.aspen_ddp.lucene.{AspenIndex, DirectoryOptions, NoSuchIndex}
import io.github.aspen_ddp.lucene.impl.{FileEntry, FileTable}
import org.opensearch.action.index.IndexRequest
import org.opensearch.action.support.WriteRequest
import org.opensearch.cluster.routing.ShardRouting
import org.opensearch.common.Priority
import org.opensearch.common.settings.Settings

import java.nio.file.{Files, Path}
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.{AtomicBoolean, AtomicLong}
import scala.concurrent.Await
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*
import scala.util.{Failure, Try}

/** Replicas of Aspen indices on three in-process nodes: they read the primary's index in place, see each of its
  * refreshes, recover without copying or writing anything, keep searching through merges, and go with the index
  */
class AspenReplicaClusterSuite extends AspenOpenSearchSuite:
  /** Short leases, as AspenRestartSuite's, so a crashed node's leases matter for seconds, not a minute */
  private val replicaOptions: DirectoryOptions =
    clusterOptions.copy(leaseRenewInterval = 200.millis, leaseExpiry = 3.seconds, lockWait = 4.seconds)

  private val RefreshInterval = 1.second

  private def aspenIndex(extra: (String, String)*): Settings =
    val b = Settings.builder()
      .put("index.number_of_shards", 1)
      .put("index.number_of_replicas", 2)
      .put("index.refresh_interval", s"${RefreshInterval.toMillis}ms")
      .put(AspenEnginePlugin.Enabled.getKey, true)
    extra.foreach((k, v) => b.put(k, v))
    b.build()

  private def create(cluster: TestCluster, index: String, settings: Settings): Unit =
    cluster.client().admin().indices().prepareCreate(index).setSettings(settings).get()
    cluster.waitForGreen(index)

  /** Indexes documents `from until to` in one bulk request with `refresh` */
  private def indexDocs(cluster: TestCluster, index: String, from: Int, to: Int,
                        refresh: WriteRequest.RefreshPolicy = WriteRequest.RefreshPolicy.NONE): Unit =
    val bulk = cluster.client().prepareBulk().setRefreshPolicy(refresh)
    for i <- from until to do
      bulk.add(new IndexRequest(index).id(i.toString).source(Map[String, Any]("n" -> i).asJava))
    val response = bulk.get()
    withClue(response.buildFailureMessage()):
      response.hasFailures shouldBe false

  /** The hits of a match-all search of `index` with `preference`, through node `via`; fails on any shard failure */
  private def count(cluster: TestCluster, index: String, preference: String, via: Int = 0): Long =
    val response = cluster.client(via).prepareSearch(index).setSize(0).setTrackTotalHits(true)
      .setPreference(preference).get()
    withClue(s"$index with preference $preference: ${response.getShardFailures.toSeq}"):
      response.getFailedShards shouldBe 0
      response.getSuccessfulShards should be > 0
    response.getHits.getTotalHits.value()

  /** The count on the copy of `index` held by node `node` */
  private def countOn(cluster: TestCluster, index: String, node: Int): Long =
    count(cluster, index, s"_only_nodes:${cluster.nodeId(node)}")

  /** Polls `condition` every 50 ms until it holds, failing after `timeout` */
  private def eventually(timeout: FiniteDuration, what: => String)(condition: => Boolean): Unit =
    val deadline = timeout.fromNow
    while !condition do
      if deadline.isOverdue() then
        fail(s"$what did not happen within $timeout")
      Thread.sleep(50)

  /** The replicas of `index`'s `shard`, in whatever state */
  private def replicas(cluster: TestCluster, index: String, shard: Int = 0): Seq[ShardRouting] =
    cluster.state.routingTable.index(index).shard(shard).replicaShards.asScala.toSeq

  /** The nodes holding started replicas of `index`'s `shard` */
  private def replicaNodes(cluster: TestCluster, index: String, shard: Int = 0): Seq[Int] =
    replicas(cluster, index, shard).filter(_.started).map: r =>
      cluster.running.find(cluster.nodeId(_) == r.currentNodeId)
        .getOrElse(fail(s"$index[$shard]'s replica $r is on no running node"))

  /** The files under `dir`, recursively; none if it does not exist */
  private def filesUnder(dir: Path): Seq[Path] =
    if Files.exists(dir) then
      val s = Files.walk(dir)
      try s.iterator.asScala.filter(Files.isRegularFile(_)).toSeq
      finally s.close()
    else
      Seq.empty

  /** No node has a local `index` or `translog` directory for any shard of `index`, not even an empty one */
  private def assertNoLocalShardData(cluster: TestCluster, index: String): Unit =
    val shards = cluster.state.metadata.index(index).getNumberOfShards
    for node <- cluster.running; shard <- 0 until shards; path <- cluster.shardPaths(node, index, shard) do
      for dir <- Seq("index", "translog") do
        withClue(s"$index[$shard]'s $dir on ${cluster.nodeName(node)}: "):
          filesUnder(path.resolve(dir)) shouldBe empty
          Files.exists(path.resolve(dir)) shouldBe false

  private def openAspenIndex(name: String): Try[AspenIndex] =
    Try(Await.result(AspenIndex.open(client, name)(using executionContext), 30.seconds))

  /** The file table of `index`'s `shard` in Aspen: each file's name and entry (its file id among them) */
  private def fileTable(cluster: TestCluster, index: String, shard: Int = 0): Map[String, FileEntry] =
    val aspen = openAspenIndex(AspenDirectoryFactory.indexName(cluster.indexUUID(index), shard)).get
    val table = new FileTable(aspen, replicaOptions)(using executionContext)
    Await.result(table.list(), 30.seconds).toMap

  atest("an index with replicas goes green and every replica sees each refresh"):
    withCluster(3, replicaOptions): cluster =>
      create(cluster, "seen", aspenIndex())
      val replicaOn = replicaNodes(cluster, "seen")
      replicaOn should have size 2
      val rounds = 5
      val perRound = 20
      for round <- 0 until rounds do
        val expected = (round + 1) * perRound
        indexDocs(cluster, "seen", round * perRound, expected)
        val indexed = System.nanoTime()
        // The scheduled refresh of the primary makes them searchable there, and publishes them. How long that takes is
        // the primary's own refresh (PrimaryRefreshLimit); what replicas promise is measured from it
        eventually(PrimaryRefreshLimit, s"round $round on the primary"):
          count(cluster, "seen", "_primary") == expected
        val refreshed = System.nanoTime()
        // Within a refresh interval of the primary's refresh, plus the publish and the reader's open
        for node <- replicaOn do
          eventually(RefreshInterval * 2, s"round $round on the replica on ${cluster.nodeName(node)}"):
            countOn(cluster, "seen", node) == expected
        info(s"round $round: the primary showed it ${(refreshed - indexed) / 1000000} ms after the write, the " +
          s"replicas ${(System.nanoTime() - refreshed) / 1000000} ms after the primary")
        count(cluster, "seen", "_replica") shouldBe expected
        Thread.sleep(2000 - (System.nanoTime() - refreshed) / 1000000 max 0)
      assertNoLocalShardData(cluster, "seen")
      succeed

  atest("a refresh=true write is visible on the primary at once and on replicas within two refresh intervals"):
    withCluster(3, replicaOptions): cluster =>
      create(cluster, "immediate", aspenIndex())
      val replicaOn = replicaNodes(cluster, "immediate")
      for (from, to) <- Seq((0, 1), (1, 11)) do
        indexDocs(cluster, "immediate", from, to, WriteRequest.RefreshPolicy.IMMEDIATE)
        val acked = System.nanoTime()
        count(cluster, "immediate", "_primary") shouldBe to
        for node <- replicaOn do
          eventually(RefreshInterval * 2 - (System.nanoTime() - acked).nanos,
            s"docs $from until $to on the replica on ${cluster.nodeName(node)}"):
            countOn(cluster, "immediate", node) == to
      succeed

  atest("a realtime get on a replica's node returns a just-indexed document"):
    withCluster(3, replicaOptions): cluster =>
      // No scheduled refresh: the document is only in the primary's indexing buffer and translog
      create(cluster, "realtime", aspenIndex("index.refresh_interval" -> "-1"))
      val node = replicaNodes(cluster, "realtime").head
      for i <- 0 until 5 do
        cluster.client().prepareIndex("realtime").setId(i.toString).setSource(Map[String, Any]("n" -> i).asJava).get()
        // No preference: the fork routes a realtime get of a shared-store index to the primary
        val got = cluster.client(node).prepareGet("realtime", i.toString).setRealtime(true).get()
        withClue(s"doc $i through ${cluster.nodeName(node)}: "):
          got.isExists shouldBe true
          got.getSourceAsMap.get("n") shouldBe Integer.valueOf(i)
      // Nothing was refreshed, so the replica's searches see none of them
      countOn(cluster, "realtime", node) shouldBe 0
      succeed

  atest("a replica node restart recovers the replica without writing"):
    withCluster(3, replicaOptions): cluster =>
      // The default delayed allocation (a minute) does not apply: OpenSearch never delays a SHARED_STORE replica, as
      // no node keeps data of its own to come back for
      create(cluster, "restart", aspenIndex())
      indexDocs(cluster, "restart", 0, 100, WriteRequest.RefreshPolicy.WAIT_UNTIL)
      cluster.client().admin().indices().prepareFlush("restart").setForce(true).setWaitIfOngoing(true).get()
      val manager = cluster.clusterManager
      val node = replicaNodes(cluster, "restart").find(_ != manager).get
      info(s"restarting ${cluster.nodeName(node)}; the primary is on ${cluster.nodeName(cluster.nodeOf("restart", 0))}")
      // A quiet index: the primary's scheduled refreshes find nothing new to publish
      Thread.sleep(2 * RefreshInterval.toMillis)
      val before = fileTable(cluster, "restart")
      before should not be empty

      def restarted(how: String)(restart: => Unit): Unit =
        restart
        val rejoined = System.nanoTime()
        cluster.waitForGreen("restart", 20.seconds)
        info(s"after the $how restart, green ${(System.nanoTime() - rejoined) / 1000000} ms after the node rejoined")
        replicaNodes(cluster, "restart") should contain(node)
        eventually(5.seconds, s"the $how replica's count"):
          countOn(cluster, "restart", node) == 100
        withClue(s"after the $how restart, the Aspen file table: "):
          fileTable(cluster, "restart") shouldBe before
        assertNoLocalShardData(cluster, "restart")

      restarted("cleanly stopped"):
        cluster.stopNode(node)
        cluster.startNode(node)
      restarted("crashed"):
        cluster.crashNode(node)
        cluster.startNode(node)
      succeed

  atest("replica searches keep succeeding through a force merge"):
    withCluster(3, replicaOptions): cluster =>
      create(cluster, "merged", aspenIndex())
      // Several segments: a refresh after each bulk
      for batch <- 0 until 10 do
        indexDocs(cluster, "merged", batch * 20, (batch + 1) * 20, WriteRequest.RefreshPolicy.IMMEDIATE)
      val replicaOn = replicaNodes(cluster, "merged")
      val failures = ConcurrentLinkedQueue[String]()
      val searches = AtomicLong()
      val stop = AtomicBoolean(false)
      val searcher = new Thread(() =>
        var via = 0
        while !stop.get do
          via = (via + 1) % 3
          try
            val response = cluster.client(via).prepareSearch("merged").setSize(0).setTrackTotalHits(true)
              .setPreference("_replica").get()
            if response.getFailedShards != 0 || response.getSuccessfulShards == 0 then
              failures.add(s"${response.getShardFailures.toSeq}")
            searches.incrementAndGet()
          catch case e: Exception => failures.add(e.toString)
      , "replica-searcher")
      searcher.start()
      val total =
        try
          for batch <- 10 until 20 do
            indexDocs(cluster, "merged", batch * 20, (batch + 1) * 20)
            Thread.sleep(100)
          val merge = cluster.client().admin().indices().prepareForceMerge("merged").setMaxNumSegments(1).get()
          withClue(s"force merge: ${merge.getShardFailures.toSeq}"):
            merge.getFailedShards shouldBe 0
          for batch <- 20 until 25 do
            indexDocs(cluster, "merged", batch * 20, (batch + 1) * 20)
          val total = 25 * 20
          eventually(10.seconds, "every copy's count"):
            count(cluster, "merged", "_primary") == total && replicaOn.forall(countOn(cluster, "merged", _) == total)
          // Searches go on a while on the converged point too
          Thread.sleep(2 * RefreshInterval.toMillis)
          total
        finally
          stop.set(true)
          searcher.join()
      info(s"${searches.get} replica searches")
      failures.asScala.toSeq shouldBe empty
      searches.get should be > 0L
      for node <- replicaOn do
        countOn(cluster, "merged", node) shouldBe total
      count(cluster, "merged", "_primary") shouldBe total
      succeed

  atest("deleting an index with replicas deletes its Aspen indexes"):
    withCluster(3, replicaOptions): cluster =>
      val shards = 2
      create(cluster, "doomed", aspenIndex("index.number_of_shards" -> shards.toString))
      indexDocs(cluster, "doomed", 0, 50, WriteRequest.RefreshPolicy.WAIT_UNTIL)
      for shard <- 0 until shards do
        eventually(5.seconds, s"shard $shard's two started replicas"):
          replicaNodes(cluster, "doomed", shard).size == 2
      val uuid = cluster.indexUUID("doomed")
      val names = (0 until shards).map(AspenDirectoryFactory.indexName(uuid, _))
      names.foreach(name => openAspenIndex(name).isSuccess shouldBe true)
      cluster.client().admin().indices().prepareDelete("doomed").get().isAcknowledged shouldBe true
      cluster.client().admin().cluster().prepareHealth().setWaitForEvents(Priority.LANGUID).get()
      eventually(30.seconds, s"deleting the Aspen indexes of $uuid"):
        names.forall(name => openAspenIndex(name) match
          case Failure(_: NoSuchIndex) => true
          case Failure(e) => throw e
          case _ => false) && AspenDeletions.get(cluster.appliedState).pending.isEmpty
      cluster.client().admin().indices().prepareExists("doomed").get().isExists shouldBe false
      succeed

  atest("auto_expand_replicas 0-all adds a replica on a new node"):
    withCluster(3, replicaOptions): cluster =>
      create(cluster, "expanding", aspenIndex("index.auto_expand_replicas" -> "0-all"))
      indexDocs(cluster, "expanding", 0, 30, WriteRequest.RefreshPolicy.WAIT_UNTIL)
      replicaNodes(cluster, "expanding") should have size 2
      val added = cluster.addNode()
      eventually(30.seconds, "a replica on the new node"):
        replicaNodes(cluster, "expanding").contains(added)
      cluster.waitForGreen("expanding")
      cluster.state.metadata.index("expanding").getNumberOfReplicas shouldBe 3
      eventually(5.seconds, "the new replica's count"):
        countOn(cluster, "expanding", added) == 30
      assertNoLocalShardData(cluster, "expanding")
      succeed

  atest("a non-Aspen index with replicas behaves as before"):
    withCluster(3, replicaOptions): cluster =>
      create(cluster, "plain", Settings.builder().put("index.number_of_shards", 1)
        .put("index.number_of_replicas", 2).put("index.replication.type", "DOCUMENT").build())
      cluster.client().admin().indices().prepareGetSettings("plain").get()
        .getSetting("plain", "index.replication.type") shouldBe "DOCUMENT"
      indexDocs(cluster, "plain", 0, 40, WriteRequest.RefreshPolicy.IMMEDIATE)
      // Document replication: each replica indexed the documents itself and refreshed with the request
      val replicaOn = replicaNodes(cluster, "plain")
      replicaOn should have size 2
      for node <- replicaOn do
        countOn(cluster, "plain", node) shouldBe 40
      cluster.client().admin().indices().prepareFlush("plain").get()
      for node <- replicaOn :+ cluster.nodeOf("plain", 0) do
        withClue(s"local files on ${cluster.nodeName(node)}: "):
          cluster.shardPaths(node, "plain", 0).flatMap(p => filesUnder(p.resolve("index"))) should not be empty
          cluster.shardPaths(node, "plain", 0).flatMap(p => filesUnder(p.resolve("translog"))) should not be empty
      val uuid = cluster.indexUUID("plain")
      openAspenIndex(AspenDirectoryFactory.indexName(uuid, 0)) match
        case Failure(_: NoSuchIndex) => ()
        case other => fail(s"Expected no Aspen index, got $other")
      succeed
