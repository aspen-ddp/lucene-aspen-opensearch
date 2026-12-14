package io.github.aspen_ddp.lucene.opensearch

import io.github.aspen_ddp.lucene.DirectoryOptions
import org.opensearch.action.index.IndexRequest
import org.opensearch.action.support.WriteRequest
import org.opensearch.cluster.health.ClusterHealthStatus
import org.opensearch.cluster.routing.ShardRouting
import org.opensearch.common.settings.Settings
import org.opensearch.common.unit.TimeValue

import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger, AtomicLong}
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

/** A copy-free replica takes over when its primary's node crashes: the cluster manager promotes it, and its new
  * `AspenPrimaryEngine` takes the shared directory's `write.lock` at once, without waiting for the crashed primary's
  * lease, as its primary term is higher than the crashed holder's; then it replays the shared translog. Three nodes;
  * the primary is on one that is not the cluster manager, so the cluster keeps its manager through the crash. The
  * default leases (30 s), so that a takeover that waited for the lease would be told from one that did not
  */
class AspenPromotionSuite extends AspenOpenSearchSuite:
  private val LeaseExpiry = 30.seconds
  private val leaseRenewInterval = 5.seconds

  private val promotionOptions: DirectoryOptions =
    clusterOptions.copy(leaseRenewInterval = leaseRenewInterval, leaseExpiry = LeaseExpiry,
      lockWait = LeaseExpiry + leaseRenewInterval)

  /** How long after the crash the new primary may take to acknowledge a write: the crashed node's close and the
    * cluster dropping it, the translog replay, and the cluster manager marking the crashed copy stale (a write's
    * acknowledgement waits for it), with no lease wait. Under load the cluster manager's updates alone have taken 7 s.
    * It must stay below `LeaseExpiry`, or a promotion that waited for the lease would pass
    */
  private val PromotionLimit = 20.seconds

  /** Documents the promoted-copy test leaves unflushed in the translog, for the new primary to replay */
  private val Backlog = 5000

  private val Index = "promoted"

  private def aspenIndex(extra: (String, String)*): Settings =
    val b = Settings.builder()
      .put("index.number_of_shards", 1)
      .put("index.number_of_replicas", 2)
      .put("index.refresh_interval", "1s")
      .put("index.translog.durability", "request")
      .put("index.translog.flush_threshold_size", "1gb")
      .put(AspenEnginePlugin.Enabled.getKey, true)
    extra.foreach((k, v) => b.put(k, v))
    b.build()

  /** Creates the index with its primary on a node that is not the cluster manager (kept off it by an allocation filter
    * until the primary has started), then lets the third copy onto the manager and waits for green. Gives the primary's
    * node
    */
  private def create(cluster: TestCluster, extra: (String, String)*): Int =
    val manager = cluster.clusterManager
    val exclude = "index.routing.allocation.exclude._name"
    cluster.client().admin().indices().prepareCreate(Index)
      .setSettings(Settings.builder().put(aspenIndex(extra*)).put(exclude, cluster.nodeName(manager))).get()
    cluster.waitForStatus(Index, ClusterHealthStatus.YELLOW)
    cluster.client().admin().indices().prepareUpdateSettings(Index)
      .setSettings(Settings.builder().putNull(exclude)).get()
    cluster.waitForGreen(Index)
    val primary = cluster.nodeOf(Index, 0)
    primary should not be manager
    primary

  /** Indexes documents `from until to` in one bulk request */
  private def indexDocs(cluster: TestCluster, via: Int, from: Int, to: Int,
                        refresh: WriteRequest.RefreshPolicy = WriteRequest.RefreshPolicy.NONE): Unit =
    val bulk = cluster.client(via).prepareBulk().setRefreshPolicy(refresh)
    for i <- from until to do
      bulk.add(new IndexRequest(Index).id(i.toString).source(Map[String, Any]("n" -> i).asJava))
    val response = bulk.get()
    withClue(response.buildFailureMessage()):
      response.hasFailures shouldBe false

  /** The hits of a match-all search with `preference` through node `via`; fails on any shard failure */
  private def count(cluster: TestCluster, preference: String, via: Int): Long =
    val response = cluster.client(via).prepareSearch(Index).setSize(0).setTrackTotalHits(true)
      .setPreference(preference).get()
    withClue(s"$Index with preference $preference: ${response.getShardFailures.toSeq}"):
      response.getFailedShards shouldBe 0
      response.getSuccessfulShards should be > 0
    response.getHits.getTotalHits.value()

  /** Polls `condition` every 50 ms until it holds, failing after `timeout` */
  private def eventually(timeout: FiniteDuration, what: => String)(condition: => Boolean): Unit =
    val deadline = timeout.fromNow
    while !condition do
      if deadline.isOverdue() then
        fail(s"$what did not happen within $timeout")
      Thread.sleep(50)

  /** The index's primary in the routing table of node `via` */
  private def primaryRouting(cluster: TestCluster, via: Int): ShardRouting =
    cluster.clusterService(via).state.routingTable.index(Index).shard(0).primaryShard

  /** The running node a started primary is on, if there is one */
  private def startedPrimaryOn(cluster: TestCluster, via: Int): Option[Int] =
    val primary = primaryRouting(cluster, via)
    if primary.started then
      cluster.running.find(cluster.nodeId(_) == primary.currentNodeId)
    else
      None

  /** The nodes holding started replicas */
  private def replicaNodes(cluster: TestCluster): Seq[Int] =
    cluster.state.routingTable.index(Index).shard(0).replicaShards.asScala.toSeq.filter(_.started).map: r =>
      cluster.running.find(cluster.nodeId(_) == r.currentNodeId)
        .getOrElse(fail(s"$Index's replica $r is on no running node"))

  /** The ids among `ids` that a realtime multi get, which the fork routes to the primary, does not find */
  private def missing(cluster: TestCluster, via: Int, ids: Seq[String]): Seq[String] =
    ids.grouped(500).toSeq.flatMap: group =>
      val get = cluster.client(via).prepareMultiGet().setRealtime(true)
      group.foreach(get.add(Index, _))
      get.get().getResponses.toSeq.filter(r => r.isFailed || !r.getResponse.isExists).map(_.getId)

  /** Records every copy of the index that the cluster manager sees with a failed allocation behind it, as
    * `AspenRestartSuite` does
    */
  private def watchFailedAllocations(cluster: TestCluster): ConcurrentLinkedQueue[String] =
    val failed = ConcurrentLinkedQueue[String]()
    cluster.clusterService(cluster.clusterManager).addListener: event =>
      event.state.routingTable.allShards(Index).asScala.foreach: shard =>
        Option(shard.unassignedInfo).filter(_.getNumFailedAllocations > 0)
          .foreach(info => failed.add(s"$shard: $info"))
    failed

  /** Writer threads indexing one document per request, `REQUEST` durability, through the nodes in `via` in turn; each
    * acknowledged id is recorded. A request that fails (the crash may fail one in flight) is recorded and not retried
    */
  private final class Writers(cluster: TestCluster, via: Seq[Int], threads: Int = 4):
    val acked = ConcurrentLinkedQueue[String]()
    val failures = ConcurrentLinkedQueue[String]()
    private val stop = AtomicBoolean(false)
    private val next = AtomicInteger(0)
    private val workers = (0 until threads).map: t =>
      new Thread(() =>
        while !stop.get do
          val n = next.getAndIncrement()
          val id = s"w$n"
          try
            cluster.client(via(n % via.size)).prepareIndex(Index).setId(id)
              .setSource(Map[String, Any]("n" -> n).asJava).setTimeout(TimeValue.timeValueSeconds(30)).get()
            acked.add(id)
          catch case e: Exception => failures.add(s"$id: $e")
      , s"promotion-writer-$t")
    workers.foreach(_.start())

    def ackedIds: Seq[String] = acked.asScala.toSeq

    /** Waits until `n` more writes are acknowledged than now */
    def awaitMore(n: Int, timeout: FiniteDuration = 30.seconds): Unit =
      val target = acked.size + n
      eventually(timeout, s"$n more acknowledged writes")(acked.size >= target)

    def stopAll(): Unit =
      stop.set(true)
      workers.foreach(_.join(60000))

  /** Crashes the primary's node `primary` and waits until a surviving copy is the started primary and acknowledges a
    * write (a probe through `via`), checking that the new primary took `write.lock` at once, and
    * that the probe was acknowledged within `PromotionLimit`. Gives the new primary's node and the time from the crash
    * to the probe's acknowledgement
    */
  private def crashAndPromote(cluster: TestCluster, primary: Int, via: Int): (Int, FiniteDuration) =
    val waitsBefore = cluster.running.map(n => n -> lockWaits(cluster, n).size).toMap
    val crashed = System.nanoTime()
    def since = (System.nanoTime() - crashed).nanos.toMillis
    cluster.crashNode(primary)
    val dropped = since
    eventually(PromotionLimit, "a replica promoted in the routing table"):
      startedPrimaryOn(cluster, via).exists(_ != primary)
    val routed = since
    cluster.client(via).prepareIndex(Index).setId("probe").setSource(Map[String, Any]("n" -> -1).asJava)
      .setTimeout(TimeValue.timeValueMillis(PromotionLimit.toMillis)).get()
    val took = (System.nanoTime() - crashed).nanos
    val promoted = startedPrimaryOn(cluster, via).getOrElse(fail("no started primary after the probe"))
    val waits = lockWaits(cluster, promoted).drop(waitsBefore(promoted))
    info(s"${cluster.nodeName(promoted)} promoted; after the crash, the crashed node was closed and dropped at " +
      s"$dropped ms, the routing table promoted a replica at $routed ms, and the probe was acknowledged at " +
      s"${took.toMillis} ms; the new primary's write.lock waits: ${waits.map(_.toMillis).mkString("[", ", ", "]")} ms")
    // The new primary took write.lock twice: first to fence the crashed primary (AspenPrimaryEngine.fenceOtherWriters),
    // then through its IndexWriter. Its primary term is higher than the crashed holder's: neither waited for the lease
    withClue("the new primary's write.lock waits: "):
      waits should have size 2
      waits.max should be < promotionOptions.lockWait / 2
    took should be <= PromotionLimit
    (promoted, took)

  /** How long each `write.lock` node `node` obtained took */
  private def lockWaits(cluster: TestCluster, node: Int): Seq[FiniteDuration] =
    TestAspenSystems.writeLockWaits(cluster.systemId, cluster.nodeName(node))

  atest("a replica is promoted after the primary's node crashes, with every acknowledged write"):
    withCluster(3, promotionOptions): cluster =>
      val primary = create(cluster)
      val survivors = cluster.running.filter(_ != primary)
      val manager = cluster.clusterManager
      val writers = Writers(cluster, survivors)
      try
        writers.awaitMore(100)
        // Refreshes stop: what is acknowledged from now on is in the primary's indexing buffer and the shared
        // translog only, neither refreshed (so not published to the replicas) nor flushed
        cluster.client(manager).admin().indices().prepareUpdateSettings(Index)
          .setSettings(Settings.builder().put("index.refresh_interval", "-1")).get()
        writers.awaitMore(50)
        val searchable = count(cluster, "_primary", manager)
        val ackedBeforeCrash = writers.ackedIds
        val stats = cluster.client(manager).admin().indices().prepareStats(Index).setTranslog(true).get()
        val uncommitted = stats.getShards.toSeq.filter(_.getShardRouting.primary)
          .map(_.getStats.getTranslog.getUncommittedOperations).head
        info(s"before the crash: ${ackedBeforeCrash.size} acknowledged, $searchable searchable on the primary, " +
          s"$uncommitted uncommitted translog operations")
        // At least 50 acknowledged writes are neither searchable nor committed
        searchable should be <= (ackedBeforeCrash.size - 50).toLong
        uncommitted should be >= ackedBeforeCrash.size
        val (promoted, _) = crashAndPromote(cluster, primary, manager)
        val ackedAtPromotion = writers.ackedIds
        withClue("acknowledged writes missing on the new primary: "):
          missing(cluster, manager, ackedAtPromotion) shouldBe empty
        missing(cluster, manager, Seq("probe")) shouldBe empty
        // Two copies on two nodes: yellow
        cluster.state.routingTable.index(Index).shard(0).replicaShards.asScala.count(_.started) shouldBe 1
        cluster.client(manager).admin().cluster().prepareHealth(Index).get().getStatus shouldBe
          ClusterHealthStatus.YELLOW
        // Indexing goes on against the new primary
        cluster.client(manager).admin().indices().prepareUpdateSettings(Index)
          .setSettings(Settings.builder().put("index.refresh_interval", "1s")).get()
        writers.awaitMore(100)
        writers.stopAll()
        val acked = writers.ackedIds
        info(s"${acked.size} writes acknowledged, ${writers.failures.size} failed: " +
          writers.failures.asScala.take(5).mkString("; "))
        withClue("acknowledged writes missing on the new primary: "):
          missing(cluster, manager, acked) shouldBe empty
        // The remaining replica follows the new primary
        val remaining = replicaNodes(cluster)
        remaining should have size 1
        remaining.head should not be promoted
        // Every acknowledged write and the probe, once the new primary's scheduled refresh has run; maybe more (a
        // failed request may have been indexed)
        eventually(PrimaryRefreshLimit, "the new primary's count"):
          count(cluster, "_primary", manager) >= acked.size + 1
        val onPrimary = count(cluster, "_primary", manager)
        eventually(10.seconds, "the remaining replica's count"):
          count(cluster, s"_only_nodes:${cluster.nodeId(remaining.head)}", manager) == onPrimary
        // The crashed node comes back with a replica
        cluster.startNode(primary)
        cluster.waitForGreen(Index, 30.seconds)
        replicaNodes(cluster) should contain(primary)
        eventually(10.seconds, "the returned node's replica count"):
          count(cluster, s"_only_nodes:${cluster.nodeId(primary)}", manager) == onPrimary
        missing(cluster, manager, acked) shouldBe empty
        succeed
      finally writers.stopAll()

  atest("searches on surviving replicas keep succeeding while a replica is promoted"):
    withCluster(3, promotionOptions): cluster =>
      val primary = create(cluster)
      val survivors = cluster.running.filter(_ != primary)
      val manager = cluster.clusterManager
      val loaded = 200
      indexDocs(cluster, manager, 0, loaded, WriteRequest.RefreshPolicy.WAIT_UNTIL)
      for node <- replicaNodes(cluster) do
        eventually(5.seconds, s"the replica on ${cluster.nodeName(node)}"):
          count(cluster, s"_only_nodes:${cluster.nodeId(node)}", manager) == loaded
      val failures = ConcurrentLinkedQueue[String]()
      val searches = AtomicLong()
      val stop = AtomicBoolean(false)
      val searcher = new Thread(() =>
        var i = 0
        while !stop.get do
          i += 1
          try
            val response = cluster.client(survivors(i % survivors.size)).prepareSearch(Index).setSize(0)
              .setTrackTotalHits(true).setPreference("_replica").get()
            if response.getFailedShards != 0 || response.getSuccessfulShards == 0 then
              failures.add(s"${response.getShardFailures.toSeq}")
            else if response.getHits.getTotalHits.value() < loaded then
              failures.add(s"${response.getHits.getTotalHits.value()} hits, fewer than the $loaded loaded")
            searches.incrementAndGet()
          catch case e: Exception => failures.add(e.toString)
      , "replica-searcher")
      searcher.start()
      val (searchesBeforeCrash, searchesAtPromotion) =
        try
          eventually(5.seconds, "searches before the crash")(searches.get >= 20)
          val before = searches.get
          crashAndPromote(cluster, primary, manager)
          (before, searches.get)
        finally
          stop.set(true)
          searcher.join()
      info(s"${searches.get} replica searches, ${searchesAtPromotion - searchesBeforeCrash} between the crash and " +
        "the promotion")
      failures.asScala.toSeq shouldBe empty
      (searchesAtPromotion - searchesBeforeCrash) should be > 0L
      succeed

  atest("a promoted replica keeps serving its published point while it becomes primary"):
    withCluster(3, promotionOptions): cluster =>
      val primary = create(cluster)
      val survivors = cluster.running.filter(_ != primary)
      val manager = cluster.clusterManager
      // Refreshed and published, never flushed: the index's newest commit holds none of them
      val loaded = 200
      indexDocs(cluster, manager, 0, loaded, WriteRequest.RefreshPolicy.WAIT_UNTIL)
      for node <- survivors do
        eventually(5.seconds, s"the replica on ${cluster.nodeName(node)}"):
          count(cluster, s"_only_nodes:${cluster.nodeId(node)}", manager) == loaded
      // A large translog above the newest commit (the index flushes at 1 gb), so the new primary's replay takes
      // measurably long, and the promoted copy is searched as primary many times before it acknowledges a write
      for from <- loaded until loaded + Backlog by 500 do
        indexDocs(cluster, manager, from, from + 500)
      // Each survivor's copy, searched on its own, whatever its role; a copy that is primary in its node's routing
      // table is the promoted one, taking over or done
      val low = ConcurrentLinkedQueue[String]()
      val asPrimary = AtomicLong()
      val stop = AtomicBoolean(false)
      val searcher = new Thread(() =>
        while !stop.get do
          for node <- survivors do
            try
              val role = Option(cluster.clusterService(node).state.routingTable.index(Index).shard(0).primaryShard)
                .filter(_.currentNodeId == cluster.nodeId(node)).fold("replica")(_ => "primary")
              val hits = count(cluster, s"_only_nodes:${cluster.nodeId(node)}", manager)
              if role == "primary" then
                asPrimary.incrementAndGet()
              if hits < loaded then
                low.add(s"${cluster.nodeName(node)} as $role: $hits hits")
            catch case e: Throwable => low.add(s"${cluster.nodeName(node)}: $e")
          Thread.sleep(20)
      , "promoted-searcher")
      searcher.start()
      try crashAndPromote(cluster, primary, manager)
      finally
        stop.set(true)
        searcher.join(30000)
      info(s"${asPrimary.get} searches of the promoted copy as primary until the probe was acknowledged")
      low.asScala.toSeq shouldBe empty
      // The promoted copy was searched as primary while the new engine replayed the backlog (a search every 20 ms)
      asPrimary.get should be > 3L

  atest("a promoted replica takes over while the old primary's lease is still live"):
    withCluster(3, promotionOptions): cluster =>
      val primary = create(cluster)
      val manager = cluster.clusterManager
      // The crashed node's last renewal was at most one interval before the crash, so its lease could not lapse before
      // LeaseExpiry minus one interval after the crash
      val (_, took) = crashAndPromote(cluster, primary, manager)
      took should be < (LeaseExpiry - leaseRenewInterval)

  atest("no failed allocation across the promotion"):
    withCluster(3, promotionOptions): cluster =>
      val primary = create(cluster)
      val survivors = cluster.running.filter(_ != primary)
      val manager = cluster.clusterManager
      val failed = watchFailedAllocations(cluster)
      val waitsBefore = survivors.map(n => n -> lockWaits(cluster, n).size).toMap
      val writers = Writers(cluster, survivors)
      val (promoted, took) =
        try
          writers.awaitMore(100)
          val result = crashAndPromote(cluster, primary, manager)
          writers.awaitMore(50)
          result
        finally writers.stopAll()
      val waits = lockWaits(cluster, promoted).drop(waitsBefore(promoted))
      // The new primary took write.lock at once, rather than failing and being retried, and did not wait for the
      // crashed primary's lease
      waits should have size 2
      waits.max should be < promotionOptions.lockWait / 2
      took should be < LeaseExpiry
      cluster.startNode(primary)
      cluster.waitForGreen(Index, 30.seconds)
      missing(cluster, manager, writers.ackedIds) shouldBe empty
      failed.asScala.toSeq shouldBe empty
