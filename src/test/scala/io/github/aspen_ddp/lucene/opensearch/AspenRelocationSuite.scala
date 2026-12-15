package io.github.aspen_ddp.lucene.opensearch

import io.github.aspen_ddp.lucene.{AspenIndex, DirectoryOptions}
import io.github.aspen_ddp.lucene.impl.{FileEntry, FileTable}
import org.opensearch.action.index.IndexRequest
import org.opensearch.action.support.WriteRequest
import org.opensearch.cluster.{ClusterInfoService, MockInternalClusterInfoService}
import org.opensearch.cluster.routing.ShardRouting
import org.opensearch.cluster.routing.allocation.command.{CancelAllocationCommand, MoveAllocationCommand}
import org.opensearch.common.settings.Settings
import org.opensearch.common.unit.TimeValue
import org.opensearch.index.shard.IndexShard
import org.opensearch.indices.IndicesService
import org.opensearch.monitor.fs.FsInfo

import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}
import scala.concurrent.Await
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*
import scala.util.Try

/** Shards of Aspen indices relocate as a copy-free hand-off of the serving role: the target recovers as a read-only
  * replica of the same Aspen index, the source flushes and releases `write.lock` once operations are blocked, and the
  * target takes it at once and becomes the primary. Moving a replica copies nothing, and an allocation filter drains a
  * node. Short leases (3 s), as `AspenPromotionSuite`'s, with a `lockWait` (4 s) well past them, so a source reopening
  * its writer after an aborted hand-off waits out a crashed target's lease
  */
class AspenRelocationSuite extends AspenOpenSearchSuite:
  private val relocationOptions: DirectoryOptions =
    clusterOptions.copy(leaseRenewInterval = 200.millis, leaseExpiry = 3.seconds, lockWait = 4.seconds)

  private val Index = "moved"

  private def aspenIndex(shards: Int, replicas: Int, extra: (String, String)*): Settings =
    val b = Settings.builder()
      .put("index.number_of_shards", shards)
      .put("index.number_of_replicas", replicas)
      .put("index.refresh_interval", "1s")
      .put("index.translog.durability", "request")
      .put(AspenEnginePlugin.Enabled.getKey, true)
    extra.foreach((k, v) => b.put(k, v))
    b.build()

  private def create(cluster: TestCluster, settings: Settings, index: String = Index): Unit =
    cluster.client().admin().indices().prepareCreate(index).setSettings(settings).get()
    cluster.waitForGreen(index)

  /** Indexes documents `from until to` of `index` in one bulk request */
  private def indexDocs(cluster: TestCluster, from: Int, to: Int, index: String = Index,
                        refresh: WriteRequest.RefreshPolicy = WriteRequest.RefreshPolicy.WAIT_UNTIL): Unit =
    val bulk = cluster.client().prepareBulk().setRefreshPolicy(refresh)
    for i <- from until to do
      bulk.add(new IndexRequest(index).id(i.toString).source(Map[String, Any]("n" -> i).asJava))
    val response = bulk.get()
    withClue(response.buildFailureMessage()):
      response.hasFailures shouldBe false

  /** The hits of a match-all search of `Index` with `preference`; fails on any shard failure */
  private def count(cluster: TestCluster, preference: String): Long =
    val response = cluster.client(cluster.running.head).prepareSearch(Index).setSize(0).setTrackTotalHits(true)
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

  /** The running node with id `id` */
  private def nodeWithId(cluster: TestCluster, id: String): Int =
    cluster.running.find(cluster.nodeId(_) == id).getOrElse(fail(s"no running node has id $id"))

  /** The copies of `index`'s `shard` in the cluster manager's routing table */
  private def copies(cluster: TestCluster, shard: Int = 0, index: String = Index): Seq[ShardRouting] =
    cluster.state.routingTable.index(index).shard(shard).shards.asScala.toSeq

  /** The nodes holding started replicas of `Index`'s `shard` */
  private def replicaNodes(cluster: TestCluster, shard: Int = 0): Seq[Int] =
    copies(cluster, shard).filter(r => !r.primary && r.started).map(r => nodeWithId(cluster, r.currentNodeId))

  /** How long each `write.lock` node `node` obtained took */
  private def lockWaits(cluster: TestCluster, node: Int): Seq[FiniteDuration] =
    TestAspenSystems.writeLockWaits(cluster.systemId, cluster.nodeName(node))

  /** The ids among `ids` that a realtime multi get, which the fork routes to the primary, does not find */
  private def missing(cluster: TestCluster, ids: Seq[String]): Seq[String] =
    ids.grouped(500).toSeq.flatMap: group =>
      val get = cluster.client(cluster.running.head).prepareMultiGet().setRealtime(true)
      group.foreach(get.add(Index, _))
      get.get().getResponses.toSeq.filter(r => r.isFailed || !r.getResponse.isExists).map(_.getId)

  /** The file table of `Index`'s `shard` in Aspen: each file's name and entry (its file id among them) */
  private def fileTable(cluster: TestCluster, shard: Int = 0): Map[String, FileEntry] =
    val name = AspenDirectoryFactory.indexName(cluster.indexUUID(Index), shard)
    val aspen = Await.result(AspenIndex.open(client, name)(using executionContext), 30.seconds)
    val table = new FileTable(aspen, relocationOptions)(using executionContext)
    Await.result(table.list(), 30.seconds).toMap

  /** The copies of `Index`'s shard 0 that are in primary mode, as each running node's `IndexShard` has it: exactly one
    * writable primary means exactly one such copy
    */
  private def primaryModeCopies(cluster: TestCluster): Seq[Int] =
    cluster.running.filter: node =>
      val indices = cluster.node(node).injector().getInstance(classOf[IndicesService])
      val shard = Option(indices.indexService(cluster.state.metadata.index(Index).getIndex))
        .flatMap(s => Option(s.getShardOrNull(0)))
      shard.exists((s: IndexShard) => s.isPrimaryMode && s.routingEntry.primary)

  /** Records every copy of `Index` that the cluster manager sees with a failed allocation behind it */
  private def watchFailedAllocations(cluster: TestCluster): ConcurrentLinkedQueue[String] =
    val failed = ConcurrentLinkedQueue[String]()
    cluster.clusterService(cluster.clusterManager).addListener: event =>
      Option(event.state.routingTable.index(Index)).foreach: table =>
        table.shardsWithState(org.opensearch.cluster.routing.ShardRoutingState.UNASSIGNED).asScala
          .foreach(s => failed.add(s"$s: ${s.unassignedInfo}"))
        table.shards.asScala.values.flatMap(_.shards.asScala)
          .flatMap(s => Option(s.unassignedInfo).filter(_.getNumFailedAllocations > 0).map(i => s"$s: $i"))
          .foreach(failed.add)
    failed

  /** Writer threads indexing one document per request into `Index` through the running nodes in turn; each acknowledged
    * id is recorded. A request that fails is recorded and not retried. Each request may take 90 s: a request that
    * meets a primary's hand-off is retried by OpenSearch until the hand-off ends, which has taken over 30 s under the
    * full run's load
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
              .setSource(Map[String, Any]("n" -> n).asJava).setTimeout(TimeValue.timeValueSeconds(90)).get()
            acked.add(id)
          catch case e: Exception => failures.add(s"$id: $e")
      , s"relocation-writer-$t")
    workers.foreach(_.start())

    def ackedIds: Seq[String] = acked.asScala.toSeq

    /** Waits until `n` more writes are acknowledged than now */
    def awaitMore(n: Int, timeout: FiniteDuration = 30.seconds): Unit =
      val target = acked.size + n
      eventually(timeout, s"$n more acknowledged writes")(acked.size >= target)

    def stopAll(): Unit =
      stop.set(true)
      workers.foreach(_.join(120000))

  /** One shard, one replica, on three nodes: the node holding neither copy */
  private def freeNode(cluster: TestCluster): Int =
    val held = copies(cluster).map(_.currentNodeId).toSet
    cluster.running.find(n => !held.contains(cluster.nodeId(n))).getOrElse(fail("every node holds a copy"))

  /** Checks the writes through `writers`, once stopped: none failed, and every acknowledged one is on the primary */
  private def checkWrites(cluster: TestCluster, writers: Writers, allowFailures: Boolean = false): Unit =
    val acked = writers.ackedIds
    info(s"${acked.size} writes acknowledged, ${writers.failures.size} failed: " +
      writers.failures.asScala.take(5).mkString("; "))
    if !allowFailures then
      writers.failures.asScala.toSeq shouldBe empty
    withClue("acknowledged writes missing: "):
      missing(cluster, acked) shouldBe empty

  atest("moving a primary under indexing loses no acknowledged write and the target never waits for write.lock"):
    withCluster(3, relocationOptions): cluster =>
      create(cluster, aspenIndex(1, 1))
      val failed = watchFailedAllocations(cluster)
      val source = cluster.nodeOf(Index, 0)
      val target = freeNode(cluster)
      val waitsBefore = lockWaits(cluster, target).size
      val writers = Writers(cluster, cluster.running)
      try
        writers.awaitMore(100)
        val started = System.nanoTime()
        cluster.client().admin().cluster().prepareReroute()
          .add(new MoveAllocationCommand(Index, 0, cluster.nodeName(source), cluster.nodeName(target))).get()
        // Wide: under continuous indexing, with every suite running at once, the move has taken 35 s on the in-memory
        // Aspen system (a few seconds alone). The test checks the writes and the lock, not the speed
        cluster.client().admin().cluster().prepareHealth(Index).setWaitForNoRelocatingShards(true)
          .setWaitForGreenStatus().setTimeout(TimeValue.timeValueSeconds(90)).get().isTimedOut shouldBe false
        info(s"the primary moved from ${cluster.nodeName(source)} to ${cluster.nodeName(target)} in " +
          s"${(System.nanoTime() - started) / 1000000} ms")
        writers.awaitMore(100)
      finally writers.stopAll()
      cluster.nodeOf(Index, 0) shouldBe target
      val waits = lockWaits(cluster, target).drop(waitsBefore)
      info(s"the target's write.lock waits: ${waits.map(_.toMillis).mkString("[", ", ", "]")} ms")
      // Twice (AspenPrimaryEngine.fenceOtherWriters, then the IndexWriter), each at once: the source released it
      waits should have size 2
      waits.foreach(_ should be < 1.second)
      checkWrites(cluster, writers)
      primaryModeCopies(cluster) shouldBe Seq(target)
      // The new primary publishes its refreshes: the replica follows it
      eventually(5.seconds, "the primary's count")(count(cluster, "_primary") >= writers.ackedIds.size)
      val onPrimary = count(cluster, "_primary")
      eventually(5.seconds, "the replica's count")(count(cluster, "_replica") == onPrimary)
      failed.asScala.toSeq shouldBe empty

  atest("moving a replica copies nothing"):
    withCluster(3, relocationOptions): cluster =>
      create(cluster, aspenIndex(1, 1))
      indexDocs(cluster, 0, 200)
      cluster.client().admin().indices().prepareFlush(Index).setForce(true).setWaitIfOngoing(true).get()
      // A quiet index: the primary's scheduled refreshes find nothing new to publish
      Thread.sleep(2000)
      val before = fileTable(cluster)
      before should not be empty
      val from = replicaNodes(cluster).head
      val to = freeNode(cluster)
      val waitsBefore = cluster.running.map(n => n -> lockWaits(cluster, n).size).toMap
      cluster.client().admin().cluster().prepareReroute()
        .add(new MoveAllocationCommand(Index, 0, cluster.nodeName(from), cluster.nodeName(to))).get()
      cluster.client().admin().cluster().prepareHealth(Index).setWaitForNoRelocatingShards(true)
        .setWaitForGreenStatus().setTimeout(TimeValue.timeValueSeconds(30)).get().isTimedOut shouldBe false
      replicaNodes(cluster) shouldBe Seq(to)
      eventually(5.seconds, "the moved replica's count")(count(cluster, s"_only_nodes:${cluster.nodeId(to)}") == 200)
      withClue("the Aspen file table after the move: "):
        fileTable(cluster) shouldBe before
      // No node took write.lock: the replica's recovery is copy-free and its engine read-only
      cluster.running.map(n => n -> lockWaits(cluster, n).size).toMap shouldBe waitsBefore
      succeed

  atest("an exclude filter drains a node of its Aspen shards"):
    withCluster(3, relocationOptions): cluster =>
      create(cluster, aspenIndex(3, 1))
      indexDocs(cluster, 0, 300)
      val drained = cluster.running.filterNot(_ == cluster.clusterManager).head
      val drainedId = cluster.nodeId(drained)
      val held = cluster.state.getRoutingNodes.node(drainedId).numberOfOwningShards()
      held should be > 0
      val writers = Writers(cluster, cluster.running)
      try
        writers.awaitMore(50)
        cluster.client().admin().cluster().prepareUpdateSettings().setPersistentSettings(
          Settings.builder().put("cluster.routing.allocation.exclude._name", cluster.nodeName(drained))).get()
        eventually(30.seconds, s"${cluster.nodeName(drained)} drained of its $held shards"):
          cluster.state.getRoutingNodes.node(drainedId).numberOfOwningShards() == 0
        cluster.waitForGreen(Index)
        writers.awaitMore(50)
      finally writers.stopAll()
      cluster.client().admin().cluster().prepareHealth(Index).setWaitForNoRelocatingShards(true).get()
        .getRelocatingShards shouldBe 0
      cluster.state.getRoutingNodes.node(drainedId).numberOfOwningShards() shouldBe 0
      checkWrites(cluster, writers)
      cluster.client().admin().indices().prepareRefresh(Index).get()
      count(cluster, "_primary") shouldBe (300 + writers.ackedIds.size).toLong
      succeed

  atest("an aborted hand-off while the target holds write.lock leaves the source the one primary"):
    withCluster(3, relocationOptions): cluster =>
      // No replica: the source is the shard's only other copy, so it must stay the writer
      create(cluster, aspenIndex(1, 0))
      val failed = watchFailedAllocations(cluster)
      val source = cluster.nodeOf(Index, 0)
      val target = cluster.running.filterNot(n => n == source || n == cluster.clusterManager).head
      val survivors = cluster.running.filterNot(_ == target)
      val sourceWaitsBefore = lockWaits(cluster, source).size
      val writers = Writers(cluster, survivors)
      try
        writers.awaitMore(100)
        // The target holds write.lock (its first obtain, AspenPrimaryEngine.fenceOtherWriters) when its node dies
        val gate = TestAspenSystems.gateWriteLock(cluster.systemId, cluster.nodeName(target), afterObtain = true)
        cluster.client().admin().cluster().prepareReroute()
          .add(new MoveAllocationCommand(Index, 0, cluster.nodeName(source), cluster.nodeName(target))).get()
        gate.awaitReached(30.seconds)
        val crashed = System.nanoTime()
        TestAspenSystems.crash(cluster.systemId, cluster.nodeName(target))
        gate.open()
        cluster.stopNode(target)
        cluster.waitForGreen(Index, 30.seconds)
        writers.awaitMore(100)
        info(s"green, and 100 more writes acknowledged, ${(System.nanoTime() - crashed) / 1000000} ms after the " +
          "target's node died")
      finally writers.stopAll()
      cluster.nodeOf(Index, 0) shouldBe source
      primaryModeCopies(cluster) shouldBe Seq(source)
      // The source reopened its writer, its fence waiting out the dead target's lease, then its IndexWriter at once
      val sourceWaits = lockWaits(cluster, source).drop(sourceWaitsBefore)
      info(s"the source's write.lock waits from the move on: ${sourceWaits.map(_.toMillis).mkString("[", ", ", "]")} ms")
      sourceWaits should have size 2
      sourceWaits.head should be >= 1.second
      sourceWaits.head should be <= obtainLockLimit(relocationOptions)
      sourceWaits(1) should be < 1.second
      // Writes in flight when the hand-off was cut short may fail; every acknowledged one is kept
      checkWrites(cluster, writers, allowFailures = true)
      failed.asScala.toSeq shouldBe empty
      cluster.startNode(target)
      cluster.waitForGreen(Index, 30.seconds)
      cluster.nodeOf(Index, 0) shouldBe source
      succeed

  atest("a relocation cancelled while the target is taking write.lock leaves one primary and loses nothing"):
    withCluster(3, relocationOptions): cluster =>
      create(cluster, aspenIndex(1, 0))
      val failed = watchFailedAllocations(cluster)
      val source = cluster.nodeOf(Index, 0)
      val target = cluster.running.filterNot(_ == source).head
      val waitsBefore = Seq(source, target).map(n => n -> lockWaits(cluster, n).size).toMap
      val writers = Writers(cluster, cluster.running)
      try
        writers.awaitMore(100)
        // The source has released write.lock and asked the target to become writeable: the target is about to take it
        val gate = TestAspenSystems.gateWriteLock(cluster.systemId, cluster.nodeName(target), afterObtain = false)
        cluster.client().admin().cluster().prepareReroute()
          .add(new MoveAllocationCommand(Index, 0, cluster.nodeName(source), cluster.nodeName(target))).get()
        gate.awaitReached(30.seconds)
        val cancel = cluster.client(source).admin().cluster().prepareReroute()
          .add(new CancelAllocationCommand(Index, 0, cluster.nodeName(target), false)).execute()
        // The target's node applies the cancellation by closing the shard, which does not wait for the engine creation
        // the gate holds up (the fork creates the engine outside the shard's engine mutex): let it go on once the
        // cancellation is under way
        Thread.sleep(500)
        gate.open()
        cancel.actionGet(30, java.util.concurrent.TimeUnit.SECONDS)
        cluster.waitForGreen(Index, 30.seconds)
        cluster.client().admin().cluster().prepareHealth(Index).setWaitForNoRelocatingShards(true)
          .setWaitForNoInitializingShards(true).setTimeout(TimeValue.timeValueSeconds(30)).get()
          .isTimedOut shouldBe false
        writers.awaitMore(100)
      finally writers.stopAll()
      val primary = cluster.nodeOf(Index, 0)
      def waitsSince(node: Int) = lockWaits(cluster, node).drop(waitsBefore(node))
      info(s"the primary ended on ${cluster.nodeName(primary)} (source ${cluster.nodeName(source)}, target " +
        s"${cluster.nodeName(target)}); write.lock waits from the move on: source " +
        s"${waitsSince(source).map(_.toMillis).mkString("[", ", ", "]")} ms, target " +
        s"${waitsSince(target).map(_.toMillis).mkString("[", ", ", "]")} ms")
      // The target's close does not wait for its engine creation, so the cancellation may reach the source first: the
      // target took write.lock (its fence and its IndexWriter) and gave it up as its engine was closed, or, its shard
      // closed by the time the gate opened, never took it; the source stayed primary and reopened its writer (its
      // fence and its IndexWriter), each at once
      primary shouldBe source
      waitsSince(target).size should (be (0) or be (2))
      waitsSince(source) should have size 2
      waitsSince(source).foreach(_ should be < 1.second)
      primaryModeCopies(cluster) shouldBe Seq(primary)
      checkWrites(cluster, writers, allowFailures = true)
      failed.asScala.toSeq shouldBe empty
      // The shard moves when asked again, to the third node
      val to = cluster.running.filterNot(n => n == source || n == target).head
      cluster.client().admin().cluster().prepareReroute()
        .add(new MoveAllocationCommand(Index, 0, cluster.nodeName(primary), cluster.nodeName(to))).get()
      cluster.client().admin().cluster().prepareHealth(Index).setWaitForNoRelocatingShards(true)
        .setWaitForGreenStatus().setTimeout(TimeValue.timeValueSeconds(30)).get().isTimedOut shouldBe false
      cluster.nodeOf(Index, 0) shouldBe to
      withClue("acknowledged writes missing after a second move: "):
        missing(cluster, writers.ackedIds) shouldBe empty
      succeed

  atest("a relocation target is not charged the shard's size against its disk watermarks"):
    // The target has room for the shard's files on Aspen's side only: past the low watermark's free space by less than
    // the shard's size in Aspen, so the high watermark would refuse a shard whose files the node keeps
    withCluster(3, relocationOptions, plugins = Seq(classOf[MockInternalClusterInfoService.TestPlugin])): cluster =>
      val local = "local"
      create(cluster, aspenIndex(1, 0))
      cluster.client().admin().indices().prepareCreate(local).setSettings(Settings.builder()
        .put("index.number_of_shards", 1).put("index.number_of_replicas", 0)).get()
      cluster.waitForGreen(local)
      indexDocs(cluster, 0, 2000)
      indexDocs(cluster, 0, 2000, index = local)
      cluster.client().admin().indices().prepareFlush(Index, local).setForce(true).setWaitIfOngoing(true).get()
      val sizes = cluster.client().admin().indices().prepareStats(Index, local).setStore(true).get()
      val aspenBytes = sizes.getIndex(Index).getPrimaries.getStore.sizeInBytes()
      val localBytes = sizes.getIndex(local).getPrimaries.getStore.sizeInBytes()
      info(s"the shards' store sizes: $Index $aspenBytes bytes, $local $localBytes bytes")
      val margin = math.min(aspenBytes, localBytes) / 2
      margin should be > 10000L
      val target = cluster.running.filterNot(n => n == cluster.nodeOf(Index, 0) || n == cluster.nodeOf(local, 0)).head
      val targetId = cluster.nodeId(target)
      val watermark = 10L * 1024 * 1024
      cluster.client().admin().cluster().prepareUpdateSettings().setTransientSettings(Settings.builder()
        .put("cluster.routing.allocation.disk.threshold_enabled", true)
        .put("cluster.routing.allocation.disk.watermark.low", s"${watermark}b")
        .put("cluster.routing.allocation.disk.watermark.high", s"${watermark}b")
        .put("cluster.routing.allocation.disk.watermark.flood_stage", s"${watermark / 2}b")
        .put("cluster.routing.allocation.disk.reroute_interval", "100ms")).get()
      val total = 1000L * 1024 * 1024
      val infoService = cluster.node(cluster.clusterManager).injector().getInstance(classOf[ClusterInfoService])
        .asInstanceOf[MockInternalClusterInfoService]
      infoService.setDiskUsageFunctionAndRefresh: (node, path) =>
        val free = if node.getId == targetId then watermark + margin else total / 2
        new FsInfo.Path(path.getPath, path.getMount, total, free, free)
      def move(index: String): Try[?] =
        Try(cluster.client().admin().cluster().prepareReroute()
          .add(new MoveAllocationCommand(index, 0, cluster.nodeName(cluster.nodeOf(index, 0)),
            cluster.nodeName(target))).get())
      // A shard whose files the node keeps: refused for the high watermark
      val refused = move(local)
      withClue("moving the local index's shard onto the nearly full node: "):
        refused.isFailure shouldBe true
        refused.failed.get.getMessage should include("high watermark")
      // The Aspen shard occupies no local disk: accepted, and it moves
      move(Index).get
      cluster.client().admin().cluster().prepareHealth(Index).setWaitForNoRelocatingShards(true)
        .setWaitForGreenStatus().setTimeout(TimeValue.timeValueSeconds(30)).get().isTimedOut shouldBe false
      cluster.nodeOf(Index, 0) shouldBe target
      cluster.client().admin().indices().prepareRefresh(Index).get()
      count(cluster, "_primary") shouldBe 2000L
      succeed
