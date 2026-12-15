package io.github.aspen_ddp.lucene.opensearch

import io.github.aspen_ddp.lucene.{AspenDirectory, DirectoryOptions}
import io.github.aspen_ddp.lucene.impl.LocalMirror
import org.apache.lucene.store.FilterDirectory
import org.opensearch.action.index.IndexRequest
import org.opensearch.action.support.WriteRequest
import org.opensearch.cluster.{ClusterInfoService, MockInternalClusterInfoService}
import org.opensearch.common.Priority
import org.opensearch.common.settings.Settings
import org.opensearch.common.unit.TimeValue
import org.opensearch.indices.IndicesService
import org.opensearch.test.MockLogAppender
import org.apache.logging.log4j.{Level, LogManager}

import java.io.IOException
import java.nio.file.{Files, Path}
import java.util.UUID
import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

/** The hot/warm lifecycle on a cluster: nodes 0 and 1 are hot (`aspen.node.tier: hot`, `node.attr.temp: hot`), node 2
  * warm (`node.attr.temp: warm`), and each index is placed by `index.routing.allocation.require.temp`. A hot node
  * mirrors its shards under their shard folders, a warm node reads Aspen; a shard moving between them, a deleted index
  * and a node restarted on another tier leave no mirror behind. See "Plugin" in
  * docs/superpowers/specs/2026-12-14-hot-tier-design.md
  *
  * Downloads are held with `LocalMirror.beforeAnyFile`, for the files of the test's own index only (other suites'
  * mirrors share the JVM). The hook runs on the directories' `ExecutionContext`, which here is the suite's serial one,
  * the in-memory Aspen system's own: blocking it would stall Aspen. So a held download fails instead, and the mirror
  * retries it after its back-off once the hold is lifted
  */
class AspenHotTierSuite extends AspenOpenSearchSuite:
  /** Short leases, so a crashed node's `write.lock` is free a few seconds after its renewals stop */
  private val hotOptions: DirectoryOptions =
    clusterOptions.copy(leaseRenewInterval = 200.millis, leaseExpiry = 3.seconds, lockWait = 4.seconds)

  private val Hot = Seq(0, 1)
  private val Warm = 2

  private val Docs = 200

  /** Node `i`'s tier settings; `tier(i)` gives its `aspen.node.tier` (by default its place: hot or warm), and a hot
    * node also gets `hot`
    */
  private def tierSettings(tier: Int => String = i => if Hot.contains(i) then "hot" else "warm",
                           hot: Settings = Settings.EMPTY)(i: Int): Settings =
    val b = Settings.builder()
      .put(AspenNodeSettings.NodeTier.getKey, tier(i))
      .put("node.attr.temp", if Hot.contains(i) then "hot" else "warm")
    if tier(i) == "hot" then b.put(hot)
    b.build()

  private def withTiers[T](tier: Int => String = i => if Hot.contains(i) then "hot" else "warm",
                           plugins: Seq[Class[? <: org.opensearch.plugins.Plugin]] = Seq.empty,
                           hot: Settings = Settings.EMPTY, settings: Settings = Settings.EMPTY)
                          (body: TestCluster => T) =
    withCluster(3, hotOptions, settings = settings, nodeSettings = tierSettings(tier, hot), plugins = plugins)(body)

  /** Hot node settings with serve-first off, waiting at most `wait` */
  private def serveFirstOff(wait: FiniteDuration = 20.minutes): Settings =
    Settings.builder()
      .put(AspenNodeSettings.MirrorServeFirst.getKey, false)
      .put(AspenNodeSettings.MirrorWaitTimeout.getKey, s"${wait.toMillis}ms")
      .build()

  /** Captures the warnings of `AspenServeFirstWait` while `body` runs */
  private def capturingWarnings[T](body: MockLogAppender => T): T =
    val appender = MockLogAppender.createForLoggers(LogManager.getLogger(classOf[AspenServeFirstWait]))
    try body(appender)
    finally appender.close()

  /** Expects a warning that `index`'s shard serves before it is local, for `reason` */
  private def expectServedWarning(appender: MockLogAppender, cluster: TestCluster, index: String,
                                  reason: String): Unit =
    appender.addExpectation(new MockLogAppender.PatternSeenEventExpectation(s"$index served at the $reason",
      classOf[AspenServeFirstWait].getName, Level.WARN,
      s".*\\[$index\\]\\[0\\].*serves before it is local.*$reason.*bytes.*"))

  /** One shard, no replica, placed on the nodes whose `temp` attribute is `temp`. The shard waits for its node when
    * that node is down (AspenLostPrimarySuite), so a restarted node gets it back
    */
  private def aspenIndex(temp: String): Settings =
    Settings.builder()
      .put("index.number_of_shards", 1)
      .put("index.number_of_replicas", 0)
      .put(AspenEnginePlugin.Enabled.getKey, true)
      .put("index.shared_store.allocate_lost_primary", false)
      .put("index.routing.allocation.require.temp", temp)
      .build()

  /** Creates `index` on the `temp` nodes with `Docs` documents in two flushed commits */
  private def create(cluster: TestCluster, index: String, temp: String): Unit =
    cluster.client().admin().indices().prepareCreate(index).setSettings(aspenIndex(temp)).get()
    cluster.waitForGreen(index)
    for batch <- 0 until 2 do
      val bulk = cluster.client().prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.WAIT_UNTIL)
      for i <- batch * Docs / 2 until (batch + 1) * Docs / 2 do
        bulk.add(new IndexRequest(index).id(i.toString).source(Map[String, Any]("n" -> i).asJava))
      val response = bulk.get()
      withClue(response.buildFailureMessage()):
        response.hasFailures shouldBe false
      cluster.client().admin().indices().prepareFlush(index).setForce(true).setWaitIfOngoing(true).get()

  private def count(cluster: TestCluster, index: String): Long =
    cluster.client(cluster.running.head).prepareSearch(index).setSize(0).setTrackTotalHits(true).get()
      .getHits.getTotalHits.value()

  /** Sets `index`'s placement to the `temp` nodes and waits until its shard has settled there */
  private def moveTo(cluster: TestCluster, index: String, temp: String): Unit =
    cluster.client().admin().indices().prepareUpdateSettings(index)
      .setSettings(Settings.builder().put("index.routing.allocation.require.temp", temp)).get()
    settle(cluster, index)
    val node = cluster.nodeOf(index, 0)
    withClue(s"$index's shard is on ${cluster.nodeName(node)}: "):
      (if temp == "hot" then Hot.contains(node) else node == Warm) shouldBe true

  /** Waits until `index` is green, with no shard relocating or initializing */
  private def settle(cluster: TestCluster, index: String): Unit =
    val health = cluster.client(cluster.running.head).admin().cluster().prepareHealth(index)
      .setWaitForGreenStatus().setWaitForNoRelocatingShards(true).setWaitForNoInitializingShards(true)
      .setWaitForEvents(Priority.LANGUID).setTimeout(TimeValue.timeValueSeconds(60)).get()
    withClue(s"$index did not settle: "):
      health.isTimedOut shouldBe false

  /** The `AspenDirectory` of `index`'s shard on `node` */
  private def directory(cluster: TestCluster, node: Int, index: String): AspenDirectory =
    val indices = cluster.node(node).injector().getInstance(classOf[IndicesService])
    val shard = indices.indexServiceSafe(cluster.state.metadata.index(index).getIndex).getShard(0)
    FilterDirectory.unwrap(shard.store().directory()) match
      case d: AspenDirectory => d
      case other => fail(s"$index's directory on ${cluster.nodeName(node)} is a ${other.getClass.getName}")

  /** Where `node` keeps the mirror of `index`'s shard */
  private def mirrorFolder(cluster: TestCluster, node: Int, index: String): Path =
    val paths = cluster.shardPaths(node, index, 0)
    paths should have size 1
    paths.head.resolve(AspenMirrors.Folder)

  /** The trash folder under `node`'s data path */
  private def trashFolder(cluster: TestCluster, node: Int): Path =
    AspenMirrors.trash(cluster.node(node).getNodeEnvironment.nodeDataPaths().head)

  private def isEmptyOrAbsent(dir: Path): Boolean =
    !Files.exists(dir) || {
      val listing = Files.list(dir)
      try !listing.iterator.hasNext
      finally listing.close()
    }

  /** The file ids of `index`'s shard, read through its directory on `node` */
  private def fileIds(cluster: TestCluster, node: Int, index: String): Set[UUID] =
    val dir = directory(cluster, node, index)
    dir.lookupEntries(dir.listAll().toSeq).values.map(_.fileId).toSet

  /** Polls `condition` every 50 ms until it holds, failing after `timeout` */
  private def eventually(timeout: FiniteDuration, what: => String)(condition: => Boolean): Unit =
    val deadline = timeout.fromNow
    while !condition do
      if deadline.isOverdue() then
        fail(s"$what did not happen within $timeout")
      Thread.sleep(50)

  /** Holds the downloads of the files `ids` (a set, or any test of a file id), after letting the first `pass` of them
    * through, until `release`: each held download fails (see the class comment), counted in `held`
    */
  private final class DownloadHold(ids: UUID => Boolean, pass: Int = 0):
    val held = new AtomicInteger
    private val passed = new AtomicInteger
    @volatile private var holding = true

    def release(): Unit = holding = false

    LocalMirror.beforeAnyFile = id =>
      if holding && ids(id) && passed.incrementAndGet() > pass then
        held.incrementAndGet()
        throw new IOException(s"test: the download of $id is held")

  /** Runs `body` with downloads of `ids` held, and lifts the hook whatever happens */
  private def holdingDownloads[T](ids: UUID => Boolean, pass: Int = 0)(body: DownloadHold => T): T =
    val hold = new DownloadHold(ids, pass)
    try body(hold)
    finally
      hold.release()
      LocalMirror.beforeAnyFile = _ => ()

  atest("a shard on a hot node mirrors under its shard folder; on a warm node it does not"):
    withTiers(): cluster =>
      create(cluster, "hot", "hot")
      create(cluster, "warm", "warm")
      val hot = cluster.nodeOf("hot", 0)
      Hot should contain(hot)
      cluster.nodeOf("warm", 0) shouldBe Warm
      val hotDir = directory(cluster, hot, "hot")
      hotDir.localMirror should not be empty
      hotDir.waitUntilLocal(60.seconds) shouldBe true
      hotDir.localBytes should be > 0L
      val folder = mirrorFolder(cluster, hot, "hot")
      Files.isDirectory(folder) shouldBe true
      isEmptyOrAbsent(folder) shouldBe false
      val warmDir = directory(cluster, Warm, "warm")
      warmDir.localMirror shouldBe empty
      warmDir.localBytes shouldBe 0L
      Files.exists(mirrorFolder(cluster, Warm, "warm")) shouldBe false
      count(cluster, "hot") shouldBe Docs
      count(cluster, "warm") shouldBe Docs

  atest("warm to hot: the relocation hands off without waiting for the download, and reads end local"):
    withTiers(): cluster =>
      create(cluster, "moving", "warm")
      val ids = fileIds(cluster, Warm, "moving")
      holdingDownloads(ids): hold =>
        // Green while every download of the shard's files is held
        moveTo(cluster, "moving", "hot")
        val hot = cluster.nodeOf("moving", 0)
        val dir = directory(cluster, hot, "moving")
        eventually(30.seconds, "a download of the moved shard reaching the hold")(hold.held.get > 0)
        dir.waitUntilLocal(200.millis) shouldBe false
        count(cluster, "moving") shouldBe Docs
        hold.release()
        // The held downloads are retried after their back-off
        dir.waitUntilLocal(120.seconds) shouldBe true
        dir.localBytes should be > 0L
        count(cluster, "moving") shouldBe Docs

  atest("hot to warm and index deletion remove the mirror folder, a move mid-download included"):
    withTiers(): cluster =>
      // Hot to warm, the mirror complete
      create(cluster, "cooled", "hot")
      val hot = cluster.nodeOf("cooled", 0)
      directory(cluster, hot, "cooled").waitUntilLocal(60.seconds) shouldBe true
      val cooledFolder = mirrorFolder(cluster, hot, "cooled")
      Files.isDirectory(cooledFolder) shouldBe true
      moveTo(cluster, "cooled", "warm")
      eventually(30.seconds, s"$cooledFolder deleted")(!Files.exists(cooledFolder))
      count(cluster, "cooled") shouldBe Docs

      // Warm to hot to warm, moved back while the download is under way: one file local, the others held
      create(cluster, "bounced", "warm")
      val ids = fileIds(cluster, Warm, "bounced")
      holdingDownloads(ids, pass = 1): hold =>
        moveTo(cluster, "bounced", "hot")
        val to = cluster.nodeOf("bounced", 0)
        val bouncedFolder = mirrorFolder(cluster, to, "bounced")
        eventually(30.seconds, "a download of the moved shard reaching the hold")(hold.held.get > 0)
        directory(cluster, to, "bounced").waitUntilLocal(200.millis) shouldBe false
        Files.isDirectory(bouncedFolder) shouldBe true
        moveTo(cluster, "bounced", "warm")
        hold.release()
        eventually(30.seconds, s"$bouncedFolder deleted")(!Files.exists(bouncedFolder))
        count(cluster, "bounced") shouldBe Docs

      // Index deletion
      create(cluster, "deleted", "hot")
      val node = cluster.nodeOf("deleted", 0)
      directory(cluster, node, "deleted").waitUntilLocal(60.seconds) shouldBe true
      val deletedFolder = mirrorFolder(cluster, node, "deleted")
      Files.isDirectory(deletedFolder) shouldBe true
      cluster.client().admin().indices().prepareDelete("deleted").get().isAcknowledged shouldBe true
      eventually(30.seconds, s"$deletedFolder deleted")(!Files.exists(deletedFolder))
      Hot.foreach(n => eventually(30.seconds, s"${cluster.nodeName(n)}'s trash emptied")(
        isEmptyOrAbsent(trashFolder(cluster, n))))
      succeed

  atest("a restarted hot node reuses its local files"):
    withTiers(): cluster =>
      create(cluster, "kept", "hot")
      val node = cluster.nodeOf("kept", 0)
      // The shard's node is not the cluster manager, so the cluster keeps one while it is down
      val victim =
        if node != cluster.clusterManager then node
        else
          cluster.client().admin().cluster().prepareReroute().add(
            new org.opensearch.cluster.routing.allocation.command.MoveAllocationCommand("kept", 0,
              cluster.nodeName(node), cluster.nodeName(Hot.find(_ != node).get))).get()
          settle(cluster, "kept")
          cluster.nodeOf("kept", 0)
      victim should not be cluster.clusterManager
      directory(cluster, victim, "kept").waitUntilLocal(60.seconds) shouldBe true

      def restartAndCheck(how: String)(stop: => Unit): Unit =
        stop
        cluster.startNode(victim)
        settle(cluster, "kept")
        withClue(s"after a $how: "):
          cluster.nodeOf("kept", 0) shouldBe victim
          val dir = directory(cluster, victim, "kept")
          dir.waitUntilLocal(60.seconds) shouldBe true
          dir.localMirror.get.downloadsStarted shouldBe 0L
          count(cluster, "kept") shouldBe Docs

      restartAndCheck("clean stop")(cluster.stopNode(victim))
      restartAndCheck("crash")(cluster.crashNode(victim))
      succeed

  atest("a node restarted from hot to warm deletes its leftover mirror"):
    // Node 0 keeps its `temp: hot` attribute, so the index's shard returns to it, but restarts warm
    val tiers = new AtomicReference(Map(0 -> "hot", 1 -> "hot", 2 -> "warm"))
    withTiers(i => tiers.get()(i)): cluster =>
      val node = 0
      cluster.client().admin().indices().prepareCreate("leftover").setSettings(Settings.builder()
        .put(aspenIndex("hot")).put("index.routing.allocation.require._name", cluster.nodeName(node))).get()
      cluster.waitForGreen("leftover")
      cluster.nodeOf("leftover", 0) shouldBe node
      val bulk = cluster.client().prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.WAIT_UNTIL)
      for i <- 0 until Docs do
        bulk.add(new IndexRequest("leftover").id(i.toString).source(Map[String, Any]("n" -> i).asJava))
      bulk.get().hasFailures shouldBe false
      cluster.client().admin().indices().prepareFlush("leftover").setForce(true).setWaitIfOngoing(true).get()
      directory(cluster, node, "leftover").waitUntilLocal(60.seconds) shouldBe true
      val folder = mirrorFolder(cluster, node, "leftover")
      Files.isDirectory(folder) shouldBe true
      // Not the cluster manager while it restarts: the cluster keeps one
      if cluster.clusterManager == node then
        cluster.stopNode(node)
        cluster.startNode(node)
        settle(cluster, "leftover")
      cluster.clusterManager should not be node
      cluster.stopNode(node)
      tiers.updateAndGet(_.updated(node, "warm"))
      cluster.startNode(node)
      settle(cluster, "leftover")
      cluster.nodeOf("leftover", 0) shouldBe node
      directory(cluster, node, "leftover").localMirror shouldBe empty
      eventually(30.seconds, s"$folder deleted")(!Files.exists(folder))
      eventually(30.seconds, "the trash emptied")(isEmptyOrAbsent(trashFolder(cluster, node)))
      count(cluster, "leftover") shouldBe Docs

  atest("the cluster info records a mirrored shard's local size"):
    withTiers(plugins = Seq(classOf[MockInternalClusterInfoService.TestPlugin])): cluster =>
      create(cluster, "hot", "hot")
      create(cluster, "warm", "warm")
      directory(cluster, cluster.nodeOf("hot", 0), "hot").waitUntilLocal(60.seconds) shouldBe true
      val infoService = cluster.node(cluster.clusterManager).injector().getInstance(classOf[ClusterInfoService])
        .asInstanceOf[MockInternalClusterInfoService]
      val info = infoService.refresh()
      def size(index: String): Long =
        val routing = cluster.state.routingTable.index(index).shard(0).primaryShard
        Option(info.getShardSize(routing)).map(_.longValue).getOrElse(fail(s"no size for $routing"))
      size("hot") should be > 0L
      size("warm") shouldBe 0L

  /** `index`'s primary routing entry */
  private def primaryRouting(cluster: TestCluster, index: String) =
    cluster.state.routingTable.index(index).shard(0).primaryShard

  atest("serve-first off: a relocation to a hot node hands off only once the copy is local"):
    // The prepare-translog request of a recovery times out after this (1 minute by default): a wait there would fail
    // the recovery. The wait comes before the recovery contacts its source, so it holds past this
    val retry = Settings.builder().put("indices.recovery.internal_action_retry_timeout", "1s").build()
    withTiers(hot = serveFirstOff(), settings = retry): cluster =>
      create(cluster, "moving", "warm")
      val ids = fileIds(cluster, Warm, "moving")
      holdingDownloads(ids): hold =>
        cluster.client().admin().indices().prepareUpdateSettings("moving")
          .setSettings(Settings.builder().put("index.routing.allocation.require.temp", "hot")).get()
        eventually(30.seconds, "the shard relocating to a hot node")(primaryRouting(cluster, "moving").relocating())
        val relocation = primaryRouting(cluster, "moving").allocationId.getRelocationId
        eventually(30.seconds, "a download of the moved shard reaching the hold")(hold.held.get > 0)
        // Still relocating, to the same target, and searchable on its source, while the download is held
        val until = 4.seconds.fromNow
        while until.hasTimeLeft() do
          val routing = primaryRouting(cluster, "moving")
          withClue(s"$routing: "):
            routing.relocating() shouldBe true
            routing.currentNodeId shouldBe cluster.nodeId(Warm)
            routing.allocationId.getRelocationId shouldBe relocation
          Thread.sleep(100)
        count(cluster, "moving") shouldBe Docs
        hold.release()
        // The held downloads are retried after their back-off, then the hand-off completes: to the same target, so its
        // recovery never failed
        settle(cluster, "moving")
        val hot = cluster.nodeOf("moving", 0)
        Hot should contain(hot)
        primaryRouting(cluster, "moving").allocationId.getId shouldBe relocation
        directory(cluster, hot, "moving").waitUntilLocal(1.second) shouldBe true
        count(cluster, "moving") shouldBe Docs

  atest("serve-first off: at the time limit the copy serves anyway, with a warning"):
    withTiers(hot = serveFirstOff(2.seconds)): cluster =>
      create(cluster, "limited", "hot")
      val primary = cluster.nodeOf("limited", 0)
      directory(cluster, primary, "limited").waitUntilLocal(60.seconds) shouldBe true
      val ids = fileIds(cluster, primary, "limited")
      capturingWarnings: appender =>
        expectServedWarning(appender, cluster, "limited", "time limit")
        holdingDownloads(ids): hold =>
          // A new replica, on the other hot node
          cluster.client().admin().indices().prepareUpdateSettings("limited")
            .setSettings(Settings.builder().put("index.number_of_replicas", 1)).get()
          cluster.waitForGreen("limited", 30.seconds)
          hold.held.get should be > 0
          val replica = Hot.find(_ != primary).get
          directory(cluster, replica, "limited").waitUntilLocal(200.millis) shouldBe false
          count(cluster, "limited") shouldBe Docs
          appender.assertAllExpectationsMatched()
          succeed

  atest("serve-first off: the wait follows a dynamic update of the recovery activity timeout"):
    withTiers(hot = serveFirstOff()): cluster =>
      create(cluster, "capped", "hot")
      val primary = cluster.nodeOf("capped", 0)
      directory(cluster, primary, "capped").waitUntilLocal(60.seconds) shouldBe true
      val ids = fileIds(cluster, primary, "capped")
      // A minute and two seconds: the wait is capped at two seconds, not the 20 minutes of the node settings
      cluster.client().admin().cluster().prepareUpdateSettings()
        .setPersistentSettings(Settings.builder().put("indices.recovery.recovery_activity_timeout", "62s")).get()
      capturingWarnings: appender =>
        expectServedWarning(appender, cluster, "capped", "time limit")
        holdingDownloads(ids): hold =>
          cluster.client().admin().indices().prepareUpdateSettings("capped")
            .setSettings(Settings.builder().put("index.number_of_replicas", 1)).get()
          cluster.waitForGreen("capped", 30.seconds)
          hold.held.get should be > 0
          count(cluster, "capped") shouldBe Docs
          appender.assertAllExpectationsMatched()
          succeed

  atest("serve-first off never delays a promotion"):
    // A replica that served at its 1 s limit, its downloads still held, is promoted when its primary's node crashes.
    // (A replica that is local when the primary flushes a commit whose download is then held: the next test)
    withTiers(hot = serveFirstOff(1.second)): cluster =>
      // The primary on a hot node that is not the cluster manager, so the cluster keeps one through the crash
      val primary = Hot.find(_ != cluster.clusterManager).get
      val replica = Hot.find(_ != primary).get
      cluster.client().admin().indices().prepareCreate("promoted").setSettings(Settings.builder()
        .put(aspenIndex("hot")).put("index.routing.allocation.require._name", cluster.nodeName(primary))).get()
      cluster.waitForGreen("promoted")
      val bulk = cluster.client().prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.WAIT_UNTIL)
      for i <- 0 until Docs do
        bulk.add(new IndexRequest("promoted").id(i.toString).source(Map[String, Any]("n" -> i).asJava))
      bulk.get().hasFailures shouldBe false
      cluster.client().admin().indices().prepareFlush("promoted").setForce(true).setWaitIfOngoing(true).get()
      directory(cluster, primary, "promoted").waitUntilLocal(60.seconds) shouldBe true
      val ids = fileIds(cluster, primary, "promoted")
      holdingDownloads(ids): hold =>
        cluster.client().admin().indices().prepareUpdateSettings("promoted").setSettings(Settings.builder()
          .putNull("index.routing.allocation.require._name").put("index.number_of_replicas", 1)).get()
        cluster.waitForGreen("promoted", 30.seconds)
        directory(cluster, replica, "promoted").waitUntilLocal(200.millis) shouldBe false
        val crashed = System.nanoTime()
        cluster.crashNode(primary)
        val manager = cluster.clusterManager
        val deadline = 15.seconds.fromNow
        var written = false
        while !written do
          written =
            try
              cluster.client(manager).prepareIndex("promoted").setId("after").setSource(Map[String, Any]("n" -> -1)
                .asJava).setTimeout(TimeValue.timeValueSeconds(5)).get()
              true
            catch
              case e: Exception if deadline.hasTimeLeft() =>
                Thread.sleep(100)
                false
        val took = (System.nanoTime() - crashed).nanos
        info(s"promoted and written ${took.toMillis} ms after the crash began")
        took should be < 20.seconds
        cluster.nodeOf("promoted", 0) shouldBe replica
        hold.held.get should be > 0
        directory(cluster, replica, "promoted").waitUntilLocal(200.millis) shouldBe false
        cluster.client(manager).admin().indices().prepareRefresh("promoted").get()
        count(cluster, "promoted") shouldBe Docs + 1

  atest("serve-first off: a local replica promoted while the newest commit is held keeps every acknowledged write"):
    // The replica is local and started; then the primary flushes a new commit whose download to the replica is held,
    // and the primary's node crashes. The promoted engine must start from that newest commit, not the older one the
    // replica's mirror shows: its writer opens the newest, and its sequence numbers must agree (lucene-aspen shows the
    // newest commit once the write lock is taken)
    withTiers(hot = serveFirstOff()): cluster =>
      // The primary on a hot node that is not the cluster manager, so the cluster keeps one through the crash
      val primary = Hot.find(_ != cluster.clusterManager).get
      val replica = Hot.find(_ != primary).get
      cluster.client().admin().indices().prepareCreate("promoted").setSettings(Settings.builder()
        .put(aspenIndex("hot")).put("index.routing.allocation.require._name", cluster.nodeName(primary))).get()
      cluster.waitForGreen("promoted")

      def write(from: Int, until: Int): Unit =
        val bulk = cluster.client().prepareBulk().setRefreshPolicy(WriteRequest.RefreshPolicy.WAIT_UNTIL)
        for i <- from until until do
          bulk.add(new IndexRequest("promoted").id(i.toString).source(Map[String, Any]("n" -> i).asJava))
        val response = bulk.get()
        withClue(response.buildFailureMessage()):
          response.hasFailures shouldBe false
        cluster.client().admin().indices().prepareFlush("promoted").setForce(true).setWaitIfOngoing(true).get()

      write(0, Docs)
      directory(cluster, primary, "promoted").waitUntilLocal(60.seconds) shouldBe true
      cluster.client().admin().indices().prepareUpdateSettings("promoted").setSettings(Settings.builder()
        .putNull("index.routing.allocation.require._name").put("index.number_of_replicas", 1)).get()
      cluster.waitForGreen("promoted", 30.seconds)
      directory(cluster, replica, "promoted").waitUntilLocal(60.seconds) shouldBe true
      val before = fileIds(cluster, primary, "promoted")
      holdingDownloads(id => !before.contains(id)): hold =>
        write(Docs, Docs + 50)
        eventually(30.seconds, "a download of the new commit reaching the hold")(hold.held.get > 0)
        cluster.crashNode(primary)
        val manager = cluster.clusterManager
        // The promoted primary takes writes. Each attempt is bounded: a promotion that hangs fails the test
        val deadline = 30.seconds.fromNow
        var written = false
        while !written do
          written =
            try
              cluster.client(manager).prepareIndex("promoted").setId("after").setSource(Map[String, Any]("n" -> -1)
                .asJava).setTimeout(TimeValue.timeValueSeconds(5)).execute()
                .actionGet(10, java.util.concurrent.TimeUnit.SECONDS)
              true
            catch
              case e: Exception if deadline.hasTimeLeft() =>
                Thread.sleep(100)
                false
        cluster.nodeOf("promoted", 0) shouldBe replica
        cluster.client(manager).admin().indices().prepareRefresh("promoted").get()
        // Every acknowledged document is searchable
        val hits = cluster.client(manager).prepareSearch("promoted").setSize(2 * Docs).setTrackTotalHits(true).get()
          .getHits
        val expected = (0 until Docs + 50).map(_.toString).toSet + "after"
        hits.getHits.map(_.getId).toSet shouldBe expected
        hits.getTotalHits.value() shouldBe expected.size

  atest("serve-first off: a hot replica whose downloads the free-space floor holds keeps showing new writes"):
    // The floor is the high disk watermark: an absolute one larger than any disk holds every download back. The flood
    // stage stays at one byte, so no index is made read-only
    def thresholds(enabled: Boolean): Settings =
      Settings.builder()
        .put("cluster.routing.allocation.disk.threshold_enabled", enabled)
        .put("cluster.routing.allocation.disk.watermark.low", "1000tb")
        .put("cluster.routing.allocation.disk.watermark.high", "1000tb")
        .put("cluster.routing.allocation.disk.watermark.flood_stage", "1b")
        .build()
    withTiers(hot = serveFirstOff()): cluster =>
      create(cluster, "floored", "hot")
      val primary = cluster.nodeOf("floored", 0)
      val replica = Hot.find(_ != primary).get
      cluster.client().admin().indices().prepareUpdateSettings("floored")
        .setSettings(Settings.builder().put("index.number_of_replicas", 1)).get()
      cluster.waitForGreen("floored", 30.seconds)
      val replicaDir = directory(cluster, replica, "floored")
      replicaDir.waitUntilLocal(60.seconds) shouldBe true
      cluster.client().admin().cluster().prepareUpdateSettings().setPersistentSettings(thresholds(true)).get()

      def countOnReplica: Long =
        cluster.client().prepareSearch("floored").setSize(0).setTrackTotalHits(true)
          .setPreference(s"_only_nodes:${cluster.nodeId(replica)}").get().getHits.getTotalHits.value()
      def write(from: Int, until: Int, flush: Boolean): Unit =
        val bulk = cluster.client().prepareBulk()
        for i <- from until until do
          bulk.add(new IndexRequest("floored").id(i.toString).source(Map[String, Any]("n" -> i).asJava))
        val response = bulk.get()
        withClue(response.buildFailureMessage()):
          response.hasFailures shouldBe false
        if flush then
          cluster.client().admin().indices().prepareFlush("floored").setForce(true).setWaitIfOngoing(true).get()
      def shows(expected: Long): Unit =
        eventually(30.seconds, s"the replica showing $expected documents"):
          cluster.client().admin().indices().prepareRefresh("floored").get()
          countOnReplica == expected

      // An NRT point, then a commit: each is shown at a refresh, read remotely while the floor holds its download
      write(Docs, Docs + 50, flush = false)
      shows(Docs + 50)
      write(Docs + 50, Docs + 100, flush = true)
      shows(Docs + 100)
      eventually(30.seconds, "the floor holding the replica's downloads")(replicaDir.localMirror.get.heldByFloor)
      replicaDir.waitUntilLocal(200.millis) shouldBe false
      // Once the floor is lifted the copy becomes local on its own: the mirror retries the held download after its
      // back-off. Nothing here lists, refreshes or waits on the replica's directory meanwhile (with no new write,
      // nothing else does either), so only the mirror's own retry can make it local
      cluster.client().admin().cluster().prepareUpdateSettings().setPersistentSettings(thresholds(false)).get()
      val mirror = replicaDir.localMirror.get
      eventually(90.seconds, "the replica's copy becoming local on its own"):
        mirror.shown.exists(_.files.values.forall(mirror.store.isLocal))
      mirror.heldByFloor shouldBe false
      replicaDir.waitUntilLocal(1.second) shouldBe true
      countOnReplica shouldBe Docs + 100
