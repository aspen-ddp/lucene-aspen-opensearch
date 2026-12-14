package io.github.aspen_ddp.lucene.opensearch

import io.github.aspen_ddp.lucene.{AspenDirectory, BlockCache, IndexConfig, PrewarmOptions}
import org.opensearch.cluster.metadata.IndexMetadata
import org.opensearch.cluster.service.ClusterService
import org.opensearch.common.settings.{ClusterSettings, Settings}
import org.opensearch.common.util.io.IOUtils
import org.opensearch.core.index.Index
import org.opensearch.core.index.shard.ShardId
import org.opensearch.env.{Environment, NodeEnvironment, TestEnvironment}
import org.opensearch.index.IndexSettings
import org.opensearch.index.shard.ShardPath
import org.opensearch.plugins.IndexStorePlugin
import org.opensearch.test.IndexSettingsModule

import java.io.IOException
import java.nio.file.{Files, Path}
import java.util.concurrent.CountDownLatch
import java.util.concurrent.atomic.{AtomicBoolean, AtomicInteger}
import scala.concurrent.duration.*
import scala.util.Try

/** The plugin's connection to Aspen: an unreachable Aspen system does not stop the node, only its Aspen shards */
class AspenNodeConnectionSuite extends AspenOpenSearchSuite:
  /** A plugin whose connection attempts fail while `failing` is set, and otherwise use the test system's client */
  private class TestPlugin(failing: AtomicBoolean, attempts: AtomicInteger,
                           gate: CountDownLatch = CountDownLatch(0),
                           applierWait: FiniteDuration = 10.seconds,
                           retryFloor: FiniteDuration = 300.millis) extends AspenEnginePlugin:
    override protected def aspenRetryFloor: FiniteDuration = retryFloor
    override protected def aspenConnectWait: FiniteDuration = 10.seconds
    override protected def aspenApplierConnectWait: FiniteDuration = applierWait

    override protected def newAspenNode(settings: Settings, environment: Environment,
                                        nodeId: String): Option[AspenNode] =
      attempts.incrementAndGet()
      gate.await()
      if failing.get then
        throw new java.net.ConnectException("injected: Aspen is unreachable")
      Some(new AspenNode(client, IndexConfig(poolAllocatorId, poolAllocatorId, 4096),
        nodeDirectoryOptions(nodeId))(using executionContext))

  private def allocator: String = s"pool:${radicle.poolId.uuid}"

  /** Runs `body` with a plugin whose `createComponents` ran with `settings` on a fresh node environment */
  private def withPlugin[T](plugin: AspenEnginePlugin, settings: Settings.Builder = configured)
                           (body: (AspenEnginePlugin, String) => T): T =
    withPluginEnv(plugin, settings)((p, env) => body(p, env.nodeId))

  /** `withPlugin`, giving `body` the node environment, on `existingHome` if given (kept: the caller removes it) */
  private def withPluginEnv[T](plugin: AspenEnginePlugin, settings: Settings.Builder = configured,
                               existingHome: Option[Path] = None)
                              (body: (AspenEnginePlugin, NodeEnvironment) => T): T =
    val home = existingHome.getOrElse(Files.createTempDirectory("aspen-node-home"))
    // A seeded node id: OpenSearch's randomness otherwise needs its randomized test runner
    val s = settings.put(Environment.PATH_HOME_SETTING.getKey, home.toString)
      .put(NodeEnvironment.NODE_ID_SEED_SETTING.getKey, 42L).build()
    val env = TestEnvironment.newEnvironment(s)
    val nodeEnv = new NodeEnvironment(s, env)
    try
      // Never started: createComponents only registers the index cleaner on it
      val clusterService = new ClusterService(s, new ClusterSettings(s, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS), null)
      plugin.createComponents(null, clusterService, null, null, null, null, env, nodeEnv, null, null, null)
      body(plugin, nodeEnv)
    finally
      Try(plugin.close())
      Try(nodeEnv.close())
      if existingHome.isEmpty then
        IOUtils.rm(home)

  private def configured: Settings.Builder = Settings.builder()
    .put(AspenNodeSettings.ClientConfig.getKey, "aspen-client.yaml")
    .put(AspenNodeSettings.MetadataAllocator.getKey, allocator)
    .put(AspenNodeSettings.ContentAllocator.getKey, allocator)

  private def factoryOf(plugin: AspenEnginePlugin): IndexStorePlugin.DirectoryFactory =
    plugin.getDirectoryFactories.get(AspenStoreSettings.StoreType)

  /** Opens shard 0 of a fresh index through `factory` */
  private def newDirectory(factory: IndexStorePlugin.DirectoryFactory): AspenDirectory =
    val uuid = s"u-${java.util.UUID.randomUUID()}"
    val index = new Index("aspen-index", uuid)
    val settings = IndexSettingsModule.newIndexSettings(index,
      Settings.builder()
        .put(AspenEnginePlugin.Enabled.getKey, true)
        .put(IndexMetadata.SETTING_INDEX_UUID, uuid)
        .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
        .build(),
      AspenEnginePlugin.Enabled)
    val root = Files.createTempDirectory("aspen-shard-path")
    try
      val dataPath = Files.createDirectories(root.resolve(uuid).resolve("0"))
      factory.newDirectory(settings, new ShardPath(false, dataPath, dataPath, new ShardId(index, 0)))
        .asInstanceOf[AspenDirectory]
    finally IOUtils.rm(root)

  atest("createComponents finishes while Aspen is unreachable, and shards fail naming the reachability"):
    blockingly:
      withPlugin(TestPlugin(AtomicBoolean(true), AtomicInteger())): (plugin, _) =>
        val e = intercept[IOException](newDirectory(factoryOf(plugin)))
        e.getMessage should include("cannot reach the Aspen system")
        e.getMessage should include("aspen.client.config")
        e.getMessage should include("injected: Aspen is unreachable")

  atest("createComponents does not wait for the connection attempt"):
    val gate = CountDownLatch(1)
    val attempts = AtomicInteger()
    blockingly:
      withPlugin(TestPlugin(AtomicBoolean(false), attempts, gate)): (plugin, nodeId) =>
        // createComponents returned while the attempt is still blocked; a shard then waits for it
        gate.getCount shouldBe 1
        gate.countDown()
        val dir = newDirectory(factoryOf(plugin))
        try dir.options.holder shouldBe nodeId
        finally dir.close()

  atest("a shard waits at most the applier's connect wait (2 s) for an attempt that does not complete"):
    val gate = CountDownLatch(1)
    blockingly:
      try
        withPlugin(TestPlugin(AtomicBoolean(false), AtomicInteger(), gate, AspenDirectoryFactory.ConnectWait)):
          (plugin, _) =>
            val start = System.nanoTime()
            val e = intercept[IOException](newDirectory(factoryOf(plugin)))
            val took = (System.nanoTime() - start).nanos
            e.getMessage should include("cannot reach the Aspen system")
            e.getMessage should include("no connection within 2 seconds")
            took should be >= 2.seconds
            took should be < 5.seconds
      finally gate.countDown()

  atest("a client config file outside the node's config directory fails createComponents"):
    blockingly:
      val e = intercept[IllegalArgumentException]:
        withPlugin(TestPlugin(AtomicBoolean(false), AtomicInteger()),
          configured.put(AspenNodeSettings.ClientConfig.getKey, "/etc/aspen-client.yaml"))((_, _) => ())
      e.getMessage should include(AspenNodeSettings.ClientConfig.getKey)
      e.getMessage should include("config directory")

  atest("a failed attempt is not retried before the retry floor"):
    val failing = AtomicBoolean(true)
    val attempts = AtomicInteger()
    blockingly:
      withPlugin(TestPlugin(failing, attempts)): (plugin, _) =>
        intercept[IOException](newDirectory(factoryOf(plugin)))
        failing.set(false)
        intercept[IOException](newDirectory(factoryOf(plugin)))
        attempts.get shouldBe 1

  atest("once Aspen is reachable, a shard after the retry floor opens, its leases naming the node"):
    val failing = AtomicBoolean(true)
    val attempts = AtomicInteger()
    blockingly:
      withPlugin(TestPlugin(failing, attempts)): (plugin, nodeId) =>
        intercept[IOException](newDirectory(factoryOf(plugin)))
        failing.set(false)
        Thread.sleep(400)
        val dir = newDirectory(factoryOf(plugin))
        try
          dir.options.holder shouldBe nodeId
          attempts.get shouldBe 2
        finally dir.close()

  atest("a malformed allocator still fails createComponents"):
    blockingly:
      val e = intercept[IllegalArgumentException]:
        withPlugin(TestPlugin(AtomicBoolean(false), AtomicInteger()),
          configured.put(AspenNodeSettings.ContentAllocator.getKey, "nope"))((_, _) => ())
      e.getMessage should include(AspenNodeSettings.ContentAllocator.getKey)

  atest("a node without aspen.client.config has no Aspen node and fails shards naming the setting"):
    val attempts = AtomicInteger()
    blockingly:
      withPlugin(TestPlugin(AtomicBoolean(false), attempts), Settings.builder()): (plugin, _) =>
        plugin.aspenNode() shouldBe None
        val e = intercept[IllegalStateException](newDirectory(factoryOf(plugin)))
        e.getMessage should include("aspen.client.config")
        attempts.get shouldBe 0

  private def cacheFolder(env: NodeEnvironment): Path = env.nodeDataPaths()(0).resolve(AspenNodeCache.DiskFolder)

  atest("without cache settings shard directories use the shared cache"):
    blockingly:
      withPlugin(TestPlugin(AtomicBoolean(false), AtomicInteger())): (plugin, _) =>
        val dir = newDirectory(factoryOf(plugin))
        try
          dir.options.blockCache should be theSameInstanceAs BlockCache.shared
          dir.options.prewarm shouldBe PrewarmOptions()
        finally dir.close()

  atest("cache settings give shard directories the node's cache and warming limits"):
    blockingly:
      val s = configured.put("aspen.cache.memory_size", "16mb").put("aspen.cache.disk_size", "8mb")
        .put("aspen.prewarm.max_bytes", "1mb").put("aspen.prewarm.timeout", "1s")
      withPluginEnv(TestPlugin(AtomicBoolean(false), AtomicInteger()), s): (plugin, env) =>
        val dir = newDirectory(factoryOf(plugin))
        try
          dir.options.blockCache should not be theSameInstanceAs(BlockCache.shared)
          dir.options.blockCache.memoryStats.capacity shouldBe 16L * 1024 * 1024
          Files.isDirectory(cacheFolder(env)) shouldBe true
          dir.options.prewarm shouldBe PrewarmOptions(1024 * 1024, 1.second)
        finally dir.close()

  atest("a connection retry reuses the node's cache"):
    val failing = AtomicBoolean(true)
    blockingly:
      val plugin = TestPlugin(failing, AtomicInteger(), retryFloor = Duration.Zero)
      withPlugin(plugin, configured.put("aspen.cache.disk_size", "8mb")): (plugin, _) =>
        intercept[IOException](newDirectory(factoryOf(plugin)))
        failing.set(false)
        // The failed attempt's time is recorded just after it fails; until then a new shard does not retry
        val deadline = System.nanoTime() + 10.seconds.toNanos
        def reconnect(): AspenDirectory =
          try newDirectory(factoryOf(plugin))
          catch
            case _: IOException if System.nanoTime() < deadline =>
              Thread.sleep(10)
              reconnect()
        val first = reconnect()
        val second = newDirectory(factoryOf(plugin))
        try first.options.blockCache should be theSameInstanceAs second.options.blockCache
        finally
          first.close()
          second.close()

  atest("a new plugin on the same home reopens the disk tier"):
    blockingly:
      val home = Files.createTempDirectory("aspen-node-home")
      try
        val s = configured.put("aspen.cache.disk_size", "8mb")
        withPluginEnv(TestPlugin(AtomicBoolean(false), AtomicInteger()), s, Some(home)): (_, env) =>
          Files.isDirectory(cacheFolder(env)) shouldBe true
        withPluginEnv(TestPlugin(AtomicBoolean(false), AtomicInteger()), s, Some(home)): (plugin, _) =>
          val dir = newDirectory(factoryOf(plugin))
          try dir.options.blockCache.memoryStats.capacity shouldBe BlockCache.DefaultMaxBytes
          finally dir.close()
      finally IOUtils.rm(home)

  atest("a cluster-manager-only node builds no disk tier"):
    blockingly:
      val s = configured.put("aspen.cache.disk_size", "8mb").putList("node.roles", "cluster_manager")
      withPluginEnv(TestPlugin(AtomicBoolean(false), AtomicInteger()), s): (_, env) =>
        Files.exists(cacheFolder(env)) shouldBe false
