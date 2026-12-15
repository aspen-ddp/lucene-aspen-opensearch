package io.github.aspen_ddp.lucene.opensearch

import io.github.aspen_ddp.aspen.cmdline.ClientSession
import io.github.aspen_ddp.lucene.{BlockCache, DirectoryOptions, MirrorOptions, PrewarmOptions}
import org.apache.logging.log4j.LogManager
import org.opensearch.cluster.NamedDiff
import org.opensearch.cluster.node.DiscoveryNode
import org.opensearch.monitor.jvm.JvmInfo
import org.opensearch.cluster.metadata.{IndexMetadata, IndexNameExpressionResolver, Metadata}
import org.opensearch.cluster.routing.allocation.DiskThresholdSettings
import org.opensearch.cluster.service.ClusterService
import org.opensearch.common.settings.{Setting, Settings}
import org.opensearch.core.common.io.stream.NamedWriteableRegistry
import org.opensearch.core.ParseField
import org.opensearch.core.xcontent.{NamedXContentRegistry, XContentParser}
import org.opensearch.env.{Environment, NodeEnvironment}
import org.opensearch.index.{IndexModule, IndexSettings}
import org.opensearch.index.engine.EngineFactory
import org.opensearch.index.shard.{IndexSettingProvider, ShardPath}
import org.opensearch.index.translog.TranslogProvider
import org.opensearch.plugins.{EnginePlugin, IndexStorePlugin, Plugin}
import org.opensearch.repositories.RepositoriesService
import org.opensearch.script.ScriptService
import org.opensearch.threadpool.ThreadPool
import org.opensearch.transport.client.Client
import org.opensearch.watcher.ResourceWatcherService

import java.util.concurrent.{Executors, ThreadFactory}
import java.util.concurrent.atomic.AtomicInteger
import java.util.function.Supplier
import java.util.{Collections, Optional}
import scala.concurrent.ExecutionContext
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*
import scala.util.Try

/** Supplies the Aspen translog and the `aspen` store type to indices with `index.aspen.enabled`. Their engines come
  * from `AspenEngineFactory`: `AspenPrimaryEngine` on a primary, `AspenReplicaEngine` on a read-only replica. See "`AspenEnginePlugin` and its setting" in
  * docs/superpowers/specs/2026-12-13-translog-provider-design.md and "Plugin shape" in
  * docs/superpowers/specs/2026-12-13-store-plugin-design.md
  */
class AspenEnginePlugin extends Plugin with EnginePlugin with IndexStorePlugin:
  LinkageCheck.run()

  /** The node's connection to Aspen, set once by `createComponents`; `None` on a node without `aspen.client.config` */
  @volatile private var aspenConnection: Option[AspenNodeConnection] = None

  /** The node's own block cache (`Some(None)`: `BlockCache.shared`) and warming limits, set once by `createComponents`
    * on a node with `aspen.client.config`; built there, not per connection attempt, as a retry would find the disk
    * tier's lock held by the failed attempt's cache
    */
  @volatile private var nodeCache: Option[(Option[BlockCache], PrewarmOptions)] = None

  /** On a hot node with `aspen.client.config`, each shard's mirror (`AspenMirrors.mirrorOptions`), set once by
    * `createComponents`; `None` on a warm node
    */
  @volatile private var nodeMirror: Option[ShardPath => MirrorOptions] = None

  /** Runs connection attempts, and is the `ExecutionContext` of the node's directories */
  private lazy val aspenPool = Executors.newCachedThreadPool(AspenEnginePlugin.daemonThreads("aspen-node"))

  /** `aspenPool` as an `ExecutionContext` that logs uncaught failures through log4j, not to stderr */
  private lazy val aspenContext: ExecutionContext =
    ExecutionContext.fromExecutorService(aspenPool, AspenEnginePlugin.reportFailure)

  override def getSettings: java.util.List[Setting[?]] =
    (AspenEnginePlugin.Enabled +: AspenNodeSettings.all).asJava

  /** Validates the node settings (bad values, and a client config file outside the config directory, fail startup),
    * builds the node's block cache (`AspenNodeCache`: a memory size over the JVM's direct memory limit, or a disk tier
    * that cannot be opened, fails startup), on a hot node its shards' mirror policy (whose free-space floor follows the
    * cluster's high disk watermark, through a `DiskThresholdSettings` that tracks its dynamic updates) and starts
    * connecting to Aspen in the background: an unreachable Aspen system fails only Aspen shards, until it is
    * reachable. On a node without `aspen.client.config` the cache, warming and hot tier settings have no effect, and a
    * warning names those set
    */
  override def createComponents(client: Client, clusterService: ClusterService, threadPool: ThreadPool,
                                resourceWatcherService: ResourceWatcherService, scriptService: ScriptService,
                                xContentRegistry: NamedXContentRegistry, environment: Environment,
                                nodeEnvironment: NodeEnvironment, namedWriteableRegistry: NamedWriteableRegistry,
                                indexNameExpressionResolver: IndexNameExpressionResolver,
                                repositoriesServiceSupplier: Supplier[RepositoriesService])
      : java.util.Collection[Object] =
    val settings = environment.settings
    if AspenNodeSettings.ClientConfig.get(settings).nonEmpty then
      AspenNodeSettings.clientConfigPath(settings, environment.configDir)
      AspenNodeSettings.indexConfig(settings)
      val nodeId = nodeEnvironment.nodeId
      nodeCache = Some((AspenNodeCache.build(settings, nodeEnvironment.nodeDataPaths()(0),
        DiscoveryNode.isDataNode(settings), JvmInfo.jvmInfo().getMem.getDirectMemoryMax.getBytes),
        AspenNodeSettings.prewarmOptions(settings)))
      if AspenNodeSettings.isHot(settings) then
        val thresholds = new DiskThresholdSettings(clusterService.getSettings, clusterService.getClusterSettings)
        nodeMirror = Some(AspenMirrors.mirrorOptions(AspenNodeSettings.MirrorServeFirst.get(settings), thresholds))
      // Leftover mirrors a crash left in the trash, deleted in the background
      AspenMirrors.sweepTrash(nodeEnvironment.nodeDataPaths().toSeq)
      given ExecutionContext = aspenContext
      val connection = AspenNodeConnection(
        () => newAspenNode(settings, environment, nodeId).getOrElse(throw new IllegalStateException(
          s"${AspenNodeSettings.ClientConfig.getKey} is not set")),
        aspenRetryFloor, aspenConnectWait)
      aspenConnection = Some(connection)
      connection.start()
    else
      val unused = AspenNodeSettings.clientOnlySettingsSet(settings)
      if unused.nonEmpty then
        AspenEnginePlugin.log.warn(s"${unused.mkString(", ")} ignored: ${AspenNodeSettings.ClientConfig.getKey} " +
          "is not set, so this node opens no Aspen shards")
    // On every node, whether or not it has a client: it acts only while the node is the elected cluster manager
    clusterService.addListener(new AspenIndexCleaner(clusterService, threadPool, () => aspenNode()))
    Collections.emptyList[Object]()

  /** The least time between a failed connection attempt and the next; tests shorten it */
  protected def aspenRetryFloor: FiniteDuration = 5.seconds

  /** How long `aspenNode()` waits for a connection attempt in progress, off the cluster applier thread (index deletion,
    * on the `generic` pool); tests shorten it
    */
  protected def aspenConnectWait: FiniteDuration = 30.seconds

  /** How long a shard's `newDirectory`, on the cluster applier thread, waits for a connection attempt in progress
    * (`AspenDirectoryFactory.ConnectWait`); tests change it
    */
  protected def aspenApplierConnectWait: FiniteDuration = AspenDirectoryFactory.ConnectWait

  /** How long a shard's `newDirectory`, on the cluster applier thread, may take to open or create its Aspen index and
    * open its directory (`AspenDirectoryFactory.OpenTimeout`); tests change it
    */
  protected def aspenOpenTimeout: FiniteDuration = AspenDirectoryFactory.OpenTimeout

  /** The node's Aspen client and shard index configuration, or `None` when `aspen.client.config` is empty. Opens the
    * client as Aspen's command-line client does, from the client config file (under the node's config directory);
    * blocks, and fails if Aspen cannot be reached. Runs on the plugin's pool, in the background of node startup and
    * again on demand after a failure. Tests override it to use an in-memory Aspen system's client
    */
  protected def newAspenNode(settings: Settings, environment: Environment, nodeId: String): Option[AspenNode] =
    val configFile = AspenNodeSettings.ClientConfig.get(settings)
    if configFile.isEmpty then
      None
    else
      val config = AspenNodeSettings.indexConfig(settings)
      val path = os.Path(AspenNodeSettings.clientConfigPath(settings, environment.configDir))
      val (client, network, _) = ClientSession.createAspenClient(ClientSession.open(path, None))
      val release = () =>
        Try(client.shutdown())
        Try(network.shutdown(1.second))
        ()
      // Released if anything from here fails, or each retry would leak a client and its QUIC network
      try
        // As Aspen's command-line client does: gives the network the client its pool and host lookups use. Without it,
        // nothing reaches a pool other than the bootstrap pool
        network.startIoThread(client)
        Some(new AspenNode(client, config, nodeDirectoryOptions(nodeId), release, nodeMirrorOptions)(
          using aspenContext))
      catch
        case e: Throwable =>
          release()
          throw e

  /** The options of the node's shard directories: leases naming `nodeId`, the node's block cache (or
    * `BlockCache.shared`) and its warming limits. Fails `IllegalStateException` before `createComponents` has built
    * them
    */
  protected final def nodeDirectoryOptions(nodeId: String): DirectoryOptions =
    val (cache, prewarm) = nodeCache.getOrElse(throw new IllegalStateException(
      "the node's block cache is built by createComponents, on a node with aspen.client.config"))
    AspenNode.directoryOptions(nodeId, cache.getOrElse(BlockCache.shared), prewarm)

  /** On a hot node, each shard's mirror (`AspenNode.mirror`); `None` on a warm node, and before `createComponents` */
  protected final def nodeMirrorOptions: Option[ShardPath => MirrorOptions] = nodeMirror

  /** The node's `AspenNode`, for what needs the node's Aspen client off the cluster applier thread (index deletion):
    * `None` on a node without `aspen.client.config`; otherwise waits up to `aspenConnectWait` for the connection, and
    * fails `IOException` if Aspen cannot be reached (see `AspenNodeConnection.node`)
    */
  def aspenNode(): Option[AspenNode] = aspenConnection.map(_.node())

  /** As `aspenNode()`, waiting up to `within` for the connection */
  private def aspenNode(within: FiniteDuration): Option[AspenNode] = aspenConnection.map(_.node(within))

  /** The `aspen` store type: an `AspenDirectory` per shard over the node's client, within the cluster applier
    * thread's bounds (`aspenApplierConnectWait`, `aspenOpenTimeout`)
    */
  override def getDirectoryFactories: java.util.Map[String, IndexStorePlugin.DirectoryFactory] =
    Collections.singletonMap[String, IndexStorePlugin.DirectoryFactory](AspenStoreSettings.StoreType,
      AspenDirectoryFactory(aspenNode(_), aspenApplierConnectWait, aspenOpenTimeout))

  /** `AspenDeletions`, the cluster-state custom of Aspen indices awaiting deletion, and its diff */
  override def getNamedWriteables: java.util.List[NamedWriteableRegistry.Entry] =
    java.util.List.of(
      new NamedWriteableRegistry.Entry(classOf[Metadata.Custom], AspenDeletions.TYPE, AspenDeletions.read(_)),
      new NamedWriteableRegistry.Entry(classOf[NamedDiff[?]], AspenDeletions.TYPE, AspenDeletions.readDiff(_)))

  /** `AspenDeletions` as the gateway persists it */
  override def getNamedXContent: java.util.List[NamedXContentRegistry.Entry] =
    java.util.List.of(new NamedXContentRegistry.Entry(classOf[Metadata.Custom], new ParseField(AspenDeletions.TYPE),
      (p: XContentParser) => AspenDeletions.fromXContent(p)))

  /** Releases the node's Aspen client if it connected, then closes the node's own block cache (never
    * `BlockCache.shared`), best-effort: nothing depends on either (crash-only; a dead process's disk tier lock is
    * dropped by the OS)
    */
  override def close(): Unit =
    aspenConnection.foreach(_.close())
    nodeCache.flatMap(_._1).foreach(c => Try(c.close()))

  /** Makes `index.aspen.enabled` select the `aspen` store type, see `AspenStoreSettings` */
  override def getAdditionalIndexSettingProviders: java.util.Collection[IndexSettingProvider] =
    Collections.singletonList(AspenStoreSettings.provider)

  /** Refuses a shrink, split or clone target: `index.resize.source.uuid` is added to the new index's settings after the
    * request's settings are validated, so no setting validator sees it, but `MetadataCreateIndexService` creates a
    * temporary `IndexService` from the final settings (through `IndicesService`, which calls this) before it publishes
    * the index, so throwing here fails the resize request
    */
  override def onIndexModule(indexModule: IndexModule): Unit =
    val settings = indexModule.getSettings
    AspenStoreSettings.check(settings)
    if AspenEnginePlugin.Enabled.get(settings) && IndexMetadata.INDEX_RESIZE_SOURCE_UUID.get(settings).nonEmpty then
      throw new IllegalArgumentException(AspenEnginePlugin.ResizeMessage)

  /** The engine factory of Aspen indices; any other index keeps the default */
  override def getEngineFactory(indexSettings: IndexSettings): Optional[EngineFactory] =
    if AspenEnginePlugin.Enabled.get(indexSettings.getSettings) then
      Optional.of[EngineFactory](new AspenEngineFactory)
    else
      Optional.empty[EngineFactory]()

  override def getTranslogProvider(indexSettings: IndexSettings): Optional[TranslogProvider] =
    if AspenEnginePlugin.Enabled.get(indexSettings.getSettings) then
      Optional.of[TranslogProvider](AspenTranslogProvider())
    else
      Optional.empty[TranslogProvider]()

object AspenEnginePlugin:
  private val log = LogManager.getLogger(classOf[AspenEnginePlugin])

  /** Logs a failure no callback of the plugin's pool handled */
  private def reportFailure(e: Throwable): Unit = log.warn("Uncaught failure in the Aspen plugin's thread pool", e)

  /** Daemon threads, so the node's Aspen work never holds the JVM up */
  private def daemonThreads(prefix: String): ThreadFactory = new ThreadFactory:
    private val count = AtomicInteger()

    override def newThread(r: Runnable): Thread =
      val t = new Thread(r, s"$prefix-${count.incrementAndGet()}")
      t.setDaemon(true)
      t

  val ResizeMessage: String = "an index.aspen.enabled index cannot be the target of shrink, split or clone yet"

  /** Whether an index keeps its Lucene index and translog in Aspen; fixed at index creation */
  val Enabled: Setting[java.lang.Boolean] =
    Setting.boolSetting("index.aspen.enabled", false, Setting.Property.IndexScope, Setting.Property.Final)
