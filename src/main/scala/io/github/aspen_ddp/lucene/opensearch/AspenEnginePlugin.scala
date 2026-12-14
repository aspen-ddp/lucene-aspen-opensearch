package io.github.aspen_ddp.lucene.opensearch

import io.github.aspen_ddp.aspen.cmdline.ClientSession
import org.opensearch.cluster.routing.allocation.decider.AllocationDecider
import org.opensearch.common.settings.ClusterSettings
import org.opensearch.cluster.NamedDiff
import org.opensearch.cluster.metadata.{AutoExpandReplicas, IndexMetadata, IndexNameExpressionResolver, Metadata}
import org.opensearch.cluster.service.ClusterService
import org.opensearch.common.settings.{Setting, Settings}
import org.opensearch.core.common.io.stream.NamedWriteableRegistry
import org.opensearch.core.ParseField
import org.opensearch.core.xcontent.{NamedXContentRegistry, XContentParser}
import org.opensearch.env.{Environment, NodeEnvironment}
import org.opensearch.index.{IndexModule, IndexSettings}
import org.opensearch.index.shard.IndexSettingProvider
import org.opensearch.index.translog.TranslogProvider
import org.opensearch.plugins.{ClusterPlugin, EnginePlugin, IndexStorePlugin, Plugin}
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

/** Supplies the Aspen translog and the `aspen` store type to indices with `index.aspen.enabled`. The engine is
  * OpenSearch's own `InternalEngine`. See "`AspenEnginePlugin` and its setting" in
  * docs/superpowers/specs/2026-12-13-translog-provider-design.md and "Plugin shape" in
  * docs/superpowers/specs/2026-12-13-store-plugin-design.md
  */
class AspenEnginePlugin extends Plugin with EnginePlugin with IndexStorePlugin with ClusterPlugin:
  LinkageCheck.run()

  /** The node's connection to Aspen, set once by `createComponents`; `None` on a node without `aspen.client.config` */
  @volatile private var aspenConnection: Option[AspenNodeConnection] = None

  /** Runs connection attempts, and is the `ExecutionContext` of the node's directories */
  private lazy val aspenPool = Executors.newCachedThreadPool(AspenEnginePlugin.daemonThreads("aspen-node"))

  override def getSettings: java.util.List[Setting[?]] =
    (AspenEnginePlugin.Enabled +: AspenNodeSettings.all).asJava

  /** Validates the node settings (bad values fail startup) and starts connecting to Aspen in the background: an
    * unreachable Aspen system fails only Aspen shards, until it is reachable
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
      AspenNodeSettings.indexConfig(settings)
      val nodeId = nodeEnvironment.nodeId
      given ExecutionContext = ExecutionContext.fromExecutorService(aspenPool)
      val connection = AspenNodeConnection(
        () => newAspenNode(settings, environment, nodeId).getOrElse(throw new IllegalStateException(
          s"${AspenNodeSettings.ClientConfig.getKey} is not set")),
        aspenRetryFloor, aspenConnectWait)
      aspenConnection = Some(connection)
      connection.start()
    // On every node, whether or not it has a client: it acts only while the node is the elected cluster manager
    clusterService.addListener(new AspenIndexCleaner(clusterService, threadPool, () => aspenNode()))
    Collections.emptyList[Object]()

  /** The least time between a failed connection attempt and the next; tests shorten it */
  protected def aspenRetryFloor: FiniteDuration = 5.seconds

  /** How long a shard waits for a connection attempt in progress; tests shorten it */
  protected def aspenConnectWait: FiniteDuration = 30.seconds

  /** The node's Aspen client and shard index configuration, or `None` when `aspen.client.config` is empty. Opens the
    * client as Aspen's command-line client does, from the client config file (relative to the node's config directory);
    * blocks, and fails if Aspen cannot be reached. Runs on the plugin's pool, in the background of node startup and
    * again on demand after a failure. Tests override it to use an in-memory Aspen system's client
    */
  protected def newAspenNode(settings: Settings, environment: Environment, nodeId: String): Option[AspenNode] =
    val configFile = AspenNodeSettings.ClientConfig.get(settings)
    if configFile.isEmpty then
      None
    else
      val config = AspenNodeSettings.indexConfig(settings)
      val path = os.Path(environment.configDir.resolve(configFile).toAbsolutePath.normalize)
      val (client, network, _) = ClientSession.createAspenClient(ClientSession.open(path, None))
      // As Aspen's command-line client does: gives the network the client its pool and host lookups use. Without it,
      // nothing reaches a pool other than the bootstrap pool
      network.startIoThread(client)
      val release = () =>
        Try(client.shutdown())
        Try(network.shutdown(1.second))
        ()
      Some(new AspenNode(client, config, AspenNode.directoryOptions(nodeId), release)(
        using ExecutionContext.fromExecutorService(aspenPool)))

  /** The node's `AspenNode`, for whatever needs the node's Aspen client (shards, index deletion): `None` on a node
    * without `aspen.client.config`; otherwise waits up to `aspenConnectWait` for the connection, and fails
    * `IOException` if Aspen cannot be reached (see `AspenNodeConnection.node`)
    */
  def aspenNode(): Option[AspenNode] = aspenConnection.map(_.node())

  /** The `aspen` store type: an `AspenDirectory` per shard over the node's client */
  override def getDirectoryFactories: java.util.Map[String, IndexStorePlugin.DirectoryFactory] =
    Collections.singletonMap[String, IndexStorePlugin.DirectoryFactory](AspenStoreSettings.StoreType,
      AspenDirectoryFactory(() => aspenNode()))

  /** `AspenDeletions`, the cluster-state custom of Aspen indices awaiting deletion, and its diff */
  override def getNamedWriteables: java.util.List[NamedWriteableRegistry.Entry] =
    java.util.List.of(
      new NamedWriteableRegistry.Entry(classOf[Metadata.Custom], AspenDeletions.TYPE, AspenDeletions.read(_)),
      new NamedWriteableRegistry.Entry(classOf[NamedDiff[?]], AspenDeletions.TYPE, AspenDeletions.readDiff(_)))

  /** `AspenDeletions` as the gateway persists it */
  override def getNamedXContent: java.util.List[NamedXContentRegistry.Entry] =
    java.util.List.of(new NamedXContentRegistry.Entry(classOf[Metadata.Custom], new ParseField(AspenDeletions.TYPE),
      (p: XContentParser) => AspenDeletions.fromXContent(p)))

  /** Refuses relocating Aspen shards until replicas exist, see `AspenRelocationDecider` */
  override def createAllocationDeciders(settings: Settings, clusterSettings: ClusterSettings)
      : java.util.Collection[AllocationDecider] =
    Collections.singletonList[AllocationDecider](new AspenRelocationDecider)

  /** Releases the node's Aspen client if it connected, best-effort: nothing depends on it (crash-only) */
  override def close(): Unit =
    aspenConnection.foreach(_.close())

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

  override def getTranslogProvider(indexSettings: IndexSettings): Optional[TranslogProvider] =
    if AspenEnginePlugin.Enabled.get(indexSettings.getSettings) then
      Optional.of[TranslogProvider](AspenTranslogProvider())
    else
      Optional.empty[TranslogProvider]()

object AspenEnginePlugin:
  /** Daemon threads, so the node's Aspen work never holds the JVM up */
  private def daemonThreads(prefix: String): ThreadFactory = new ThreadFactory:
    private val count = AtomicInteger()

    override def newThread(r: Runnable): Thread =
      val t = new Thread(r, s"$prefix-${count.incrementAndGet()}")
      t.setDaemon(true)
      t

  val ReplicasMessage: String =
    "index.aspen.enabled requires index.number_of_replicas = 0: replicas of Aspen indices are not supported yet"
  val ResizeMessage: String = "an index.aspen.enabled index cannot be the target of shrink, split or clone yet"

  val AutoExpandMessage: String =
    "index.aspen.enabled requires index.auto_expand_replicas = false: replicas of Aspen indices are not supported yet"

  private val validator = new Setting.Validator[java.lang.Boolean]:
    override def validate(value: java.lang.Boolean): Unit = ()

    override def validate(value: java.lang.Boolean, settings: java.util.Map[Setting[?], Object]): Unit =
      if value.booleanValue then
        val replicas = settings.get(IndexMetadata.INDEX_NUMBER_OF_REPLICAS_SETTING).asInstanceOf[java.lang.Integer]
        if replicas.intValue > 0 then
          throw new IllegalArgumentException(ReplicasMessage)
        // Auto-expansion changes the replica count in cluster state without running validators, so it is refused
        if settings.get(IndexMetadata.INDEX_AUTO_EXPAND_REPLICAS_SETTING).asInstanceOf[AutoExpandReplicas].isEnabled then
          throw new IllegalArgumentException(AutoExpandMessage)

    override def settings(): java.util.Iterator[Setting[?]] =
      java.util.List.of[Setting[?]](IndexMetadata.INDEX_NUMBER_OF_REPLICAS_SETTING,
        IndexMetadata.INDEX_AUTO_EXPAND_REPLICAS_SETTING).iterator()

  /** Whether an index keeps its Lucene index and translog in Aspen; fixed at index creation */
  val Enabled: Setting[java.lang.Boolean] =
    Setting.boolSetting("index.aspen.enabled", false, validator, Setting.Property.IndexScope, Setting.Property.Final)
