package io.github.aspen_ddp.lucene.opensearch

import io.github.aspen_ddp.aspen.client.AspenClient
import io.github.aspen_ddp.lucene.{DirectoryOptions, IndexConfig}
import org.opensearch.common.settings.{Setting, Settings}
import org.opensearch.env.Environment

import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import scala.concurrent.ExecutionContext
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

/** `AspenEnginePlugin` for in-process test clusters: a node's `AspenNode` is built over the in-memory Aspen system that
  * the node setting `aspen.test.system` names in `TestAspenSystems`, instead of a client opened from
  * `aspen.client.config`. That setting must still be non-empty (any value) for the plugin to connect at all, and the
  * `aspen.index.*` allocator settings must parse: `TestCluster` sets them. The index configuration and options come
  * from the registry, with leases naming the node's id. Releasing a node never shuts down the shared client
  */
class TestAspenPlugin extends AspenEnginePlugin:
  override def getSettings: java.util.List[Setting[?]] =
    (super.getSettings.asScala.toSeq :+ TestAspenPlugin.SystemSetting).asJava

  override protected def newAspenNode(settings: Settings, environment: Environment, nodeId: String): Option[AspenNode] =
    val system = TestAspenSystems.get(TestAspenPlugin.SystemSetting.get(settings))
    Some(new AspenNode(system.client, system.config, system.options.copy(holder = nodeId))(
      using system.executionContext))

  override protected def aspenRetryFloor: FiniteDuration = 200.millis

  override protected def aspenConnectWait: FiniteDuration = 10.seconds

object TestAspenPlugin:
  /** The id, in `TestAspenSystems`, of the in-memory Aspen system the node uses */
  val SystemSetting: Setting[String] = Setting.simpleString("aspen.test.system", Setting.Property.NodeScope)

/** The in-memory Aspen systems test clusters' nodes use, by id: global, as each node's plugin is instantiated by
  * OpenSearch and finds its system only through its settings
  */
object TestAspenSystems:
  /** A registered system: its client, the configuration of shard indexes created in it, the directories' options
    * (`holder` is replaced by each node's id), and the `ExecutionContext` of the nodes' directories
    */
  final case class System(client: AspenClient, config: IndexConfig, options: DirectoryOptions,
                          executionContext: ExecutionContext)

  private val systems = new ConcurrentHashMap[String, System]()

  /** Registers a system, returning its id for `aspen.test.system`. The directories run on `ec`: in an
    * `AspenOpenSearchSuite`, the suite's `executionContext`, the one the in-memory system itself runs on
    */
  def register(client: AspenClient, config: IndexConfig, options: DirectoryOptions)(using ec: ExecutionContext)
      : String =
    val id = UUID.randomUUID().toString
    systems.put(id, System(client, config, options, ec))
    id

  def get(id: String): System =
    val s = systems.get(id)
    if s == null then
      throw new IllegalStateException(s"No in-memory Aspen system registered as \"$id\"")
    s

  /** Forgets a system once its cluster is closed */
  def unregister(id: String): Unit = systems.remove(id)
