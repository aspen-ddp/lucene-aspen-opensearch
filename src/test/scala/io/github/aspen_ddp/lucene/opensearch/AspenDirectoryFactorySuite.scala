package io.github.aspen_ddp.lucene.opensearch

import io.github.aspen_ddp.lucene.{AspenDirectory, AspenIndex, IndexConfig}
import org.apache.lucene.store.{Directory, IOContext, NativeFSLockFactory}
import org.opensearch.cluster.metadata.IndexMetadata
import org.opensearch.common.settings.Settings
import org.opensearch.common.util.io.IOUtils
import org.opensearch.core.index.Index
import org.opensearch.core.index.shard.ShardId
import org.opensearch.index.IndexSettings
import org.opensearch.index.shard.ShardPath
import org.opensearch.test.IndexSettingsModule

import java.nio.file.{Files, Path}
import scala.concurrent.Future
import scala.util.Try

class AspenDirectoryFactorySuite extends AspenOpenSearchSuite:
  private def node: AspenNode =
    new AspenNode(client, IndexConfig(poolAllocatorId, poolAllocatorId, 4096), AspenNode.directoryOptions("node-1"))(
      using executionContext)

  private def factory(n: Option[AspenNode]): AspenDirectoryFactory = AspenDirectoryFactory(() => n)

  private def indexSettings(uuid: String): IndexSettings = IndexSettingsModule.newIndexSettings(
    new Index("aspen-index", uuid),
    Settings.builder()
      .put(AspenEnginePlugin.Enabled.getKey, true)
      .put(IndexMetadata.SETTING_INDEX_UUID, uuid)
      .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
      .build(),
    AspenEnginePlugin.Enabled)

  /** Runs `body` with the shard path of shard `shard` of index `uuid` over a temp dir, then deletes the dir */
  private def withShardPath[T](uuid: String, shard: Int)(body: ShardPath => T): T =
    val root = Files.createTempDirectory("aspen-shard-path")
    try
      val dataPath = Files.createDirectories(root.resolve(uuid).resolve(shard.toString))
      body(new ShardPath(false, dataPath, dataPath, new ShardId(new Index("aspen-index", uuid), shard)))
    finally IOUtils.rm(root)

  private def closing[T](dirs: Directory*)(body: => T): T =
    try body
    finally dirs.foreach(d => Try(d.close()))

  private def uuid(): String = s"u-${java.util.UUID.randomUUID()}"

  atest("newDirectory creates the shard's Aspen index under opensearch/<uuid>/<n>"):
    for
      _ <- blockingly:
        withShardPath("u1", 3): path =>
          val dir = factory(Some(node)).newDirectory(indexSettings("u1"), path)
          closing(dir):
            assert(dir.isInstanceOf[AspenDirectory])
            dir.asInstanceOf[AspenDirectory].index.name shouldBe "opensearch/u1/3"
      index <- AspenIndex.open(client, "opensearch/u1/3")(using executionContext)
    yield index.name shouldBe "opensearch/u1/3"

  atest("newDirectory reopens an existing index without wiping it"):
    val u = uuid()
    blockingly:
      withShardPath(u, 0): path =>
        val f = factory(Some(node))
        val first = f.newDirectory(indexSettings(u), path)
        closing(first):
          val out = first.createOutput("kept", IOContext.DEFAULT)
          out.writeInt(42)
          out.close()
        val second = f.newDirectory(indexSettings(u), path)
        closing(second):
          second.listAll() should contain("kept")

  atest("two racing newDirectory calls both succeed on one index"):
    val u = uuid()
    val f = factory(Some(node))
    val root = Files.createTempDirectory("aspen-shard-path")
    val dataPath = Files.createDirectories(root.resolve(u).resolve("0"))
    val path = new ShardPath(false, dataPath, dataPath, new ShardId(new Index("aspen-index", u), 0))
    // Closing blocks on the directories' futures, so it runs off the test's own execution context
    Future.sequence(Seq.fill(2)(blockingly(f.newDirectory(indexSettings(u), path)))).flatMap: dirs =>
      blockingly:
        closing(dirs*):
          IOUtils.rm(root)
          dirs.map(_.asInstanceOf[AspenDirectory].index.id).distinct.size shouldBe 1

  atest("newDirectory without a node fails naming aspen.client.config"):
    blockingly:
      withShardPath("u2", 0): path =>
        val e = intercept[IllegalStateException](factory(None).newDirectory(indexSettings("u2"), path))
        e.getMessage should include("aspen.client.config")

  test("newFSDirectory is not supported, naming the store type"):
    val e = intercept[UnsupportedOperationException]:
      factory(None).newFSDirectory(Path.of("/nonexistent"), NativeFSLockFactory.INSTANCE, indexSettings("u3"))
    e.getMessage should include(AspenStoreSettings.StoreType)

  test("isDataRemote is true"):
    assert(factory(None).isDataRemote(indexSettings("u4")))

  atest("the directory's options carry the node id as holder and lockWait = leaseExpiry + leaseRenewInterval"):
    val u = uuid()
    blockingly:
      withShardPath(u, 1): path =>
        val dir = factory(Some(node)).newDirectory(indexSettings(u), path).asInstanceOf[AspenDirectory]
        closing(dir):
          dir.options.holder shouldBe "node-1"
          dir.options.lockWait shouldBe (dir.options.leaseExpiry + dir.options.leaseRenewInterval)

  test("the plugin's directory factory is registered under the aspen store type"):
    val factories = AspenEnginePlugin().getDirectoryFactories
    assert(factories.get(AspenStoreSettings.StoreType).isInstanceOf[AspenDirectoryFactory])
