package io.github.aspen_ddp.lucene.opensearch

import io.github.aspen_ddp.lucene.{AspenDirectory, AspenIndex, IndexConfig, MirrorOptions}
import org.apache.lucene.document.{Document, Field, StringField}
import org.apache.lucene.index.{IndexWriter, IndexWriterConfig}
import org.apache.lucene.store.{ByteBuffersDirectory, Directory, FilterDirectory, IOContext, NativeFSLockFactory}
import org.opensearch.Version
import org.opensearch.cluster.metadata.IndexMetadata
import org.opensearch.common.settings.Settings
import org.opensearch.common.util.io.IOUtils
import org.opensearch.core.index.Index
import org.opensearch.core.index.shard.ShardId
import org.opensearch.index.IndexSettings
import org.opensearch.index.shard.ShardPath
import org.opensearch.test.IndexSettingsModule

import java.io.IOException
import java.nio.file.{Files, Path}
import java.util.concurrent.{CountDownLatch, TimeUnit}
import scala.concurrent.duration.*
import scala.concurrent.{Future, Promise}
import scala.util.Try

class AspenDirectoryFactorySuite extends AspenOpenSearchSuite:
  private def node: AspenNode =
    new AspenNode(client, IndexConfig(poolAllocatorId, poolAllocatorId, 4096), AspenNode.directoryOptions("node-1"))(
      using executionContext)

  /** A hot node: each shard's mirror options from `mirror` */
  private def hotNode(mirror: ShardPath => MirrorOptions): AspenNode =
    new AspenNode(client, IndexConfig(poolAllocatorId, poolAllocatorId, 4096), AspenNode.directoryOptions("node-1"),
      mirror = Some(mirror))(using executionContext)

  /** A hot node's mirror under the shard's folder, with the free-space floor `floor` */
  private def hotNode(floor: Long = 0L): AspenNode =
    hotNode(sp => MirrorOptions(os.Path(AspenMirrors.folder(sp)), minFreeBytes = () => floor))

  private def factory(n: Option[AspenNode]): AspenDirectoryFactory = AspenDirectoryFactory(_ => n)

  private def settings(uuid: String): Settings = Settings.builder()
    .put(AspenEnginePlugin.Enabled.getKey, true)
    .put(IndexMetadata.SETTING_INDEX_UUID, uuid)
    .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
    .put(IndexMetadata.SETTING_NUMBER_OF_SHARDS, 8)
    .build()

  private def indexSettings(uuid: String): IndexSettings = IndexSettingsModule.newIndexSettings(
    new Index("aspen-index", uuid), settings(uuid), AspenEnginePlugin.Enabled)

  /** The settings of index `uuid`, closed */
  private def closedIndexSettings(uuid: String): IndexSettings = IndexSettingsModule.newIndexSettings(
    IndexMetadata.builder("aspen-index")
      .settings(Settings.builder().put(settings(uuid)).put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT))
      .state(IndexMetadata.State.CLOSE)
      .build(),
    AspenEnginePlugin.Enabled)

  /** Commits one document to shard `path` of index `uuid` through a remote directory */
  private def commitDoc(uuid: String, path: ShardPath): Unit =
    val dir = factory(Some(node)).newDirectory(indexSettings(uuid), path)
    closing(dir):
      val writer = new IndexWriter(dir, new IndexWriterConfig())
      try
        val doc = new Document()
        doc.add(new StringField("id", "1", Field.Store.YES))
        writer.addDocument(doc)
        writer.commit()
      finally writer.close()

  /** Leaves a mirror folder with a file under shard `path`, as a node that was hot leaves it */
  private def leaveMirror(path: ShardPath): Path =
    val folder = AspenMirrors.folder(path)
    Files.write(Files.createDirectories(folder.resolve("old-index-id")).resolve("file-1"), Array.fill[Byte](64)(1))
    folder

  /** Runs `body` with the shard path of shard `shard` of index `uuid` over a temp dir, then deletes the dir */
  private def withShardPath[T](uuid: String, shard: Int)(body: ShardPath => T): T =
    val root = Files.createTempDirectory("aspen-shard-path")
    try body(AspenMirrorsSuite.shardPath(root, uuid, shard))
    finally AspenMirrorsSuite.cleanUp(root)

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
    val path = AspenMirrorsSuite.shardPath(root, u, 0)
    // Closing blocks on the directories' futures, so it runs off the test's own execution context
    Future.sequence(Seq.fill(2)(blockingly(f.newDirectory(indexSettings(u), path)))).flatMap: dirs =>
      blockingly:
        closing(dirs*):
          AspenMirrorsSuite.cleanUp(root)
          dirs.map(_.asInstanceOf[AspenDirectory].index.id).distinct.size shouldBe 1

  atest("newDirectory without a node fails naming aspen.client.config"):
    blockingly:
      withShardPath("u2", 0): path =>
        val e = intercept[IllegalStateException](factory(None).newDirectory(indexSettings("u2"), path))
        e.getMessage should include("aspen.client.config")

  atest("newDirectory fails within its open timeout when opening hangs, and closes a directory opened later"):
    val late = Promise[Directory]()
    val f = AspenDirectoryFactory(_ => Some(node), openTimeout = 500.millis, openDirectory = (_, _, _) => late.future)
    blockingly:
      withShardPath("u-hang", 0): path =>
        val start = System.nanoTime()
        val e = intercept[IOException](f.newDirectory(indexSettings("u-hang"), path))
        val took = (System.nanoTime() - start).nanos
        e.getMessage should include("opensearch/u-hang/0")
        e.getMessage should include("did not finish within 500 milliseconds")
        took should be >= 500.millis
        took should be < 3.seconds
        // The open completing after the timeout: its directory, and the lease it holds, are released
        val closed = CountDownLatch(1)
        late.success(new FilterDirectory(new ByteBuffersDirectory()):
          override def close(): Unit =
            closed.countDown()
            super.close())
        assert(closed.await(5, TimeUnit.SECONDS))

  test("the cluster applier thread's bounds stay well within cluster.follower_lag.timeout (90 s)"):
    AspenDirectoryFactory.ConnectWait shouldBe 2.seconds
    AspenDirectoryFactory.OpenTimeout shouldBe 10.seconds

  test("newFSDirectory is not supported, naming the store type"):
    val e = intercept[UnsupportedOperationException]:
      factory(None).newFSDirectory(Path.of("/nonexistent"), NativeFSLockFactory.INSTANCE, indexSettings("u3"))
    e.getMessage should include(AspenStoreSettings.StoreType)

  test("isStoreShared is true"):
    assert(factory(None).isStoreShared(indexSettings("u5")))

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

  atest("a hot node opens a mirror under <shard path>/aspen-mirror, returning while its download is held back"):
    val u = uuid()
    blockingly:
      withShardPath(u, 0): path =>
        commitDoc(u, path)
        // The node asks to wait on open, and the floor holds every download back: the factory never waits
        val held = hotNode(sp => MirrorOptions(os.Path(AspenMirrors.folder(sp)), waitOnOpen = true,
          minFreeBytes = () => Long.MaxValue))
        val start = System.nanoTime()
        val dir = AspenDirectoryFactory(_ => Some(held), openTimeout = 5.seconds).newDirectory(indexSettings(u), path)
        closing(dir):
          (System.nanoTime() - start).nanos should be < 5.seconds
          val aspen = dir.asInstanceOf[AspenDirectory]
          val mirror = aspen.options.mirror.getOrElse(fail("the hot node's directory has no mirror"))
          mirror.path shouldBe os.Path(AspenMirrors.folder(path))
          mirror.waitOnOpen shouldBe false
          assert(Files.isDirectory(AspenMirrors.folder(path)))
          aspen.listAll().exists(_.startsWith("segments_")) shouldBe true
          aspen.localBytes shouldBe 0L

  atest("a warm node opens remote and deletes a leftover mirror folder"):
    val u = uuid()
    blockingly:
      withShardPath(u, 0): path =>
        val folder = leaveMirror(path)
        val dir = factory(Some(node)).newDirectory(indexSettings(u), path).asInstanceOf[AspenDirectory]
        closing(dir):
          dir.options.mirror shouldBe None
          assert(!Files.exists(folder))

  atest("a closed index on a hot node opens remote and deletes a leftover mirror folder"):
    val u = uuid()
    blockingly:
      withShardPath(u, 0): path =>
        val folder = leaveMirror(path)
        val dir = factory(Some(hotNode())).newDirectory(closedIndexSettings(u), path).asInstanceOf[AspenDirectory]
        closing(dir):
          dir.options.mirror shouldBe None
          assert(!Files.exists(folder))

  atest("a leftover folder is never deleted while its mirror is open in this JVM"):
    val u = uuid()
    blockingly:
      withShardPath(u, 0): path =>
        val folder = AspenMirrors.folder(path)
        val hot = factory(Some(hotNode())).newDirectory(indexSettings(u), path)
        closing(hot):
          AspenMirrors.deleteLeftover(path)
          assert(Files.isDirectory(folder))
        AspenMirrors.deleteLeftover(path)
        assert(!Files.exists(folder))

  atest("a hot shard's open deletes the trash a crash left under the node's data path"):
    val u = uuid()
    blockingly:
      withShardPath(u, 0): path =>
        val trash = AspenMirrors.trash(path.getRootDataPath)
        Files.write(Files.createDirectories(trash.resolve("crashed")).resolve("file-1"), Array.fill[Byte](16)(1))
        val dir = factory(Some(hotNode())).newDirectory(indexSettings(u), path)
        closing(dir):
          val deadline = System.nanoTime() + 10.seconds.toNanos
          def left = { val s = Files.list(trash); try s.count() finally s.close() }
          while left > 0 && System.nanoTime() < deadline do Thread.sleep(50)
          left shouldBe 0L

  atest("localSizeInBytes reports the mirror's localBytes through the store's wrappers, and 0 otherwise"):
    val u = uuid()
    blockingly:
      withShardPath(u, 0): path =>
        commitDoc(u, path)
        val f = factory(Some(hotNode()))
        val dir = f.newDirectory(indexSettings(u), path).asInstanceOf[AspenDirectory]
        closing(dir):
          assert(dir.waitUntilLocal(30.seconds))
          dir.localBytes should be > 0L
          val wrapped = new FilterDirectory(new FilterDirectory(dir) {}) {}
          f.localSizeInBytes(indexSettings(u), wrapped) shouldBe dir.localBytes
          f.localSizeInBytes(indexSettings(u), new ByteBuffersDirectory()) shouldBe 0L

  test("the plugin's directory factory is registered under the aspen store type"):
    val factories = AspenEnginePlugin().getDirectoryFactories
    assert(factories.get(AspenStoreSettings.StoreType).isInstanceOf[AspenDirectoryFactory])
