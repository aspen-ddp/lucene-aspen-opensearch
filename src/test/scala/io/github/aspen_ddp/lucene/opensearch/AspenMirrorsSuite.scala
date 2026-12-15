package io.github.aspen_ddp.lucene.opensearch

import org.opensearch.cluster.routing.allocation.DiskThresholdSettings
import org.opensearch.common.settings.{ClusterSettings, Settings}
import org.opensearch.common.util.io.IOUtils
import org.opensearch.core.index.Index
import org.opensearch.core.index.shard.ShardId
import org.opensearch.index.shard.ShardPath
import org.scalatest.concurrent.Eventually
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers
import org.scalatest.time.{Seconds, Span}

import java.nio.file.attribute.{FileAttributeView, FileStoreAttributeView}
import java.nio.file.{FileStore, Files, Path}
import scala.jdk.CollectionConverters.*

class AspenMirrorsSuite extends AnyFunSuite with Matchers with Eventually:
  private val GiB = 1024L * 1024 * 1024

  /** A file system of `total` bytes */
  private def fileStore(total: Long): FileStore = new FileStore:
    override def name(): String = "test"
    override def `type`(): String = "test"
    override def isReadOnly: Boolean = false
    override def getTotalSpace: Long = total
    override def getUsableSpace: Long = total
    override def getUnallocatedSpace: Long = total
    override def supportsFileAttributeView(t: Class[? <: FileAttributeView]): Boolean = false
    override def supportsFileAttributeView(n: String): Boolean = false
    override def getFileStoreAttributeView[V <: FileStoreAttributeView](t: Class[V]): V = null.asInstanceOf[V]
    override def getAttribute(attribute: String): Object = null

  private def thresholds(low: String, high: String, flood: String, enabled: Boolean = true): DiskThresholdSettings =
    new DiskThresholdSettings(
      Settings.builder()
        .put(DiskThresholdSettings.CLUSTER_ROUTING_ALLOCATION_DISK_THRESHOLD_ENABLED_SETTING.getKey, enabled)
        .put(DiskThresholdSettings.CLUSTER_ROUTING_ALLOCATION_LOW_DISK_WATERMARK_SETTING.getKey, low)
        .put(DiskThresholdSettings.CLUSTER_ROUTING_ALLOCATION_HIGH_DISK_WATERMARK_SETTING.getKey, high)
        .put(DiskThresholdSettings.CLUSTER_ROUTING_ALLOCATION_DISK_FLOOD_STAGE_WATERMARK_SETTING.getKey, flood)
        .build(),
      new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS))

  private def withShardPath[T](body: ShardPath => T): T =
    val root = Files.createTempDirectory("aspen-mirrors")
    try
      val dataPath = Files.createDirectories(root.resolve("uuid").resolve("0"))
      body(new ShardPath(false, dataPath, dataPath, new ShardId(new Index("aspen-index", "uuid"), 0)))
    finally AspenMirrorsSuite.rm(root)

  private def entries(dir: Path): Seq[String] =
    val s = Files.list(dir)
    try s.iterator.asScala.map(_.getFileName.toString).toSeq
    finally s.close()

  test("the mirror folder is aspen-mirror under the shard's data path"):
    withShardPath: path =>
      AspenMirrors.Folder shouldBe "aspen-mirror"
      AspenMirrors.folder(path) shouldBe path.getDataPath.resolve("aspen-mirror")

  test("floorBytes: a 90% high watermark keeps 10% of the file system's total free"):
    AspenMirrors.floorBytes(thresholds("85%", "90%", "95%"), fileStore(1000 * GiB)) shouldBe 100 * GiB

  test("floorBytes: a 0.9 ratio is the same as 90%"):
    AspenMirrors.floorBytes(thresholds("0.85", "0.9", "0.95"), fileStore(1000 * GiB)) shouldBe 100 * GiB

  test("floorBytes: an absolute high watermark is used as is"):
    AspenMirrors.floorBytes(thresholds("60gb", "50gb", "40gb"), fileStore(1000 * GiB)) shouldBe 50 * GiB

  test("floorBytes: no floor when disk thresholds are disabled"):
    AspenMirrors.floorBytes(thresholds("85%", "90%", "95%", enabled = false), fileStore(1000 * GiB)) shouldBe 0L

  test("floorBytes follows a dynamic update of the high watermark"):
    val clusterSettings = new ClusterSettings(Settings.EMPTY, ClusterSettings.BUILT_IN_CLUSTER_SETTINGS)
    val t = new DiskThresholdSettings(Settings.EMPTY, clusterSettings)
    AspenMirrors.floorBytes(t, fileStore(1000 * GiB)) shouldBe 100 * GiB
    clusterSettings.applySettings(Settings.builder()
      .put(DiskThresholdSettings.CLUSTER_ROUTING_ALLOCATION_LOW_DISK_WATERMARK_SETTING.getKey, "70%")
      .put(DiskThresholdSettings.CLUSTER_ROUTING_ALLOCATION_HIGH_DISK_WATERMARK_SETTING.getKey, "80%")
      .build())
    AspenMirrors.floorBytes(t, fileStore(1000 * GiB)) shouldBe 200 * GiB

  test("deleteLeftover removes a mirror folder with files, at once from the shard's view"):
    withShardPath: path =>
      val folder = AspenMirrors.folder(path)
      val nested = Files.createDirectories(folder.resolve("index-id"))
      Files.write(nested.resolve("file-1"), Array.fill[Byte](1024)(1))
      Files.write(nested.resolve("mirror.lock"), Array.emptyByteArray)
      AspenMirrors.deleteLeftover(path)
      assert(!Files.exists(folder))
      // The rest is removed in the background
      eventually(timeout(Span(10, Seconds))):
        entries(path.getDataPath).filter(_.startsWith(AspenMirrors.Folder)) shouldBe empty

  test("deleteLeftover tolerates a shard without a mirror folder"):
    withShardPath: path =>
      AspenMirrors.deleteLeftover(path)
      assert(!Files.exists(AspenMirrors.folder(path)))

  test("deleteLeftover removes the trash a crash left behind"):
    withShardPath: path =>
      val trash = Files.createDirectories(path.getDataPath.resolve(s"${AspenMirrors.Folder}.deleting-crashed"))
      Files.write(trash.resolve("file-1"), Array.fill[Byte](16)(1))
      Files.createDirectories(path.getDataPath.resolve("index"))
      AspenMirrors.deleteLeftover(path)
      eventually(timeout(Span(10, Seconds))):
        entries(path.getDataPath) shouldBe Seq("index")

  test("a hot shard's mirror: under its folder, never waiting on open, serve-first as set, the watermark's floor"):
    withShardPath: path =>
      val t = thresholds("60gb", "50gb", "40gb")
      val m = AspenMirrors.mirrorOptions(serveFirst = true, t)(path)
      m.path shouldBe os.Path(AspenMirrors.folder(path))
      m.waitOnOpen shouldBe false
      m.showBeforeLocal shouldBe true
      m.minFreeBytes() shouldBe 50 * GiB
      AspenMirrors.mirrorOptions(serveFirst = false, t)(path).showBeforeLocal shouldBe false

object AspenMirrorsSuite:
  /** Removes `root`, retrying while `AspenMirrors` deletes a leftover mirror under it in the background: a file it
    * deletes first fails `IOUtils.rm`
    */
  def rm(root: Path): Unit =
    def attempt(left: Int): Unit =
      try IOUtils.rm(root)
      catch
        case _: java.io.IOException if left > 0 =>
          Thread.sleep(100)
          attempt(left - 1)
    attempt(50)
