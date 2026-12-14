package io.github.aspen_ddp.lucene.opensearch

import io.github.aspen_ddp.lucene.{BlockCache, DiskCacheInUse, DiskCacheOptions}
import org.apache.logging.log4j.LogManager
import org.opensearch.common.settings.Settings

import java.io.IOException
import java.nio.file.Path

/** The node's block cache, built from its settings once per node (`AspenEnginePlugin.createComponents`): `None`, the
  * JVM-wide `BlockCache.shared` as before, unless `aspen.cache.memory_size` or `aspen.cache.disk_size` is set. See
  * docs/Design.md, "Caches and warming"
  */
object AspenNodeCache:
  private val log = LogManager.getLogger(AspenNodeCache.getClass)

  /** The disk tier's folder, under the node's first data path, beside OpenSearch's own file cache folder (`cache`) */
  val DiskFolder = "aspen-cache"

  /** The node's own cache, or `None` to keep `BlockCache.shared`. Fails `IllegalArgumentException` naming the setting
    * when the memory size exceeds `directMemoryMax` (the JVM's direct memory limit; 0 when unknown, skipping the
    * check), or when the disk tier cannot be opened (another cache holds it, an I/O failure)
    *
    * @param dataPath        the node's first data path, the disk tier's parent
    * @param dataNode        whether the node has the data role: only data nodes read blocks, so only they get a tier
    * @param directMemoryMax the JVM's direct memory limit in bytes, which the off-heap memory tier counts against
    */
  def build(settings: Settings, dataPath: Path, dataNode: Boolean, directMemoryMax: Long): Option[BlockCache] =
    val memoryKey = AspenNodeSettings.CacheMemorySize.getKey
    val diskKey = AspenNodeSettings.CacheDiskSize.getKey
    if !AspenNodeSettings.CacheMemorySize.exists(settings) && !AspenNodeSettings.CacheDiskSize.exists(settings) then
      None
    else
      val memory = AspenNodeSettings.CacheMemorySize.get(settings).getBytes
      val diskBytes = AspenNodeSettings.CacheDiskSize.get(settings).getBytes
      if directMemoryMax <= 0 then
        log.debug(s"The JVM's direct memory limit is unknown: $memoryKey ($memory bytes) is not checked against it")
      else if memory > directMemoryMax then
        throw new IllegalArgumentException(s"$memoryKey ($memory bytes) exceeds the JVM's direct memory limit " +
          s"($directMemoryMax bytes, -XX:MaxDirectMemorySize), which the off-heap block cache counts against")
      else if memory > directMemoryMax / 2 then
        log.warn(s"$memoryKey ($memory bytes) is over half the JVM's direct memory limit ($directMemoryMax bytes), " +
          "which Netty and other direct buffers share")
      val path = dataPath.resolve(DiskFolder)
      val disk =
        if diskBytes > 0 && dataNode then
          Some(DiskCacheOptions(os.Path(path.toAbsolutePath), diskBytes))
        else
          if diskBytes > 0 then
            log.info(s"$diskKey is ignored on a node without the data role: it reads no Aspen blocks")
          None
      try Some(new BlockCache(memory, disk))
      catch
        case e @ (_: DiskCacheInUse | _: IOException) =>
          throw new IllegalArgumentException(s"$diskKey: cannot open the block cache's disk tier at $path", e)
