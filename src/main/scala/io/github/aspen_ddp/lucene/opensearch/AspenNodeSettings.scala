package io.github.aspen_ddp.lucene.opensearch

import io.github.aspen_ddp.aspen.client.{GroupObjectAllocatorId, ObjectAllocatorId, PoolObjectAllocatorId}
import io.github.aspen_ddp.aspen.common.allocation_group.AllocationGroupId
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.lucene.{BlockCache, IndexConfig, PrewarmOptions}
import org.opensearch.common.unit.TimeValue
import org.opensearch.common.settings.{Setting, Settings}
import org.opensearch.core.common.unit.{ByteSizeUnit, ByteSizeValue}

import java.nio.file.Path
import java.util.UUID
import scala.concurrent.duration.*
import scala.util.Try

/** The node settings of the store plugin: the node's Aspen client, and where new shard indexes are created. Every node
  * that may host Aspen shards, or be elected cluster manager, needs the same values. See "One `AspenClient` per node" in
  * docs/superpowers/specs/2026-12-13-store-plugin-design.md
  */
object AspenNodeSettings:
  /** Path of an Aspen client config file, as Aspen's command-line client takes, under the node's config directory
    * (the only place OpenSearch lets a plugin read): relative paths resolve against it, and a path outside it fails node
    * startup (`clientConfigPath`). Empty: the node has no Aspen client and fails any Aspen shard placed on it
    */
  val ClientConfig: Setting[String] = Setting.simpleString("aspen.client.config", Setting.Property.NodeScope)

  /** The allocator of new shard indexes' metadata objects, as `pool:<uuid>` or `group:<uuid>` */
  val MetadataAllocator: Setting[String] =
    Setting.simpleString("aspen.index.metadata_allocator", Setting.Property.NodeScope)

  /** The allocator of new shard indexes' file contents, as `pool:<uuid>` or `group:<uuid>` */
  val ContentAllocator: Setting[String] =
    Setting.simpleString("aspen.index.content_allocator", Setting.Property.NodeScope)

  /** The chunk size of new shard indexes, 8mb (`IndexConfig`'s default) unless set; lucene-aspen caps it at the
    * content allocator's object size limit
    */
  val ChunkSize: Setting[ByteSizeValue] = Setting.byteSizeSetting("aspen.index.chunk_size",
    new ByteSizeValue(8, ByteSizeUnit.MB), new ByteSizeValue(1, ByteSizeUnit.BYTES),
    new ByteSizeValue(Int.MaxValue.toLong, ByteSizeUnit.BYTES), Setting.Property.NodeScope)

  /** The off-heap memory tier of the node's block cache (`BlockCache`'s `maxBytes`), 256mb
    * (`BlockCache.DefaultMaxBytes`) unless set. Set with neither cache setting, the node keeps lucene-aspen's
    * JVM-wide `BlockCache.shared`; either set gives the node its own cache (`AspenNodeCache`). Must be positive, and
    * within the JVM's direct memory limit
    */
  val CacheMemorySize: Setting[ByteSizeValue] = Setting.byteSizeSetting("aspen.cache.memory_size",
    new ByteSizeValue(BlockCache.DefaultMaxBytes, ByteSizeUnit.BYTES), new ByteSizeValue(1, ByteSizeUnit.BYTES),
    new ByteSizeValue(Long.MaxValue, ByteSizeUnit.BYTES), Setting.Property.NodeScope)

  /** The bound of the block cache's disk tier (`DiskCacheOptions.maxBytes`), under the node's first data path, on
    * data nodes only. `0b`, the default: no disk tier
    */
  val CacheDiskSize: Setting[ByteSizeValue] = Setting.byteSizeSetting("aspen.cache.disk_size",
    new ByteSizeValue(0, ByteSizeUnit.BYTES), new ByteSizeValue(0, ByteSizeUnit.BYTES),
    new ByteSizeValue(Long.MaxValue, ByteSizeUnit.BYTES), Setting.Property.NodeScope)

  private val DefaultPrewarm = PrewarmOptions()

  /** The most bytes one warm of a reader's new segments loads (`PrewarmOptions.maxBytes`), on primaries and replicas;
    * 64mb unless set. `0b` disables warming
    */
  val PrewarmMaxBytes: Setting[ByteSizeValue] = Setting.byteSizeSetting("aspen.prewarm.max_bytes",
    new ByteSizeValue(DefaultPrewarm.maxBytes, ByteSizeUnit.BYTES), new ByteSizeValue(0, ByteSizeUnit.BYTES),
    new ByteSizeValue(Long.MaxValue, ByteSizeUnit.BYTES), Setting.Property.NodeScope)

  /** How long one warm may hold up showing a reader (`PrewarmOptions.timeout`); 5s unless set. `0s` disables warming */
  val PrewarmTimeout: Setting[TimeValue] = Setting.timeSetting("aspen.prewarm.timeout",
    TimeValue.timeValueMillis(DefaultPrewarm.timeout.toMillis), TimeValue.ZERO, Setting.Property.NodeScope)

  def all: Seq[Setting[?]] = Seq(ClientConfig, MetadataAllocator, ContentAllocator, ChunkSize, CacheMemorySize,
    CacheDiskSize, PrewarmMaxBytes, PrewarmTimeout)

  /** The warming limits of the node's shard directories; the extensions are lucene-aspen's default list */
  def prewarmOptions(settings: Settings): PrewarmOptions =
    DefaultPrewarm.copy(maxBytes = PrewarmMaxBytes.get(settings).getBytes,
      timeout = PrewarmTimeout.get(settings).millis.millis)

  /** The keys of the block cache and warming settings that `settings` sets, in `all`'s order */
  def cacheSettingsSet(settings: Settings): Seq[String] =
    Seq(CacheMemorySize, CacheDiskSize, PrewarmMaxBytes, PrewarmTimeout).filter(_.exists(settings)).map(_.getKey)

  /** Parses `pool:<uuid>` or `group:<uuid>`; anything else is an `IllegalArgumentException` naming `key` */
  def parseAllocator(key: String, value: String): ObjectAllocatorId =
    def uuid(s: String): UUID = Try(UUID.fromString(s)).getOrElse(invalid)
    def invalid: Nothing =
      throw new IllegalArgumentException(s"$key must be pool:<uuid> or group:<uuid>, not \"$value\"")
    value match
      case s"pool:$id" => PoolObjectAllocatorId(PoolId(uuid(id)))
      case s"group:$id" => GroupObjectAllocatorId(AllocationGroupId(uuid(id)))
      case _ => invalid

  /** The absolute path of `aspen.client.config` in `settings`, resolved against `configDir`. Fails
    * `IllegalArgumentException` naming the setting if it is not under `configDir`, which is the only place OpenSearch
    * lets a plugin read files
    */
  def clientConfigPath(settings: Settings, configDir: Path): Path =
    val dir = configDir.toAbsolutePath.normalize
    val value = ClientConfig.get(settings)
    val path = dir.resolve(value).normalize
    if !path.startsWith(dir) || path == dir then
      throw new IllegalArgumentException(s"${ClientConfig.getKey} must name a file under the node's config directory " +
        s"($dir), the only place OpenSearch lets plugins read files, not \"$value\"")
    path

  /** The configuration of the shard indexes this node creates */
  def indexConfig(settings: Settings): IndexConfig =
    IndexConfig(parseAllocator(MetadataAllocator.getKey, MetadataAllocator.get(settings)),
      parseAllocator(ContentAllocator.getKey, ContentAllocator.get(settings)),
      ChunkSize.get(settings).getBytes.toInt)
