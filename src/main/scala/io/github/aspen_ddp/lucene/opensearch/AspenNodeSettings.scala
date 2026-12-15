package io.github.aspen_ddp.lucene.opensearch

import io.github.aspen_ddp.aspen.client.{GroupObjectAllocatorId, ObjectAllocatorId, PoolObjectAllocatorId}
import io.github.aspen_ddp.aspen.common.allocation_group.AllocationGroupId
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.lucene.{BlockCache, IndexConfig, PrewarmOptions}
import org.opensearch.common.unit.TimeValue
import org.opensearch.common.settings.{Setting, Settings}
import org.opensearch.indices.recovery.RecoverySettings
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

  /** The node's tier: `hot` nodes keep a full local mirror of the shards they host, `warm` nodes (the default) read
    * from Aspen through the block cache. Must be `hot` or `warm`
    */
  val NodeTier: Setting[String] = new Setting[String]("aspen.node.tier", "warm", (value: String) =>
    if value == "hot" || value == "warm" then value
    else throw new IllegalArgumentException(s"aspen.node.tier must be hot or warm, not \"$value\""),
    Setting.Property.NodeScope)

  /** Whether a hot node's shard copy serves before its local mirror is complete, reading what is not yet local from
    * Aspen while it downloads; true unless set. When false, mirrors show only commits and refreshes that are local,
    * and a new hot copy waits for its local copy before it serves (`AspenServeFirstWait`), within the limits below.
    *
    * '''Serve-first off is a preference, not a guarantee.''' Operators may read `aspen.mirror.serve_first: false` as
    * "a hot copy never serves until it is fully local". It does not mean that:
    *  - ''A bounded wait.'' A peer recovery target on a hot node (a new replica, or a relocation target) waits for its
    *    local copy before its recovery contacts its source, but at most `effectiveWait`: `aspen.mirror.wait_timeout`
    *    (20 minutes by default, about 120 GB at 100 MB/s), capped at one minute under
    *    `indices.recovery.recovery_activity_timeout` (30 minutes by default), past which OpenSearch fails a recovery
    *    that shows no activity. Raising the wait past that cap needs `indices.recovery.recovery_activity_timeout`
    *    raised too. Without a bound, a shard larger than the node's free space, a download held back by the disk
    *    floor or a slow Aspen system would leave a relocation or a new replica stuck for good, with nothing to show
    *    the operator but a recovery that never ends.
    *  - ''Serve, not fail, at the limit.'' Past the wait, or as soon as the free-space floor (the high disk watermark)
    *    holds the download back, the copy serves anyway, reading what is not local from Aspen as every warm copy
    *    does, and logs one warning naming the shard, about how many bytes are still remote, and why. Failing the
    *    recovery instead would be retried `index.allocation.max_retries` times, each retry meeting the same download
    *    and disk, then leave the shard unassigned until `_cluster/reroute?retry_failed`: a new replica would leave
    *    the index yellow. Remote reads are always correct, so serving is the safer failure. Likewise, while the
    *    floor holds a serving hot replica's downloads back, it shows each refresh at once, reading remotely, rather
    *    than staying on an old point.
    *  - ''Never on promotion or a primary's recovery.'' A promoted replica, a primary recovering after a restart and a
    *    lost primary allocated on another node never wait, whatever the setting: until a promotion finishes the shard
    *    takes no writes, and until a primary's recovery finishes it serves nothing (it is red), so a wait of up to 20
    *    minutes would turn a failover of seconds into an outage. Only new replicas and relocation targets wait, while
    *    the existing copy keeps serving.
    *
    * A waiting recovery holds its node's incoming recovery slot (and, for a relocation, the source's outgoing slot)
    * for up to the wait, throttling other recoveries on those nodes. See "Serve-first off is a preference, not a
    * guarantee" in docs/Design.md
    */
  val MirrorServeFirst: Setting[java.lang.Boolean] =
    Setting.boolSetting("aspen.mirror.serve_first", true, Setting.Property.NodeScope)

  /** The longest a new replica or relocation target on a hot node waits for its local copy with serve-first off; 20m
    * unless set. `effectiveWait` caps it at one minute under `indices.recovery.recovery_activity_timeout`
    */
  val MirrorWaitTimeout: Setting[TimeValue] = Setting.timeSetting("aspen.mirror.wait_timeout",
    TimeValue.timeValueMinutes(20), TimeValue.ZERO, Setting.Property.NodeScope)

  def all: Seq[Setting[?]] = Seq(ClientConfig, MetadataAllocator, ContentAllocator, ChunkSize, CacheMemorySize,
    CacheDiskSize, PrewarmMaxBytes, PrewarmTimeout, NodeTier, MirrorServeFirst, MirrorWaitTimeout)

  def isHot(settings: Settings): Boolean = NodeTier.get(settings) == "hot"

  /** The wait of serve-first off: `aspen.mirror.wait_timeout`, at most one minute under
    * `indices.recovery.recovery_activity_timeout` (which fails a recovery idle that long), and at least 0
    */
  def effectiveWait(settings: Settings): FiniteDuration =
    effectiveWait(MirrorWaitTimeout.get(settings),
      RecoverySettings.INDICES_RECOVERY_ACTIVITY_TIMEOUT_SETTING.get(settings))

  /** As `effectiveWait(settings)`, from `aspen.mirror.wait_timeout` and the current
    * `indices.recovery.recovery_activity_timeout` (a dynamic setting)
    */
  def effectiveWait(waitTimeout: TimeValue, activityTimeout: TimeValue): FiniteDuration =
    math.max(0L, math.min(waitTimeout.millis, activityTimeout.millis - 60000L)).millis

  /** The warming limits of the node's shard directories; the extensions are lucene-aspen's default list */
  def prewarmOptions(settings: Settings): PrewarmOptions =
    DefaultPrewarm.copy(maxBytes = PrewarmMaxBytes.get(settings).getBytes,
      timeout = PrewarmTimeout.get(settings).millis.millis)

  /** The keys of the block cache, warming and hot tier settings that `settings` sets, in `all`'s order: those that
    * mean nothing on a node without an Aspen client
    */
  def clientOnlySettingsSet(settings: Settings): Seq[String] =
    Seq(CacheMemorySize, CacheDiskSize, PrewarmMaxBytes, PrewarmTimeout, NodeTier, MirrorServeFirst,
      MirrorWaitTimeout).filter(_.exists(settings)).map(_.getKey)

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
