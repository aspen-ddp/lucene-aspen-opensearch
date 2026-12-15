package io.github.aspen_ddp.lucene.opensearch

import io.github.aspen_ddp.aspen.client.{GroupObjectAllocatorId, PoolObjectAllocatorId}
import io.github.aspen_ddp.aspen.common.allocation_group.AllocationGroupId
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.lucene.{IndexConfig, PrewarmOptions}
import org.opensearch.common.settings.Settings
import org.scalatest.funsuite.AnyFunSuite

import java.nio.file.Path
import java.util.UUID
import scala.concurrent.duration.*

class AspenNodeSettingsSuite extends AnyFunSuite:
  private val uuid = UUID.randomUUID()

  test("parseAllocator reads pool:<uuid>"):
    assert(AspenNodeSettings.parseAllocator("k", s"pool:$uuid") == PoolObjectAllocatorId(PoolId(uuid)))

  test("parseAllocator reads group:<uuid>"):
    assert(AspenNodeSettings.parseAllocator("k", s"group:$uuid") == GroupObjectAllocatorId(AllocationGroupId(uuid)))

  test("parseAllocator refuses other values, naming the key"):
    for v <- Seq("nope", "pool:not-a-uuid", "", s"disk:$uuid") do
      val e = intercept[IllegalArgumentException](AspenNodeSettings.parseAllocator("k", v))
      assert(e.getMessage.contains("k"), v)

  test("the settings are node-scoped with their documented keys and defaults"):
    assert(AspenNodeSettings.all.forall(_.hasNodeScope))
    assert(AspenNodeSettings.all.map(_.getKey) == Seq("aspen.client.config", "aspen.index.metadata_allocator",
      "aspen.index.content_allocator", "aspen.index.chunk_size", "aspen.cache.memory_size", "aspen.cache.disk_size",
      "aspen.prewarm.max_bytes", "aspen.prewarm.timeout", "aspen.node.tier", "aspen.mirror.serve_first",
      "aspen.mirror.wait_timeout"))
    assert(AspenNodeSettings.ClientConfig.get(Settings.EMPTY) == "")
    assert(AspenNodeSettings.ChunkSize.get(Settings.EMPTY).getBytes == IndexConfig.DefaultChunkSize)
    assert(AspenNodeSettings.CacheMemorySize.get(Settings.EMPTY).getBytes == 256L * 1024 * 1024)
    assert(AspenNodeSettings.CacheDiskSize.get(Settings.EMPTY).getBytes == 0L)
    assert(AspenNodeSettings.PrewarmMaxBytes.get(Settings.EMPTY).getBytes == 64L * 1024 * 1024)
    assert(AspenNodeSettings.PrewarmTimeout.get(Settings.EMPTY).millis == 5000L)

  test("the cache memory size must be positive"):
    val s = Settings.builder().put("aspen.cache.memory_size", "0b").build()
    intercept[IllegalArgumentException](AspenNodeSettings.CacheMemorySize.get(s))

  test("negative disk size and prewarm limits are refused"):
    for (key, setting) <- Seq("aspen.cache.disk_size" -> AspenNodeSettings.CacheDiskSize,
        "aspen.prewarm.max_bytes" -> AspenNodeSettings.PrewarmMaxBytes,
        "aspen.prewarm.timeout" -> AspenNodeSettings.PrewarmTimeout) do
      val s = Settings.builder().put(key, "-1").build()
      intercept[IllegalArgumentException](setting.get(s))

  test("prewarmOptions reads the limits"):
    val s = Settings.builder().put("aspen.prewarm.max_bytes", "1mb").put("aspen.prewarm.timeout", "2s").build()
    assert(AspenNodeSettings.prewarmOptions(s) == PrewarmOptions(1024 * 1024, 2.seconds))
    assert(AspenNodeSettings.prewarmOptions(Settings.EMPTY) == PrewarmOptions())
    val off = Settings.builder().put("aspen.prewarm.max_bytes", "0b").build()
    assert(!AspenNodeSettings.prewarmOptions(off).enabled)

  test("the hot tier settings default to a warm node serving first, waiting 20 minutes"):
    assert(AspenNodeSettings.NodeTier.get(Settings.EMPTY) == "warm")
    assert(!AspenNodeSettings.isHot(Settings.EMPTY))
    assert(AspenNodeSettings.isHot(Settings.builder().put("aspen.node.tier", "hot").build()))
    assert(AspenNodeSettings.MirrorServeFirst.get(Settings.EMPTY))
    assert(AspenNodeSettings.MirrorWaitTimeout.get(Settings.EMPTY).minutes == 20L)

  test("a node tier other than hot or warm is refused, naming the key"):
    val s = Settings.builder().put("aspen.node.tier", "lukewarm").build()
    val e = intercept[IllegalArgumentException](AspenNodeSettings.NodeTier.get(s))
    assert(e.getMessage.contains("aspen.node.tier"))

  test("a negative mirror wait is refused"):
    val s = Settings.builder().put("aspen.mirror.wait_timeout", "-1").build()
    intercept[IllegalArgumentException](AspenNodeSettings.MirrorWaitTimeout.get(s))

  test("effectiveWait is the wait capped one minute under the recovery activity timeout"):
    assert(AspenNodeSettings.effectiveWait(Settings.EMPTY) == 20.minutes)
    val long = Settings.builder().put("aspen.mirror.wait_timeout", "45m").build()
    assert(AspenNodeSettings.effectiveWait(long) == 29.minutes)
    val short = Settings.builder().put("indices.recovery.recovery_activity_timeout", "10m").build()
    assert(AspenNodeSettings.effectiveWait(short) == 9.minutes)
    val tiny = Settings.builder().put("indices.recovery.recovery_activity_timeout", "30s").build()
    assert(AspenNodeSettings.effectiveWait(tiny) == Duration.Zero)

  test("clientOnlySettingsSet names the cache, warming and hot tier settings a node sets, in order"):
    assert(AspenNodeSettings.clientOnlySettingsSet(Settings.EMPTY).isEmpty)
    val s = Settings.builder().put("aspen.prewarm.timeout", "2s").put("aspen.cache.memory_size", "16mb")
      .put("aspen.client.config", "aspen-client.yaml").build()
    assert(AspenNodeSettings.clientOnlySettingsSet(s) == Seq("aspen.cache.memory_size", "aspen.prewarm.timeout"))
    val hot = Settings.builder().put("aspen.mirror.wait_timeout", "1m").put("aspen.node.tier", "hot")
      .put("aspen.mirror.serve_first", false).build()
    assert(AspenNodeSettings.clientOnlySettingsSet(hot) ==
      Seq("aspen.node.tier", "aspen.mirror.serve_first", "aspen.mirror.wait_timeout"))

  test("indexConfig builds the shard indexes' configuration from the settings"):
    val s = Settings.builder()
      .put("aspen.index.metadata_allocator", s"pool:$uuid")
      .put("aspen.index.content_allocator", s"group:$uuid")
      .put("aspen.index.chunk_size", "1mb")
      .build()
    assert(AspenNodeSettings.indexConfig(s) ==
      IndexConfig(PoolObjectAllocatorId(PoolId(uuid)), GroupObjectAllocatorId(AllocationGroupId(uuid)), 1024 * 1024))

  test("indexConfig without allocators fails naming the setting"):
    val e = intercept[IllegalArgumentException](AspenNodeSettings.indexConfig(Settings.EMPTY))
    assert(e.getMessage.contains("aspen.index.metadata_allocator"))

  test("the plugin registers the node settings"):
    assert(AspenNodeSettings.all.forall(AspenEnginePlugin().getSettings.contains))

  test("clientConfigPath resolves a relative path against the config directory"):
    val dir = Path.of("/srv/node/config")
    val s = Settings.builder().put(AspenNodeSettings.ClientConfig.getKey, "aspen/client.yaml").build()
    assert(AspenNodeSettings.clientConfigPath(s, dir) == dir.resolve("aspen/client.yaml"))
    val abs = Settings.builder().put(AspenNodeSettings.ClientConfig.getKey, "/srv/node/config/c.yaml").build()
    assert(AspenNodeSettings.clientConfigPath(abs, dir) == dir.resolve("c.yaml"))

  test("clientConfigPath refuses a path outside the config directory, naming the setting"):
    val dir = Path.of("/srv/node/config")
    for v <- Seq("/etc/aspen.yaml", "../aspen.yaml", "a/../../aspen.yaml", ".") do
      val s = Settings.builder().put(AspenNodeSettings.ClientConfig.getKey, v).build()
      val e = intercept[IllegalArgumentException](AspenNodeSettings.clientConfigPath(s, dir))
      assert(e.getMessage.contains("aspen.client.config"), v)
