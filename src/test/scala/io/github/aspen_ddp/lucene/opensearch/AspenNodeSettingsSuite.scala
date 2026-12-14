package io.github.aspen_ddp.lucene.opensearch

import io.github.aspen_ddp.aspen.client.{GroupObjectAllocatorId, PoolObjectAllocatorId}
import io.github.aspen_ddp.aspen.common.allocation_group.AllocationGroupId
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.lucene.IndexConfig
import org.opensearch.common.settings.Settings
import org.scalatest.funsuite.AnyFunSuite

import java.util.UUID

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
      "aspen.index.content_allocator", "aspen.index.chunk_size"))
    assert(AspenNodeSettings.ClientConfig.get(Settings.EMPTY) == "")
    assert(AspenNodeSettings.ChunkSize.get(Settings.EMPTY).getBytes == IndexConfig.DefaultChunkSize)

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
