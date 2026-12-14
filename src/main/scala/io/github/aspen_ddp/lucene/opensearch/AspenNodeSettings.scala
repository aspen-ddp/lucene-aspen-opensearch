package io.github.aspen_ddp.lucene.opensearch

import io.github.aspen_ddp.aspen.client.{GroupObjectAllocatorId, ObjectAllocatorId, PoolObjectAllocatorId}
import io.github.aspen_ddp.aspen.common.allocation_group.AllocationGroupId
import io.github.aspen_ddp.aspen.common.pool.PoolId
import io.github.aspen_ddp.lucene.IndexConfig
import org.opensearch.common.settings.{Setting, Settings}
import org.opensearch.core.common.unit.{ByteSizeUnit, ByteSizeValue}

import java.util.UUID
import scala.util.Try

/** The node settings of the store plugin: the node's Aspen client, and where new shard indexes are created. Every node
  * that may host Aspen shards, or be elected cluster manager, needs the same values. See "One `AspenClient` per node" in
  * docs/superpowers/specs/2026-12-13-store-plugin-design.md
  */
object AspenNodeSettings:
  /** Path of an Aspen client config file, as Aspen's command-line client takes; relative paths resolve against the
    * node's config directory. Empty: the node has no Aspen client and fails any Aspen shard placed on it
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

  def all: Seq[Setting[?]] = Seq(ClientConfig, MetadataAllocator, ContentAllocator, ChunkSize)

  /** Parses `pool:<uuid>` or `group:<uuid>`; anything else is an `IllegalArgumentException` naming `key` */
  def parseAllocator(key: String, value: String): ObjectAllocatorId =
    def uuid(s: String): UUID = Try(UUID.fromString(s)).getOrElse(invalid)
    def invalid: Nothing =
      throw new IllegalArgumentException(s"$key must be pool:<uuid> or group:<uuid>, not \"$value\"")
    value match
      case s"pool:$id" => PoolObjectAllocatorId(PoolId(uuid(id)))
      case s"group:$id" => GroupObjectAllocatorId(AllocationGroupId(uuid(id)))
      case _ => invalid

  /** The configuration of the shard indexes this node creates */
  def indexConfig(settings: Settings): IndexConfig =
    IndexConfig(parseAllocator(MetadataAllocator.getKey, MetadataAllocator.get(settings)),
      parseAllocator(ContentAllocator.getKey, ContentAllocator.get(settings)),
      ChunkSize.get(settings).getBytes.toInt)
