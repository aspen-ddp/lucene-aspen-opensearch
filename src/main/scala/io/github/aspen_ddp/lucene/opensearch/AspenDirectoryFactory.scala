package io.github.aspen_ddp.lucene.opensearch

import io.github.aspen_ddp.lucene.{AspenDirectory, AspenIndex, IndexNameInUse, NoSuchIndex}
import org.apache.lucene.store.{Directory, LockFactory}
import org.opensearch.index.IndexSettings
import org.opensearch.index.shard.ShardPath
import org.opensearch.plugins.IndexStorePlugin

import java.io.IOException
import java.nio.file.Path
import scala.concurrent.{Await, ExecutionContext, Future}

/** The `aspen` store type's directory factory: each shard's directory is an `AspenDirectory` on the Aspen index named
  * `opensearch/<index UUID>/<shard number>`, opened, or created if there is none, over the node's `AspenClient`.
  * Whether the shard is new or restarting is OpenSearch's recovery's call, not this one's. See "Shard to Aspen index" in
  * docs/superpowers/specs/2026-12-13-store-plugin-design.md
  *
  * @param node the node's Aspen client and options (`AspenEnginePlugin.aspenNode`): `None` on a node without
  *             `aspen.client.config`, and an `IOException` while the node cannot reach Aspen, which fails the shard
  */
final class AspenDirectoryFactory(node: () => Option[AspenNode]) extends IndexStorePlugin.DirectoryFactory:

  override def newDirectory(indexSettings: IndexSettings, shardPath: ShardPath): Directory =
    val n = node().getOrElse(throw new IllegalStateException(AspenDirectoryFactory.NoNodeMessage))
    val name = AspenDirectoryFactory.indexName(indexSettings.getUUID, shardPath.getShardId.id)
    given ExecutionContext = n.executionContext
    // Each Aspen step is bounded by options.ioTimeout, so this only guards against a future that never completes
    val opened = AspenIndex.open(n.client, name, n.options).recoverWith:
      case _: NoSuchIndex =>
        AspenIndex.create(n.client, name, n.config, n.options).recoverWith:
          case _: IndexNameInUse => AspenIndex.open(n.client, name, n.options)
    try AspenDirectory.open(Await.result(opened, n.options.ioTimeout * AspenDirectoryFactory.OpenTimeouts), n.options)
    catch
      case e: IOException => throw e
      case e: Exception => throw new IOException(s"Opening the Aspen directory of $name", e)

  override def newFSDirectory(location: Path, lockFactory: LockFactory, indexSettings: IndexSettings): Directory =
    throw new UnsupportedOperationException(
      s"index.store.type ${AspenStoreSettings.StoreType} keeps shards in Aspen and has no file system directory " +
        s"(asked for $location)")

  /** Shards of the `aspen` store type keep no data on the node's disk */
  override def isDataRemote(indexSettings: IndexSettings): Boolean = true

object AspenDirectoryFactory:
  /** How many `ioTimeout`s opening or creating a shard's index may take in all (an open, a create of a few steps, and
    * a second open after a lost race)
    */
  private val OpenTimeouts = 8

  val NoNodeMessage: String = "index.aspen.enabled shards need the node setting aspen.client.config: this node has no " +
    "Aspen client, so it cannot host them"

  /** The name of a shard's Aspen index, in lucene-aspen's registry namespace. An OpenSearch index's UUID is never
    * reused, so names never collide across an index's lifetime or across clusters sharing an Aspen system
    */
  def indexName(indexUUID: String, shard: Int): String = s"opensearch/$indexUUID/$shard"
