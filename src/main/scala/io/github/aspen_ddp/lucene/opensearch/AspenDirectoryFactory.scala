package io.github.aspen_ddp.lucene.opensearch

import io.github.aspen_ddp.lucene.{AspenDirectory, AspenIndex, DirectoryOptions, IndexNameInUse, NoSuchIndex}
import org.apache.lucene.store.{Directory, FilterDirectory, LockFactory}
import org.opensearch.cluster.metadata.IndexMetadata
import org.opensearch.index.IndexSettings
import org.opensearch.index.shard.ShardPath
import org.opensearch.plugins.IndexStorePlugin

import java.io.IOException
import java.nio.file.Path
import java.util.concurrent.Executors
import scala.concurrent.duration.*
import scala.concurrent.{Await, ExecutionContext, Future, TimeoutException, blocking}
import scala.util.Try

/** The `aspen` store type's directory factory: each shard's directory is an `AspenDirectory` on the Aspen index named
  * `opensearch/<index UUID>/<shard number>`, opened, or created if there is none, over the node's `AspenClient`.
  * Whether the shard is new or restarting is OpenSearch's recovery's call, not this one's. See "Shard to Aspen index" in
  * docs/superpowers/specs/2026-12-13-store-plugin-design.md
  *
  * `newDirectory` runs on the cluster applier thread, so it is bounded well below `cluster.follower_lag.timeout`
  * (90 s), past which a node still applying a cluster state is removed from the cluster: it waits at most
  * `connectWait` for the node's connection to Aspen (an attempt in progress keeps going in the background), and at most
  * `openTimeout` for opening or creating the shard's index and opening its directory. Either failing fails the shard
  * with an `IOException`, and OpenSearch's allocation retries try it again
  *
  * On a hot node (`AspenNode.mirror`) a shard of an open index keeps a local mirror under its shard folder
  * (`AspenMirrors`), opened without waiting for its download whatever the node's options say, as the applier thread
  * must not wait for it. Any other shard (a warm node's, a closed index's) is remote, and its leftover mirror deleted
  *
  * @param node          the node's Aspen client and options (`AspenEnginePlugin.aspenNode`), waiting at most the given
  *                      time for the connection: `None` on a node without `aspen.client.config`, and an `IOException`
  *                      while the node cannot reach Aspen, which fails the shard
  * @param connectWait   how long a shard waits for the node's connection to Aspen
  * @param openTimeout   how long opening or creating a shard's index and opening its directory may take in all
  * @param openDirectory opens or creates a shard's Aspen index by name, then its directory with the given options
  *                      (tests replace it)
  */
final class AspenDirectoryFactory(node: FiniteDuration => Option[AspenNode],
                                  connectWait: FiniteDuration = AspenDirectoryFactory.ConnectWait,
                                  openTimeout: FiniteDuration = AspenDirectoryFactory.OpenTimeout,
                                  openDirectory: (AspenNode, String, DirectoryOptions) => Future[Directory] =
                                    AspenDirectoryFactory.openOrCreate)
    extends IndexStorePlugin.DirectoryFactory:

  override def newDirectory(indexSettings: IndexSettings, shardPath: ShardPath): Directory =
    val n = node(connectWait).getOrElse(throw new IllegalStateException(AspenDirectoryFactory.NoNodeMessage))
    val name = AspenDirectoryFactory.indexName(indexSettings.getUUID, shardPath.getShardId.id)
    val closed = indexSettings.getIndexMetadata.getState == IndexMetadata.State.CLOSE
    val mirror = n.mirror.filterNot(_ => closed).map(_(shardPath).copy(waitOnOpen = false))
    if mirror.isEmpty then
      AspenMirrors.deleteLeftover(shardPath)
    else
      AspenMirrors.sweepTrash(Seq(shardPath.getRootDataPath))
    val opened = openDirectory(n, name, n.options.copy(mirror = mirror))
    if mirror.isDefined then
      AspenMirrors.opening(AspenMirrors.folder(shardPath), opened)(using n.executionContext)
    try
      val directory = Await.result(opened, openTimeout)
      setLockToken(directory, indexSettings.getIndexMetadata.primaryTerm(shardPath.getShardId.id))
      directory
    catch
      case _: TimeoutException =>
        // The open goes on in the background: a directory it opens after all is closed, releasing its lease
        opened.foreach(d => Try(d.close()))(using n.executionContext)
        throw new IOException(s"Opening the Aspen directory of $name did not finish within $openTimeout (the bound " +
          "on opening a shard's directory on the cluster applier thread); OpenSearch's allocation retries try again")
      case e: IOException => throw e
      case e: Exception => throw new IOException(s"Opening the Aspen directory of $name", e)

  /** The directory starts at token 0, and the fence of a shard whose engine has run holds a primary term. Takers of
    * `write.lock` that OpenSearch runs itself (a closed index's `ReadOnlyEngine`, a forced primary allocation's
    * `createEmpty` and `bootstrapNewHistory`) would fail `LockSuperseded`. Every primary assignment raises the index
    * metadata's term, which is current when the shard is created, so they hold the term of the assignment; the
    * engine and history calls keep raising the token to the shard's term
    */
  private def setLockToken(directory: Directory, term: Long): Unit =
    FilterDirectory.unwrap(directory) match
      case dir: AspenDirectory => dir.setLockToken(term)
      case _ => ()

  override def newFSDirectory(location: Path, lockFactory: LockFactory, indexSettings: IndexSettings): Directory =
    throw new UnsupportedOperationException(
      s"index.store.type ${AspenStoreSettings.StoreType} keeps shards in Aspen and has no file system directory " +
        s"(asked for $location)")

  /** Shards of the `aspen` store type keep their data in Aspen; a hot node's mirror is a copy (`localSizeInBytes`) */
  override def isDataRemote(indexSettings: IndexSettings): Boolean = true

  /** The bytes of a hot shard's mirror on the node's disk (`AspenDirectory.localBytes`, a running total), under the
    * store's wrappers; 0 for a remote shard or any other directory. Cheap, and never throws
    */
  override def localSizeInBytes(indexSettings: IndexSettings, directory: Directory): Long =
    Try(FilterDirectory.unwrap(directory) match
      case dir: AspenDirectory => dir.localBytes
      case _ => 0L).getOrElse(0L)

  /** Every copy of an Aspen shard is the same Aspen index: replicas read the primary's in place */
  override def isStoreShared(indexSettings: IndexSettings): Boolean = true

object AspenDirectoryFactory:
  /** How long a shard waits on the cluster applier thread for the node's connection to Aspen */
  val ConnectWait: FiniteDuration = 2.seconds

  /** How long opening or creating a shard's index and opening its directory may take on the cluster applier thread */
  val OpenTimeout: FiniteDuration = 10.seconds

  /** Runs `AspenDirectory.open`, which blocks until the directory's lease is in place, off both the cluster applier
    * thread and the node's `ExecutionContext` (whose threads the lease's own work may need): daemon threads, made as
    * needed and dropped when idle
    */
  private val openers: ExecutionContext = ExecutionContext.fromExecutorService(
    Executors.newCachedThreadPool: r =>
      val t = new Thread(r, "aspen-directory-open")
      t.setDaemon(true)
      t)

  /** Opens `name`, creating it on `NoSuchIndex` and opening it again if the create loses a race (`IndexNameInUse`),
    * then opens its directory with `options`
    */
  def openOrCreate(n: AspenNode, name: String, options: DirectoryOptions): Future[Directory] =
    given ExecutionContext = n.executionContext
    AspenIndex.open(n.client, name, options)
      .recoverWith:
        case _: NoSuchIndex =>
          AspenIndex.create(n.client, name, n.config, options).recoverWith:
            case _: IndexNameInUse => AspenIndex.open(n.client, name, options)
      .flatMap(index => Future(blocking(AspenDirectory.open(index, options)))(using openers))

  val NoNodeMessage: String = "index.aspen.enabled shards need the node setting aspen.client.config: this node has no " +
    "Aspen client, so it cannot host them"

  /** The name of a shard's Aspen index, in lucene-aspen's registry namespace. An OpenSearch index's UUID is never
    * reused, so names never collide across an index's lifetime or across clusters sharing an Aspen system
    */
  def indexName(indexUUID: String, shard: Int): String = s"opensearch/$indexUUID/$shard"
