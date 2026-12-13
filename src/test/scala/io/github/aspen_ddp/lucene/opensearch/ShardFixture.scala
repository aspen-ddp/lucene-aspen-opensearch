package io.github.aspen_ddp.lucene.opensearch

import org.apache.lucene.store.Directory
import org.opensearch.cluster.metadata.IndexMetadata
import org.opensearch.common.settings.{Setting, Settings}
import org.opensearch.common.util.BigArrays
import org.opensearch.common.util.io.IOUtils
import org.opensearch.core.index.Index
import org.opensearch.core.index.shard.ShardId
import org.opensearch.index.IndexSettings
import org.opensearch.index.store.Store
import org.opensearch.index.translog.{ShardTranslogContext, TranslogConfig}
import org.opensearch.test.{DummyShardLock, IndexSettingsModule}
import org.opensearch.threadpool.ThreadPool

import java.nio.file.{Files, Path}

/** A shard of a one-shard index with `index.aspen.enabled` and soft deletes, its `Store` over `dir`, and a
  * `TranslogConfig` over a scratch path that the Aspen translog must leave empty. `dir` is usually an `AspenDirectory`;
  * the fixture does not close it, nor the store (whose close would close `dir`). `close` deletes the scratch path
  *
  * @param settings index settings added to the fixture's own
  */
final class ShardFixture(dir: Directory, val threadPool: ThreadPool, settings: Settings = Settings.EMPTY)
    extends AutoCloseable:
  val shardId: ShardId = new ShardId(new Index("aspen-index", "aspen-index-uuid"), 0)

  val indexSettings: IndexSettings = IndexSettingsModule.newIndexSettings(
    shardId.getIndex,
    Settings.builder()
      .put(ShardFixture.AspenEnabled.getKey, true)
      .put(IndexSettings.INDEX_SOFT_DELETES_SETTING.getKey, true)
      .put(IndexMetadata.SETTING_NUMBER_OF_REPLICAS, 0)
      .put(settings)
      .build(),
    ShardFixture.AspenEnabled)

  val store: Store = new Store(shardId, indexSettings, dir, new DummyShardLock(shardId))

  /** The translog path OpenSearch would use; nothing may be written there */
  val translogPath: Path = Files.createTempDirectory("aspen-translog-scratch")

  val translogConfig: TranslogConfig =
    new TranslogConfig(shardId, translogPath, indexSettings, BigArrays.NON_RECYCLING_INSTANCE, "test-node", false)

  def context: ShardTranslogContext = new ShardTranslogContext(shardId, indexSettings, translogConfig, store)

  /** The files under the scratch translog path */
  def translogFiles: Seq[Path] =
    val s = Files.list(translogPath)
    try s.toArray.toSeq.map(_.asInstanceOf[Path])
    finally s.close()

  /** Deletes the scratch translog path and anything in it */
  override def close(): Unit = IOUtils.rm(translogPath)

object ShardFixture:
  // Registered by AspenEnginePlugin once it supplies the provider; declared here so index settings accept it
  val AspenEnabled: Setting[java.lang.Boolean] =
    Setting.boolSetting("index.aspen.enabled", false, Setting.Property.IndexScope, Setting.Property.Final)
