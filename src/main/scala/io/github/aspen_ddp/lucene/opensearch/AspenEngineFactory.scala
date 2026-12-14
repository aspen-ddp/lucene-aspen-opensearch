package io.github.aspen_ddp.lucene.opensearch

import org.opensearch.index.IndexSettings
import org.opensearch.index.engine.{Engine, EngineConfig, EngineFactory}

/** The engine factory of `index.aspen.enabled` indices. Part of copy-free replicas, still being built: a primary runs
  * `AspenPrimaryEngine`, which publishes each refresh, and a read-only replica is not available yet
  */
final class AspenEngineFactory extends EngineFactory:
  override def newReadWriteEngine(config: EngineConfig): Engine =
    AspenEngineFactory.check(config.getIndexSettings, config.isReadOnlyReplica)
    new AspenPrimaryEngine(config)

object AspenEngineFactory:
  val ReplicaMessage: String = "read-only replicas of Aspen indices are not available yet"

  /** Throws for an Aspen index that is not `SHARED_STORE` (created before copy-free replicas), and for a read-only
    * replica
    */
  def check(indexSettings: IndexSettings, readOnlyReplica: Boolean): Unit =
    if readOnlyReplica then
      throw new UnsupportedOperationException(ReplicaMessage)
    if !indexSettings.isSharedStore then
      throw new IllegalArgumentException(AspenStoreSettings.ReindexMessage)
