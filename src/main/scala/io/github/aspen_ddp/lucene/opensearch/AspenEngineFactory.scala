package io.github.aspen_ddp.lucene.opensearch

import org.opensearch.index.IndexSettings
import org.opensearch.index.engine.{Engine, EngineConfig, EngineFactory}

/** The engine factory of `index.aspen.enabled` indices: a primary runs `AspenPrimaryEngine`, which publishes each
  * refresh, and a read-only replica (`EngineConfig.isReadOnlyReplica`) runs `AspenReplicaEngine`, which reads the
  * primary's index in place
  */
final class AspenEngineFactory extends EngineFactory:
  override def newReadWriteEngine(config: EngineConfig): Engine =
    AspenEngineFactory.check(config.getIndexSettings)
    if config.isReadOnlyReplica then new AspenReplicaEngine(config)
    else new AspenPrimaryEngine(config)

object AspenEngineFactory:
  /** Throws for an Aspen index that is not `SHARED_STORE` (created before copy-free replicas) */
  def check(indexSettings: IndexSettings): Unit =
    if !indexSettings.isSharedStore then
      throw new IllegalArgumentException(AspenStoreSettings.ReindexMessage)
