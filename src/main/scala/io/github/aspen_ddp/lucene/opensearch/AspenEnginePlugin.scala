package io.github.aspen_ddp.lucene.opensearch

import org.opensearch.cluster.metadata.{AutoExpandReplicas, IndexMetadata}
import org.opensearch.common.settings.Setting
import org.opensearch.index.{IndexModule, IndexSettings}
import org.opensearch.index.shard.IndexSettingProvider
import org.opensearch.index.translog.TranslogProvider
import org.opensearch.plugins.{EnginePlugin, Plugin}

import java.util.{Collections, Optional}

/** Supplies the Aspen translog to indices with `index.aspen.enabled`. The engine is OpenSearch's own `InternalEngine`.
  * See "`AspenEnginePlugin` and its setting" in docs/superpowers/specs/2026-12-13-translog-provider-design.md
  */
class AspenEnginePlugin extends Plugin with EnginePlugin:
  LinkageCheck.run()

  override def getSettings: java.util.List[Setting[?]] =
    Collections.singletonList[Setting[?]](AspenEnginePlugin.Enabled)

  /** Makes `index.aspen.enabled` select the `aspen` store type, see `AspenStoreSettings` */
  override def getAdditionalIndexSettingProviders: java.util.Collection[IndexSettingProvider] =
    Collections.singletonList(AspenStoreSettings.provider)

  /** Refuses a shrink, split or clone target: `index.resize.source.uuid` is added to the new index's settings after the
    * request's settings are validated, so no setting validator sees it, but `MetadataCreateIndexService` creates a
    * temporary `IndexService` from the final settings (through `IndicesService`, which calls this) before it publishes
    * the index, so throwing here fails the resize request
    */
  override def onIndexModule(indexModule: IndexModule): Unit =
    val settings = indexModule.getSettings
    AspenStoreSettings.check(settings)
    if AspenEnginePlugin.Enabled.get(settings) && IndexMetadata.INDEX_RESIZE_SOURCE_UUID.get(settings).nonEmpty then
      throw new IllegalArgumentException(AspenEnginePlugin.ResizeMessage)

  override def getTranslogProvider(indexSettings: IndexSettings): Optional[TranslogProvider] =
    if AspenEnginePlugin.Enabled.get(indexSettings.getSettings) then
      Optional.of[TranslogProvider](AspenTranslogProvider())
    else
      Optional.empty[TranslogProvider]()

object AspenEnginePlugin:
  val ReplicasMessage: String =
    "index.aspen.enabled requires index.number_of_replicas = 0: replicas of Aspen indices are not supported yet"
  val ResizeMessage: String = "an index.aspen.enabled index cannot be the target of shrink, split or clone yet"

  val AutoExpandMessage: String =
    "index.aspen.enabled requires index.auto_expand_replicas = false: replicas of Aspen indices are not supported yet"

  private val validator = new Setting.Validator[java.lang.Boolean]:
    override def validate(value: java.lang.Boolean): Unit = ()

    override def validate(value: java.lang.Boolean, settings: java.util.Map[Setting[?], Object]): Unit =
      if value.booleanValue then
        val replicas = settings.get(IndexMetadata.INDEX_NUMBER_OF_REPLICAS_SETTING).asInstanceOf[java.lang.Integer]
        if replicas.intValue > 0 then
          throw new IllegalArgumentException(ReplicasMessage)
        // Auto-expansion changes the replica count in cluster state without running validators, so it is refused
        if settings.get(IndexMetadata.INDEX_AUTO_EXPAND_REPLICAS_SETTING).asInstanceOf[AutoExpandReplicas].isEnabled then
          throw new IllegalArgumentException(AutoExpandMessage)

    override def settings(): java.util.Iterator[Setting[?]] =
      java.util.List.of[Setting[?]](IndexMetadata.INDEX_NUMBER_OF_REPLICAS_SETTING,
        IndexMetadata.INDEX_AUTO_EXPAND_REPLICAS_SETTING).iterator()

  /** Whether an index keeps its Lucene index and translog in Aspen; fixed at index creation */
  val Enabled: Setting[java.lang.Boolean] =
    Setting.boolSetting("index.aspen.enabled", false, validator, Setting.Property.IndexScope, Setting.Property.Final)
