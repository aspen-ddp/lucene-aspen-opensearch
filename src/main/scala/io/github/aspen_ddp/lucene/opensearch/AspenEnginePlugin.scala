package io.github.aspen_ddp.lucene.opensearch

import org.opensearch.cluster.metadata.IndexMetadata
import org.opensearch.common.settings.Setting
import org.opensearch.index.IndexSettings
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

  override def getTranslogProvider(indexSettings: IndexSettings): Optional[TranslogProvider] =
    if AspenEnginePlugin.Enabled.get(indexSettings.getSettings) then
      Optional.of[TranslogProvider](AspenTranslogProvider())
    else
      Optional.empty[TranslogProvider]()

object AspenEnginePlugin:
  val ReplicasMessage: String =
    "index.aspen.enabled requires index.number_of_replicas = 0: replicas of Aspen indices are not supported yet"
  val ResizeMessage: String = "an index.aspen.enabled index cannot be the target of shrink, split or clone yet"

  private val validator = new Setting.Validator[java.lang.Boolean]:
    override def validate(value: java.lang.Boolean): Unit = ()

    override def validate(value: java.lang.Boolean, settings: java.util.Map[Setting[?], Object]): Unit =
      if value.booleanValue then
        val replicas = settings.get(IndexMetadata.INDEX_NUMBER_OF_REPLICAS_SETTING).asInstanceOf[java.lang.Integer]
        if replicas.intValue > 0 then
          throw new IllegalArgumentException(ReplicasMessage)
        val resizeSource = settings.get(IndexMetadata.INDEX_RESIZE_SOURCE_UUID).asInstanceOf[String]
        if resizeSource != null && resizeSource != IndexMetadata.INDEX_RESIZE_SOURCE_UUID.getDefault(
            org.opensearch.common.settings.Settings.EMPTY) then
          throw new IllegalArgumentException(ResizeMessage)

    override def settings(): java.util.Iterator[Setting[?]] =
      java.util.List.of[Setting[?]](IndexMetadata.INDEX_NUMBER_OF_REPLICAS_SETTING,
        IndexMetadata.INDEX_RESIZE_SOURCE_UUID).iterator()

  /** Whether an index keeps its Lucene index and translog in Aspen; fixed at index creation */
  val Enabled: Setting[java.lang.Boolean] =
    Setting.boolSetting("index.aspen.enabled", false, validator, Setting.Property.IndexScope, Setting.Property.Final)
