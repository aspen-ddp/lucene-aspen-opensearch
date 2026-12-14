package io.github.aspen_ddp.lucene.opensearch

import org.opensearch.common.settings.Settings
import org.opensearch.index.IndexModule
import org.opensearch.index.shard.IndexSettingProvider

/** Selects and validates the `aspen` store type: `index.aspen.enabled` implies `index.store.type = aspen`, and the two
  * must agree
  */
object AspenStoreSettings:
  val StoreType = "aspen"

  val EnabledWithOtherStoreMessage: String = "index.aspen.enabled requires index.store.type = aspen (or unset), not %s"
  val StoreWithoutEnabledMessage: String = "index.store.type = aspen requires index.aspen.enabled = true"

  /** Adds `index.store.type: aspen` to an index that enables Aspen and names no store type */
  val provider: IndexSettingProvider = new IndexSettingProvider:
    override def getAdditionalIndexSettings(indexName: String, isDataStreamIndex: Boolean,
                                            templateAndRequestSettings: Settings): Settings =
      if AspenEnginePlugin.Enabled.get(templateAndRequestSettings) &&
        !IndexModule.INDEX_STORE_TYPE_SETTING.exists(templateAndRequestSettings) then
        Settings.builder().put(IndexModule.INDEX_STORE_TYPE_SETTING.getKey, StoreType).build()
      else
        Settings.EMPTY

  /** Throws unless `index.aspen.enabled` and `index.store.type` agree */
  def check(settings: Settings): Unit =
    val enabled = AspenEnginePlugin.Enabled.get(settings)
    val storeType = IndexModule.INDEX_STORE_TYPE_SETTING.get(settings)
    if enabled && storeType.nonEmpty && storeType != StoreType then
      throw new IllegalArgumentException(EnabledWithOtherStoreMessage.format(storeType))
    if !enabled && storeType == StoreType then
      throw new IllegalArgumentException(StoreWithoutEnabledMessage)
