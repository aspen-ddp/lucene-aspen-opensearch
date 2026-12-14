package io.github.aspen_ddp.lucene.opensearch

import org.opensearch.common.settings.Settings
import org.opensearch.index.IndexModule
import org.opensearch.index.shard.IndexSettingProvider

/** Selects and validates the `aspen` store type: `index.aspen.enabled` implies `index.store.type = aspen`, and the two
  * must agree. An empty `index.store.type` counts as unset
  */
object AspenStoreSettings:
  val StoreType = "aspen"

  val EnabledWithOtherStoreMessage: String = "index.aspen.enabled requires index.store.type = aspen (or unset), not %s"
  val StoreWithoutEnabledMessage: String = "index.store.type = aspen requires index.aspen.enabled = true"

  /** The message `check` fails with for an Aspen index whose final settings have no store type: one the provider's
    * value was overridden for, by an explicit empty or null `index.store.type` in the request or a template
    */
  val EnabledWithoutStoreMessage: String = "index.aspen.enabled requires index.store.type = aspen: it was set to an " +
    "empty value or null, which would give the index a local file system store"

  /** Adds `index.store.type: aspen` to an index that enables Aspen and names no store type, or an empty one */
  val provider: IndexSettingProvider = new IndexSettingProvider:
    override def getAdditionalIndexSettings(indexName: String, isDataStreamIndex: Boolean,
                                            templateAndRequestSettings: Settings): Settings =
      if AspenEnginePlugin.Enabled.get(templateAndRequestSettings) &&
        IndexModule.INDEX_STORE_TYPE_SETTING.get(templateAndRequestSettings).isEmpty then
        Settings.builder().put(IndexModule.INDEX_STORE_TYPE_SETTING.getKey, StoreType).build()
      else
        Settings.EMPTY

  /** Throws unless `index.aspen.enabled` and `index.store.type` agree, in an index's final settings (as
    * `onIndexModule` has them): the provider has run, so an Aspen index without a store type, or with an empty one, is
    * one whose request or template overrode the provider's value (OpenSearch puts the request's and templates' settings
    * over the providers'), and OpenSearch would give it its default file system store
    */
  def check(settings: Settings): Unit =
    val enabled = AspenEnginePlugin.Enabled.get(settings)
    val storeType = IndexModule.INDEX_STORE_TYPE_SETTING.get(settings)
    if enabled && storeType.isEmpty then
      throw new IllegalArgumentException(EnabledWithoutStoreMessage)
    if enabled && storeType != StoreType then
      throw new IllegalArgumentException(EnabledWithOtherStoreMessage.format(storeType))
    if !enabled && storeType == StoreType then
      throw new IllegalArgumentException(StoreWithoutEnabledMessage)
