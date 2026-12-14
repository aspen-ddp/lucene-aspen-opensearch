package io.github.aspen_ddp.lucene.opensearch

import org.opensearch.common.settings.Settings
import org.opensearch.index.IndexModule
import org.opensearch.cluster.metadata.IndexMetadata
import org.opensearch.index.shard.IndexSettingProvider
import org.opensearch.indices.replication.common.ReplicationType

/** Selects and validates the `aspen` store type: `index.aspen.enabled` implies `index.store.type = aspen` and
  * `index.replication.type = SHARED_STORE` (every copy of a shard is the same Aspen index), and they must agree. An unset `index.store.type` is filled in by the provider; an explicitly empty one is refused
  */
object AspenStoreSettings:
  val StoreType = "aspen"

  val EnabledWithOtherStoreMessage: String = "index.aspen.enabled requires index.store.type = aspen (or unset), not %s"
  val StoreWithoutEnabledMessage: String = "index.store.type = aspen requires index.aspen.enabled = true"

  val SharedStoreWithoutEnabledMessage: String =
    "index.replication.type = SHARED_STORE requires index.aspen.enabled = true"

  /** The refusal of an Aspen index with another replication type: one created before copy-free replicas */
  val ReindexMessage: String = "index.aspen.enabled requires index.replication.type = SHARED_STORE; indices created " +
    "before copy-free replicas must be reindexed"

  val EnabledWithOtherReplicationMessage: String =
    "index.aspen.enabled requires index.replication.type = SHARED_STORE (or unset), not %s"

  private def replicationType(settings: Settings): Option[String] =
    if IndexMetadata.INDEX_REPLICATION_TYPE_SETTING.exists(settings) then
      Some(IndexMetadata.INDEX_REPLICATION_TYPE_SETTING.get(settings).toString)
    else
      None

  private val Shared = ReplicationType.SHARED_STORE.toString

  /** For an Aspen index whose request or templates set `index.store.type` to an empty value or null: OpenSearch puts
    * the request's and templates' settings over the providers', so that value would override the provider's `aspen`
    * and give the index a local file system store
    */
  val EnabledWithEmptyStoreMessage: String = "index.aspen.enabled requires index.store.type = aspen (or unset): it " +
    "was set to an empty value or null, which would give the index a local file system store"

  /** Whether `settings` hold `index.store.type` explicitly with an empty value or null */
  private def emptyStoreType(settings: Settings): Boolean =
    settings.keySet.contains(IndexModule.INDEX_STORE_TYPE_SETTING.getKey) &&
      IndexModule.INDEX_STORE_TYPE_SETTING.get(settings).isEmpty

  /** Adds `index.store.type: aspen` and `index.replication.type: SHARED_STORE` to a new index that enables Aspen and
    * names neither. One that names an empty store type, or a replication type other than `SHARED_STORE`, is refused
    * here, where the request's and templates' settings are seen before they override these values
    */
  val provider: IndexSettingProvider = new IndexSettingProvider:
    override def getAdditionalIndexSettings(indexName: String, isDataStreamIndex: Boolean,
                                            templateAndRequestSettings: Settings): Settings =
      if !AspenEnginePlugin.Enabled.get(templateAndRequestSettings) then
        Settings.EMPTY
      else if emptyStoreType(templateAndRequestSettings) then
        throw new IllegalArgumentException(EnabledWithEmptyStoreMessage)
      else
        val replication = replicationType(templateAndRequestSettings)
        replication.filter(_ != Shared).foreach: t =>
          throw new IllegalArgumentException(EnabledWithOtherReplicationMessage.format(t))
        val b = Settings.builder()
        if !IndexModule.INDEX_STORE_TYPE_SETTING.exists(templateAndRequestSettings) then
          b.put(IndexModule.INDEX_STORE_TYPE_SETTING.getKey, StoreType)
        if replication.isEmpty then
          b.put(IndexMetadata.SETTING_REPLICATION_TYPE, Shared)
        b.build()

  /** Throws unless `index.aspen.enabled` and `index.store.type` agree, in the settings `onIndexModule` sees. For a new
    * index those are its final settings, with the provider's value; an index template's validation builds a temporary
    * index from the template's settings alone, without the providers, so an unset store type is accepted (the provider
    * fills it in when an index is created from the template), while an explicitly empty one is refused as above
    */
  def check(settings: Settings): Unit =
    val enabled = AspenEnginePlugin.Enabled.get(settings)
    val storeType = IndexModule.INDEX_STORE_TYPE_SETTING.get(settings)
    if enabled && emptyStoreType(settings) then
      throw new IllegalArgumentException(EnabledWithEmptyStoreMessage)
    if enabled && storeType.nonEmpty && storeType != StoreType then
      throw new IllegalArgumentException(EnabledWithOtherStoreMessage.format(storeType))
    if !enabled && storeType == StoreType then
      throw new IllegalArgumentException(StoreWithoutEnabledMessage)
    val replication = replicationType(settings)
    if enabled && replication.exists(_ != Shared) then
      throw new IllegalArgumentException(ReindexMessage)
    if !enabled && replication.contains(Shared) then
      throw new IllegalArgumentException(SharedStoreWithoutEnabledMessage)
