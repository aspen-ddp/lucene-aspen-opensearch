package io.github.aspen_ddp.lucene.opensearch

import org.opensearch.common.settings.{IndexScopedSettings, Setting, Settings}
import org.opensearch.index.{IndexModule, IndexSettings}
import org.opensearch.cluster.metadata.IndexNameExpressionResolver
import org.opensearch.common.util.concurrent.ThreadContext
import org.opensearch.index.engine.{EngineConfigFactory, InternalEngineFactory}
import org.opensearch.test.IndexSettingsModule
import org.opensearch.core.index.Index
import org.scalatest.funsuite.AnyFunSuite

import java.util.HashSet as JHashSet

class AspenEnginePluginSuite extends AnyFunSuite:
  private val plugin = AspenEnginePlugin()

  private def settings(aspen: Boolean, replicas: Int, extra: Settings = Settings.EMPTY): Settings =
    val b = Settings.builder()
      .put("index.aspen.enabled", aspen)
      .put("index.number_of_replicas", replicas)
    // As the plugin's setting provider adds it to a new Aspen index
    if aspen then
      b.put("index.store.type", AspenStoreSettings.StoreType)
    b.put(extra).build()

  private val shared = Settings.builder().put("index.replication.type", "SHARED_STORE").build()

  private def indexSettings(s: Settings): IndexSettings =
    IndexSettingsModule.newIndexSettings(new Index("i", "uuid"), s, AspenEnginePlugin.Enabled)

  test("Enabled passes for replicas 0 and above"):
    assert(AspenEnginePlugin.Enabled.get(settings(true, 0)) == true)
    assert(AspenEnginePlugin.Enabled.get(settings(true, 2)) == true)

  private def indexModule(s: Settings): IndexModule =
    val is = indexSettings(s)
    new IndexModule(is, null, new InternalEngineFactory, new EngineConfigFactory(is), java.util.Collections.emptyMap(),
      () => true, new IndexNameExpressionResolver(new ThreadContext(Settings.EMPTY)), java.util.Collections.emptyMap())

  test("onIndexModule refuses a resize source, as index creation reaches it for shrink, split and clone"):
    val resize = Settings.builder().put("index.resize.source.uuid", "x").put("index.resize.source.name", "src").build()
    val e = intercept[IllegalArgumentException](plugin.onIndexModule(indexModule(settings(true, 0, resize))))
    assert(e.getMessage == AspenEnginePlugin.ResizeMessage)

  test("onIndexModule accepts an Aspen index that is not a resize target, and a resize of a non-Aspen index"):
    plugin.onIndexModule(indexModule(settings(true, 0)))
    val resize = Settings.builder().put("index.resize.source.uuid", "x").build()
    plugin.onIndexModule(indexModule(settings(false, 0, resize)))

  test("Enabled accepts auto-expanded replicas"):
    for value <- Seq("0-all", "0-1", "1-3") do
      val s = settings(true, 0, Settings.builder().put("index.auto_expand_replicas", value).build())
      assert(AspenEnginePlugin.Enabled.get(s) == true)

  test("Enabled accepts auto_expand_replicas false"):
    val s = settings(true, 0, Settings.builder().put("index.auto_expand_replicas", "false").build())
    assert(AspenEnginePlugin.Enabled.get(s) == true)

  test("Enabled is index-scoped and final"):
    assert(AspenEnginePlugin.Enabled.hasIndexScope)
    assert(AspenEnginePlugin.Enabled.getProperties.contains(Setting.Property.Final))
    assert(AspenEnginePlugin.Enabled.getKey == "index.aspen.enabled")

  test("the plugin registers the setting"):
    assert(plugin.getSettings.contains(AspenEnginePlugin.Enabled))

  test("getTranslogProvider is empty when disabled"):
    assert(plugin.getTranslogProvider(indexSettings(settings(false, 1))).isEmpty)

  test("getTranslogProvider is an AspenTranslogProvider when enabled"):
    val p = plugin.getTranslogProvider(indexSettings(settings(true, 0)))
    assert(p.isPresent && p.get.isInstanceOf[AspenTranslogProvider])

  test("IndexScopedSettings validation accepts replicas for an Aspen index"):
    val registered = new JHashSet[Setting[?]](IndexScopedSettings.BUILT_IN_INDEX_SETTINGS)
    plugin.getSettings.forEach(s => if s.hasIndexScope then registered.add(s))
    val scoped = new IndexScopedSettings(Settings.EMPTY, registered)
    scoped.validate(settings(true, 1), true)
    scoped.validate(settings(true, 0), true)

  test("getEngineFactory is an AspenEngineFactory only for enabled indices"):
    assert(plugin.getEngineFactory(indexSettings(settings(false, 0))).isEmpty)
    assert(plugin.getEngineFactory(indexSettings(settings(true, 0, shared))).get.isInstanceOf[AspenEngineFactory])

  test("the engine factory refuses an enabled index that is not SHARED_STORE, with the reindex message"):
    val doc = Settings.builder().put("index.replication.type", "DOCUMENT").build()
    val e = intercept[IllegalArgumentException]:
      AspenEngineFactory.check(indexSettings(settings(true, 0, doc)), readOnlyReplica = false)
    assert(e.getMessage == AspenStoreSettings.ReindexMessage)
    val none = intercept[IllegalArgumentException]:
      AspenEngineFactory.check(indexSettings(settings(true, 0)), readOnlyReplica = false)
    assert(none.getMessage == AspenStoreSettings.ReindexMessage)

  test("the engine factory accepts a SHARED_STORE primary and refuses a read-only replica for now"):
    AspenEngineFactory.check(indexSettings(settings(true, 0, shared)), readOnlyReplica = false)
    val e = intercept[UnsupportedOperationException]:
      AspenEngineFactory.check(indexSettings(settings(true, 0, shared)), readOnlyReplica = true)
    assert(e.getMessage == "read-only replicas of Aspen indices are not available yet")
