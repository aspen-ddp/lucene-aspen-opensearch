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

  private def indexSettings(s: Settings): IndexSettings =
    IndexSettingsModule.newIndexSettings(new Index("i", "uuid"), s, AspenEnginePlugin.Enabled)

  test("Enabled passes for replicas 0"):
    assert(AspenEnginePlugin.Enabled.get(settings(true, 0)) == true)

  test("Enabled refuses replicas above 0"):
    val e = intercept[IllegalArgumentException](AspenEnginePlugin.Enabled.get(settings(true, 1)))
    assert(e.getMessage ==
      "index.aspen.enabled requires index.number_of_replicas = 0: replicas of Aspen indices are not supported yet")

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

  test("Enabled refuses auto-expanded replicas"):
    for value <- Seq("0-all", "0-1", "1-3") do
      val e = intercept[IllegalArgumentException](
        AspenEnginePlugin.Enabled.get(settings(true, 0, Settings.builder().put("index.auto_expand_replicas", value).build())))
      assert(e.getMessage == AspenEnginePlugin.AutoExpandMessage)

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

  test("IndexScopedSettings validation refuses replicas for an Aspen index"):
    val registered = new JHashSet[Setting[?]](IndexScopedSettings.BUILT_IN_INDEX_SETTINGS)
    plugin.getSettings.forEach(s => if s.hasIndexScope then registered.add(s))
    val scoped = new IndexScopedSettings(Settings.EMPTY, registered)
    intercept[IllegalArgumentException](scoped.validate(settings(true, 1), true))
    scoped.validate(settings(true, 0), true)
