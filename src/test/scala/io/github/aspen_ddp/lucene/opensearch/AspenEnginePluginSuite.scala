package io.github.aspen_ddp.lucene.opensearch

import org.opensearch.common.settings.{IndexScopedSettings, Setting, Settings}
import org.opensearch.index.IndexSettings
import org.opensearch.test.IndexSettingsModule
import org.opensearch.core.index.Index
import org.scalatest.funsuite.AnyFunSuite

import java.util.HashSet as JHashSet

class AspenEnginePluginSuite extends AnyFunSuite:
  private val plugin = AspenEnginePlugin()

  private def settings(aspen: Boolean, replicas: Int, extra: Settings = Settings.EMPTY): Settings =
    Settings.builder()
      .put("index.aspen.enabled", aspen)
      .put("index.number_of_replicas", replicas)
      .put(extra)
      .build()

  private def indexSettings(s: Settings): IndexSettings =
    IndexSettingsModule.newIndexSettings(new Index("i", "uuid"), s, AspenEnginePlugin.Enabled)

  test("Enabled passes for replicas 0"):
    assert(AspenEnginePlugin.Enabled.get(settings(true, 0)) == true)

  test("Enabled refuses replicas above 0"):
    val e = intercept[IllegalArgumentException](AspenEnginePlugin.Enabled.get(settings(true, 1)))
    assert(e.getMessage ==
      "index.aspen.enabled requires index.number_of_replicas = 0: replicas of Aspen indices are not supported yet")

  test("Enabled refuses a resize source"):
    val e = intercept[IllegalArgumentException](
      AspenEnginePlugin.Enabled.get(settings(true, 0, Settings.builder().put("index.resize.source.uuid", "x").build())))
    assert(e.getMessage == "an index.aspen.enabled index cannot be the target of shrink, split or clone yet")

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
    registered.addAll(plugin.getSettings)
    val scoped = new IndexScopedSettings(Settings.EMPTY, registered)
    intercept[IllegalArgumentException](scoped.validate(settings(true, 1), true))
    scoped.validate(settings(true, 0), true)
