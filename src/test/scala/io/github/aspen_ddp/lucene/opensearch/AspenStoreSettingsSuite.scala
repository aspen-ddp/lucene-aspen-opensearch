package io.github.aspen_ddp.lucene.opensearch

import org.opensearch.cluster.metadata.IndexNameExpressionResolver
import org.opensearch.common.settings.Settings
import org.opensearch.common.util.concurrent.ThreadContext
import org.opensearch.core.index.Index
import org.opensearch.index.IndexModule
import org.opensearch.index.engine.{EngineConfigFactory, InternalEngineFactory}
import org.opensearch.test.IndexSettingsModule
import org.scalatest.funsuite.AnyFunSuite

class AspenStoreSettingsSuite extends AnyFunSuite:
  private def settings(enabled: Boolean, storeType: Option[String]): Settings =
    val b = Settings.builder().put("index.aspen.enabled", enabled).put("index.number_of_replicas", 0)
    storeType.foreach(t => b.put("index.store.type", t))
    b.build()

  private def provided(s: Settings): Settings =
    AspenStoreSettings.provider.getAdditionalIndexSettings("i", false, s)

  test("the provider adds store type aspen when enabled and no type is given"):
    val r = provided(settings(true, None))
    assert(r.get("index.store.type") == "aspen")
    assert(r.get("index.replication.type") == "SHARED_STORE")
    assert(r.size == 2)

  test("the provider adds nothing when disabled or when a type is given"):
    assert(provided(settings(false, None)).isEmpty)
    assert(!provided(settings(true, Some("niofs"))).hasValue("index.store.type"))
    assert(!provided(settings(true, Some("aspen"))).hasValue("index.store.type"))

  test("the provider accepts an explicit SHARED_STORE and adds only the store type"):
    val r = provided(Settings.builder().put(settings(true, None)).put("index.replication.type", "SHARED_STORE").build())
    assert(r.get("index.store.type") == "aspen")
    assert(!r.hasValue("index.replication.type"))

  test("the provider refuses an explicit replication type other than SHARED_STORE"):
    for t <- Seq("DOCUMENT", "SEGMENT") do
      val e = intercept[IllegalArgumentException]:
        provided(Settings.builder().put(settings(true, None)).put("index.replication.type", t).build())
      assert(e.getMessage == s"index.aspen.enabled requires index.replication.type = SHARED_STORE (or unset), not $t")

  test("check refuses enabled with another replication type, with the reindex message"):
    val doc = Settings.builder().put(settings(true, Some("aspen"))).put("index.replication.type", "DOCUMENT").build()
    val e = intercept[IllegalArgumentException](AspenStoreSettings.check(doc))
    assert(e.getMessage == "index.aspen.enabled requires index.replication.type = SHARED_STORE; indices created " +
      "before copy-free replicas must be reindexed")

  test("check refuses SHARED_STORE without enabled"):
    val s = Settings.builder().put(settings(false, None)).put("index.replication.type", "SHARED_STORE").build()
    val e = intercept[IllegalArgumentException](AspenStoreSettings.check(s))
    assert(e.getMessage == AspenStoreSettings.SharedStoreWithoutEnabledMessage)

  test("check accepts enabled with SHARED_STORE"):
    AspenStoreSettings.check(Settings.builder().put(settings(true, Some("aspen")))
      .put("index.replication.type", "SHARED_STORE").build())

  test("check accepts the consistent combinations"):
    AspenStoreSettings.check(settings(true, Some("aspen")))
    AspenStoreSettings.check(settings(false, None))
    AspenStoreSettings.check(settings(false, Some("")))
    AspenStoreSettings.check(settings(false, Some("fs")))

  test("check refuses enabled with an explicitly empty store type, which overrode the provider's value"):
    val e = intercept[IllegalArgumentException](AspenStoreSettings.check(settings(true, Some(""))))
    assert(e.getMessage == AspenStoreSettings.EnabledWithEmptyStoreMessage)

  test("check accepts enabled with no store type: template validation runs without the providers"):
    AspenStoreSettings.check(settings(true, None))

  test("the provider refuses enabled with an explicitly empty store type in the request or a template"):
    val e = intercept[IllegalArgumentException](provided(settings(true, Some(""))))
    assert(e.getMessage == AspenStoreSettings.EnabledWithEmptyStoreMessage)
    val withNull = Settings.builder().put(settings(true, None)).putNull("index.store.type").build()
    val n = intercept[IllegalArgumentException](provided(withNull))
    assert(n.getMessage == AspenStoreSettings.EnabledWithEmptyStoreMessage)

  test("check refuses enabled with another store type"):
    val e = intercept[IllegalArgumentException](AspenStoreSettings.check(settings(true, Some("fs"))))
    assert(e.getMessage == "index.aspen.enabled requires index.store.type = aspen (or unset), not fs")

  test("check refuses the aspen store without enabled"):
    val e = intercept[IllegalArgumentException](AspenStoreSettings.check(settings(false, Some("aspen"))))
    assert(e.getMessage == "index.store.type = aspen requires index.aspen.enabled = true")
    assert(e.getMessage == AspenStoreSettings.StoreWithoutEnabledMessage)

  test("the plugin supplies the provider"):
    val providers = AspenEnginePlugin().getAdditionalIndexSettingProviders
    assert(providers.contains(AspenStoreSettings.provider))

  private def indexModule(s: Settings): IndexModule =
    val is = IndexSettingsModule.newIndexSettings(new Index("i", "uuid"), s, AspenEnginePlugin.Enabled)
    new IndexModule(is, null, new InternalEngineFactory, new EngineConfigFactory(is), java.util.Collections.emptyMap(),
      () => true, new IndexNameExpressionResolver(new ThreadContext(Settings.EMPTY)), java.util.Collections.emptyMap())

  test("onIndexModule checks the store type"):
    val plugin = AspenEnginePlugin()
    plugin.onIndexModule(indexModule(settings(true, Some("aspen"))))
    intercept[IllegalArgumentException](plugin.onIndexModule(indexModule(settings(true, Some("niofs")))))
    intercept[IllegalArgumentException](plugin.onIndexModule(indexModule(settings(false, Some("aspen")))))
    intercept[IllegalArgumentException](plugin.onIndexModule(indexModule(settings(true, Some("")))))
