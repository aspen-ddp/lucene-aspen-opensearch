package io.github.aspen_ddp.lucene.opensearch

import org.opensearch.cluster.routing.{RecoverySource, ShardRouting, UnassignedInfo}
import org.opensearch.common.settings.Settings
import org.opensearch.core.index.Index
import org.opensearch.core.index.shard.ShardId
import org.opensearch.index.IndexSettings
import org.opensearch.test.IndexSettingsModule
import org.scalatest.funsuite.AnyFunSuite

/** Which recovering copies `AspenServeFirstWait` holds back: peer recovery targets of a shared-store index, the
  * copies whose engines `EngineConfig.isReadOnlyReplica` opens read-only; never a primary's recovery from its store or
  * a promotion (which is no recovery at all)
  */
class AspenServeFirstWaitSuite extends AnyFunSuite:
  private val index = new Index("i", "uuid")
  private val shardId = new ShardId(index, 0)
  private val unassigned = new UnassignedInfo(UnassignedInfo.Reason.INDEX_CREATED, "test")

  private def indexSettings(replicationType: String): IndexSettings =
    IndexSettingsModule.newIndexSettings(index, Settings.builder()
      .put("index.aspen.enabled", true)
      .put("index.replication.type", replicationType).build(), AspenEnginePlugin.Enabled)

  private val shared = indexSettings("SHARED_STORE")

  private def initializing(primary: Boolean, source: RecoverySource): ShardRouting =
    ShardRouting.newUnassigned(shardId, primary, source, unassigned).initialize("node-a", null, -1)

  private val startedPrimary =
    initializing(true, RecoverySource.EmptyStoreRecoverySource.INSTANCE).moveToStarted()
  private val startedReplica =
    initializing(false, RecoverySource.PeerRecoverySource.INSTANCE).moveToStarted()

  test("a new replica waits"):
    assert(AspenServeFirstWait.waits(initializing(false, RecoverySource.PeerRecoverySource.INSTANCE), shared))

  test("a primary's and a replica's relocation targets wait"):
    assert(AspenServeFirstWait.waits(startedPrimary.relocate("node-b", -1).getTargetRelocatingShard, shared))
    assert(AspenServeFirstWait.waits(startedReplica.relocate("node-b", -1).getTargetRelocatingShard, shared))

  test("a primary's recovery from its store does not wait"):
    assert(!AspenServeFirstWait.waits(initializing(true, RecoverySource.EmptyStoreRecoverySource.INSTANCE), shared))
    assert(!AspenServeFirstWait.waits(initializing(true, RecoverySource.ExistingStoreRecoverySource.INSTANCE),
      shared))

  test("a promoted replica does not wait"):
    assert(!AspenServeFirstWait.waits(startedReplica.moveActiveReplicaToPrimary(), shared))

  test("an index that is not shared-store does not wait"):
    assert(!AspenServeFirstWait.waits(initializing(false, RecoverySource.PeerRecoverySource.INSTANCE),
      indexSettings("DOCUMENT")))
