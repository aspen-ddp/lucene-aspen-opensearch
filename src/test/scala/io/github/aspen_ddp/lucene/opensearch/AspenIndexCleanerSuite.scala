package io.github.aspen_ddp.lucene.opensearch

import org.opensearch.Version
import org.opensearch.cluster.metadata.{IndexMetadata, Metadata}
import org.opensearch.cluster.node.{DiscoveryNode, DiscoveryNodes}
import org.opensearch.cluster.service.ClusterService
import org.opensearch.cluster.{ClusterChangedEvent, ClusterName, ClusterState, ClusterStateTaskConfig,
  ClusterStateTaskExecutor, ClusterStateTaskListener, ClusterStateUpdateTask, NotClusterManagerException}
import org.opensearch.common.settings.{ClusterSettings, Settings}
import org.opensearch.core.common.transport.TransportAddress
import org.opensearch.threadpool.{TestThreadPool, ThreadPool}
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import java.net.InetAddress
import java.util.concurrent.{ConcurrentLinkedQueue, TimeUnit}
import java.util.concurrent.atomic.AtomicInteger
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

/** `AspenIndexCleaner`'s handling of its cluster state tasks, over a `ClusterService` that only records the tasks
  * submitted to it (and answers each through `onSubmit`) and returns a fixed applied state
  */
class AspenIndexCleanerSuite extends AnyFunSuite with Matchers:
  private val local =
    new DiscoveryNode("n1", new TransportAddress(InetAddress.getLoopbackAddress, 9300), Version.CURRENT)

  /** A submitted task, and when it was submitted (`System.nanoTime`) */
  private final case class Submitted(source: String, task: ClusterStateUpdateTask, at: Long)

  private final class FakeClusterService(threadPool: ThreadPool, applied: ClusterState,
                                         onSubmit: Submitted => Unit)
      extends ClusterService(Settings.EMPTY, new ClusterSettings(Settings.EMPTY,
        ClusterSettings.BUILT_IN_CLUSTER_SETTINGS), threadPool):
    val submitted = ConcurrentLinkedQueue[Submitted]()

    override def state(): ClusterState = applied

    override def submitStateUpdateTasks[T](source: String, tasks: java.util.Map[T, ClusterStateTaskListener],
                                           config: ClusterStateTaskConfig,
                                           executor: ClusterStateTaskExecutor[T]): Unit =
      tasks.keySet.asScala.foreach:
        case t: ClusterStateUpdateTask =>
          val s = Submitted(source, t, System.nanoTime())
          submitted.add(s)
          onSubmit(s)
        case other => fail(s"unexpected task $other")

  private def aspenIndex(name: String, uuid: String): IndexMetadata =
    IndexMetadata.builder(name)
      .settings(Settings.builder()
        .put(IndexMetadata.SETTING_VERSION_CREATED, Version.CURRENT)
        .put(IndexMetadata.SETTING_INDEX_UUID, uuid)
        .put(AspenEnginePlugin.Enabled.getKey, true)
        .put("index.store.type", AspenStoreSettings.StoreType))
      .numberOfShards(2)
      .numberOfReplicas(0)
      .build()

  /** A state in which this node is the elected cluster manager, with `indices` and `deletions` */
  private def managerState(indices: Seq[IndexMetadata], deletions: AspenDeletions = AspenDeletions.Empty)
      : ClusterState =
    val metadata = Metadata.builder()
    indices.foreach(metadata.put(_, false))
    if deletions.pending.nonEmpty then
      metadata.putCustom(AspenDeletions.TYPE, deletions)
    ClusterState.builder(ClusterName.DEFAULT)
      .nodes(DiscoveryNodes.builder().add(local).localNodeId(local.getId).clusterManagerNodeId(local.getId))
      .metadata(metadata)
      .build()

  /** Runs `body` with a cleaner over a fake cluster service applying `applied`, and a count of `node` calls */
  private def withCleaner[T](applied: ClusterState, onSubmit: Submitted => Unit)
                            (body: (AspenIndexCleaner, FakeClusterService, AtomicInteger) => T): T =
    val pool = new TestThreadPool("aspen-index-cleaner")
    try
      val service = FakeClusterService(pool, applied, onSubmit)
      val nodeCalls = AtomicInteger()
      val cleaner = new AspenIndexCleaner(service, pool, () => { nodeCalls.incrementAndGet(); None })
      body(cleaner, service, nodeCalls)
    finally ThreadPool.terminate(pool, 10, TimeUnit.SECONDS)

  private def adds(service: FakeClusterService): Seq[Submitted] =
    service.submitted.asScala.toSeq.filter(_.source.startsWith("aspen-deletions: add"))

  private def eventually(timeout: FiniteDuration)(condition: => Boolean): Unit =
    val deadline = timeout.fromNow
    while !condition && deadline.hasTimeLeft() do
      Thread.sleep(20)
    assert(condition, s"not within $timeout")

  private val deletedFrom = managerState(Seq(aspenIndex("a", "U1")))
  private val deletedState = managerState(Seq.empty)

  test("NotClusterManagerException on recording a deletion ends it: no resubmission"):
    withCleaner(deletedState, s => s.task.onFailure(s.source, new NotClusterManagerException("stepped down"))):
      (cleaner, service, _) =>
        cleaner.clusterChanged(new ClusterChangedEvent("delete", deletedState, deletedFrom))
        Thread.sleep(1500)
        adds(service).size shouldBe 1

  test("any failure once this node is no longer cluster manager ends it too"):
    val follower = ClusterState.builder(deletedState)
      .nodes(DiscoveryNodes.builder().add(local).localNodeId(local.getId)).build()
    withCleaner(follower, s => s.task.onFailure(s.source, new RuntimeException("publication failed"))):
      (cleaner, service, _) =>
        cleaner.clusterChanged(new ClusterChangedEvent("delete", deletedState, deletedFrom))
        Thread.sleep(1500)
        adds(service).size shouldBe 1

  test("another failure while still cluster manager is resubmitted after a backoff, not at once"):
    val failures = AtomicInteger()
    withCleaner(deletedState, s =>
      if failures.getAndIncrement() == 0 then
        s.task.onFailure(s.source, new RuntimeException("injected"))
    ): (cleaner, service, _) =>
      cleaner.clusterChanged(new ClusterChangedEvent("delete", deletedState, deletedFrom))
      Thread.sleep(300)
      adds(service).size shouldBe 1
      eventually(5.seconds)(adds(service).size == 2)
      val Seq(first, second) = adds(service)
      (second.at - first.at).nanos should be >= 900.millis

  test("recording skips an index whose UUID is in the cluster state again"):
    withCleaner(deletedState, _ => ()): (cleaner, service, _) =>
      cleaner.clusterChanged(new ClusterChangedEvent("delete", deletedState, deletedFrom))
      val Seq(add) = adds(service)
      AspenDeletions.get(add.task.execute(deletedState)).pending shouldBe Map("U1" -> 2)
      AspenDeletions.get(add.task.execute(deletedFrom)).pending shouldBe empty

  test("a pending entry whose index is in the cluster state again is dropped, and its Aspen indexes kept"):
    val imported = managerState(Seq(aspenIndex("a", "U1")), AspenDeletions(Map("U1" -> 2, "U2" -> 1)))
    withCleaner(imported, _ => ()): (cleaner, service, nodeCalls) =>
      cleaner.clusterChanged(new ClusterChangedEvent("import dangling", imported, deletedState))
      val drops = service.submitted.asScala.toSeq.filter(_.source == "aspen-deletions: drop [U1]")
      drops.size shouldBe 1
      AspenDeletions.get(drops.head.task.execute(imported)).pending shouldBe Map("U2" -> 1)
      // Only U2's deletion ran (and found no client): nothing touched U1's Aspen indexes
      eventually(5.seconds)(nodeCalls.get == 1)
      Thread.sleep(200)
      nodeCalls.get shouldBe 1
      // A second cluster state while the drop is in flight submits no second one
      cleaner.clusterChanged(new ClusterChangedEvent("again", imported, imported))
      service.submitted.asScala.count(_.source == "aspen-deletions: drop [U1]") shouldBe 1
