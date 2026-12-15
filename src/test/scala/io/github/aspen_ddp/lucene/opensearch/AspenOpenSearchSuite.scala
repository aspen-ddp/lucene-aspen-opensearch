package io.github.aspen_ddp.lucene.opensearch

import io.github.aspen_ddp.aspen.{IntegrationTestSuite, TestLoggingConfig}
import io.github.aspen_ddp.aspen.common.ida.{IDA, RandomAccessReedSolomon}
import io.github.aspen_ddp.aspen.client.{ObjectAllocatorId, PoolObjectAllocatorId}
import io.github.aspen_ddp.lucene.{AspenIndex, DirectoryOptions, IndexConfig}
import org.opensearch.common.settings.Settings
import org.opensearch.common.util.io.IOUtils
import org.opensearch.plugins.Plugin

import java.nio.file.Files
import scala.concurrent.{ExecutionContext, Future, blocking}
import scala.concurrent.duration.*

/** Base of the suites that run against an in-memory Aspen system. The pool stores objects with a RandomAccessReedSolomon
  * IDA, as lucene-aspen requires (append and range reads).
  */
abstract class AspenOpenSearchSuite extends IntegrationTestSuite:
  // Silences logging in the forked test JVM, as Aspen's suites do
  TestLoggingConfig

  override def testIda: IDA = RandomAccessReedSolomon(5, 3, 4, 64)

  /** Runs a blocking call off the test's own execution context. A `LinkageError` (a class OpenSearch's test classes
    * could not load or initialise) fails the test, rather than leaving its future incomplete
    */
  def blockingly[T](fn: => T): Future[T] =
    Future(blocking(try fn catch case e: LinkageError => throw new RuntimeException(e)))(using ExecutionContext.global)

  def poolAllocatorId: ObjectAllocatorId = PoolObjectAllocatorId(radicle.poolId)

  /** Creates an index on the test pool for both allocators */
  def newIndex(name: String = testName, chunkSize: Int = 4096): Future[AspenIndex] =
    AspenIndex.create(client, name, IndexConfig(poolAllocatorId, poolAllocatorId, chunkSize))(using executionContext)

  /** The directory options of `withCluster`'s nodes unless a suite passes its own: `AspenNode.directoryOptions`, as a
    * real node's (`TestAspenPlugin` names each node's leases after its id)
    */
  def clusterOptions: DirectoryOptions = AspenNode.directoryOptions("test-cluster")

  /** How long a primary's own scheduled refresh may take to make a write searchable on it, from the write's
    * acknowledgement: up to one refresh interval for the refresh to be scheduled, then Lucene's flush of the new
    * segment into Aspen. Nothing promises a bound on the flush. Each suite's in-memory Aspen system runs on one thread
    * (the suite's serial execution context), so with every suite running at once the flush of 20 documents, about
    * 0.3 s alone, has taken 4.5 s; a CPU burner alone does the same to a suite run on its own
    */
  val PrimaryRefreshLimit: FiniteDuration = 30.seconds

  /** The longest a successful `obtainLock` under `options` may take: it retries until `lockWait` has passed, and its
    * last attempt, an Aspen transaction like the others, may complete after that. Under the whole test run's load an
    * attempt has taken over 0.2 s past the deadline
    */
  def obtainLockLimit(options: DirectoryOptions): FiniteDuration = options.lockWait + 2.seconds

  /** Runs `body` on a `TestCluster` of `nodes` nodes over this test's in-memory Aspen system (shard indexes on the test
    * pool, with `chunkSize` chunks), in a scratch directory; then closes the cluster and deletes the directory. All of
    * it runs `blockingly`, so the in-memory system, which runs on this suite's `executionContext`, keeps running
    */
  def withCluster[T](nodes: Int, options: DirectoryOptions = clusterOptions, chunkSize: Int = 64 * 1024,
                     settings: Settings = Settings.EMPTY, nodeSettings: Int => Settings = _ => Settings.EMPTY,
                     plugins: Seq[Class[? <: Plugin]] = Seq.empty)
                    (body: TestCluster => T): Future[T] =
    given ExecutionContext = executionContext
    val systemId = TestAspenSystems.register(client, IndexConfig(poolAllocatorId, poolAllocatorId, chunkSize), options)
    blockingly:
      val dir = Files.createTempDirectory("aspen-test-cluster")
      try
        val cluster = TestCluster(systemId, nodes, dir, settings, nodeSettings, plugins)
        try body(cluster)
        finally cluster.close()
      finally
        TestAspenSystems.unregister(systemId)
        IOUtils.rm(dir)
