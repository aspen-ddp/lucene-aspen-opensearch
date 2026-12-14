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

  /** Runs `body` on a `TestCluster` of `nodes` nodes over this test's in-memory Aspen system (shard indexes on the test
    * pool, with `chunkSize` chunks), in a scratch directory; then closes the cluster and deletes the directory. All of
    * it runs `blockingly`, so the in-memory system, which runs on this suite's `executionContext`, keeps running
    */
  def withCluster[T](nodes: Int, options: DirectoryOptions = clusterOptions, chunkSize: Int = 64 * 1024,
                     settings: Settings = Settings.EMPTY, plugins: Seq[Class[? <: Plugin]] = Seq.empty)
                    (body: TestCluster => T): Future[T] =
    given ExecutionContext = executionContext
    val systemId = TestAspenSystems.register(client, IndexConfig(poolAllocatorId, poolAllocatorId, chunkSize), options)
    blockingly:
      val dir = Files.createTempDirectory("aspen-test-cluster")
      try
        val cluster = TestCluster(systemId, nodes, dir, settings, plugins)
        try body(cluster)
        finally cluster.close()
      finally
        TestAspenSystems.unregister(systemId)
        IOUtils.rm(dir)
