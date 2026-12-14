package io.github.aspen_ddp.lucene.opensearch

import org.opensearch.cluster.{ClusterName, ClusterState, NamedDiff}
import org.opensearch.cluster.metadata.Metadata
import org.opensearch.common.io.stream.BytesStreamOutput
import org.opensearch.common.xcontent.json.JsonXContent
import org.opensearch.core.common.io.stream.{NamedWriteableAwareStreamInput, NamedWriteableRegistry}
import org.opensearch.core.xcontent.{DeprecationHandler, NamedXContentRegistry, ToXContent}
import org.scalatest.funsuite.AnyFunSuite

import java.util.EnumSet
import scala.jdk.CollectionConverters.*

class AspenDeletionsSuite extends AnyFunSuite:
  private val plugin = new AspenEnginePlugin
  private val writeables = new NamedWriteableRegistry(plugin.getNamedWriteables)
  private val xContent = new NamedXContentRegistry(plugin.getNamedXContent)

  private val two = AspenDeletions(Map("uuid-a" -> 3, "uuid-b" -> 1))

  /** Writes `custom` as a named writeable and reads it back through the plugin's registry, as cluster state does */
  private def streamed(custom: Metadata.Custom): Metadata.Custom =
    val out = new BytesStreamOutput()
    out.writeNamedWriteable(custom)
    val in = new NamedWriteableAwareStreamInput(out.bytes.streamInput, writeables)
    in.readNamedWriteable(classOf[Metadata.Custom])

  test("an AspenDeletions survives a stream round trip, empty or not"):
    assert(streamed(two) == two)
    assert(streamed(AspenDeletions(Map.empty)) == AspenDeletions(Map.empty))

  test("an AspenDeletions survives an x-content round trip through the plugin's registry"):
    val builder = JsonXContent.contentBuilder()
    builder.startObject()
    two.toXContent(builder, ToXContent.EMPTY_PARAMS)
    builder.endObject()
    val parser = JsonXContent.jsonXContent.createParser(xContent, DeprecationHandler.THROW_UNSUPPORTED_OPERATION,
      builder.toString)
    // As Metadata reads a custom: positioned on the object's start
    parser.nextToken()
    assert(Metadata.Custom.fromXContent(parser, AspenDeletions.TYPE) == two)

  test("a diff between two AspenDeletions streams and applies"):
    val after = AspenDeletions(Map("uuid-b" -> 1, "uuid-c" -> 5))
    val out = new BytesStreamOutput()
    out.writeNamedWriteable(after.diff(two).asInstanceOf[NamedDiff[Metadata.Custom]])
    val in = new NamedWriteableAwareStreamInput(out.bytes.streamInput, writeables)
    val diff = in.readNamedWriteable(classOf[NamedDiff[?]]).asInstanceOf[NamedDiff[Metadata.Custom]]
    assert(diff.getWriteableName == AspenDeletions.TYPE)
    assert(diff.apply(two) == after)

  test("it is persisted with the gateway metadata and returned by the cluster state API, and empty when absent"):
    assert(two.context() == EnumSet.of(Metadata.XContentContext.GATEWAY, Metadata.XContentContext.API))
    val empty = ClusterState.builder(ClusterName.DEFAULT).build()
    assert(AspenDeletions.get(empty).pending.isEmpty)
    val withIt = ClusterState.builder(empty).metadata(Metadata.builder().putCustom(AspenDeletions.TYPE, two)).build()
    assert(AspenDeletions.get(withIt) == two)

  test("adding and removing are idempotent"):
    assert(two.adding(Map("uuid-a" -> 3)) eq two)
    assert(two.removing("uuid-z") eq two)
    assert(two.adding(Map("uuid-c" -> 2)).pending == two.pending + ("uuid-c" -> 2))
    assert(two.removing("uuid-a").pending == Map("uuid-b" -> 1))
