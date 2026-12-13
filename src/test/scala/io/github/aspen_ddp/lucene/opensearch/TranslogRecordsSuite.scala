package io.github.aspen_ddp.lucene.opensearch

import io.github.aspen_ddp.lucene.LogPosition
import org.opensearch.index.translog.Translog
import org.scalatest.funsuite.AnyFunSuite

import java.io.IOException

class TranslogRecordsSuite extends AnyFunSuite:

  private def roundTrip(r: TranslogRecord): TranslogRecord =
    TranslogRecords.decode(TranslogRecords.encode(r))

  test("an Index op round-trips"):
    val op = Translog.Index("doc-1", 5L, 2L, "{\"a\":1}".getBytes("UTF-8"))
    roundTrip(OpRecord(op)) match
      case OpRecord(got) => assert(got == op)
      case other => fail(s"unexpected $other")

  test("a Delete op round-trips"):
    val op = Translog.Delete("doc-2", 6L, 2L)
    roundTrip(OpRecord(op)) match
      case OpRecord(got) => assert(got == op)
      case other => fail(s"unexpected $other")

  test("a NoOp op round-trips"):
    val op = Translog.NoOp(7L, 2L, "filling a gap")
    roundTrip(OpRecord(op)) match
      case OpRecord(got) => assert(got == op)
      case other => fail(s"unexpected $other")

  test("a trim record round-trips"):
    val r = TrimRecord(3L, 41L, LogPosition(2L, 100))
    assert(roundTrip(r) == r)

  test("a global checkpoint record round-trips"):
    val r = GlobalCheckpointRecord(-1L, 9L)
    assert(roundTrip(r) == r)
    val r2 = GlobalCheckpointRecord(123456789L, 9L)
    assert(roundTrip(r2) == r2)

  test("a chunk record round-trips, and an op's chunks put together are its op record"):
    roundTrip(ChunkRecord(2, 5, Array[Byte](1, 2, 3))) match
      case ChunkRecord(index, count, bytes) =>
        assert(index == 2 && count == 5 && bytes.toSeq == Seq[Byte](1, 2, 3))
      case other => fail(s"unexpected $other")
    val op = Translog.Index("doc-big", 5L, 2L, ("x" * 20000).getBytes("UTF-8"))
    val whole = TranslogRecords.encode(OpRecord(op))
    val chunks = TranslogRecords.split(whole, 4096)
    assert(chunks.size > 4 && chunks.forall(_.length <= 4096))
    val decoded = chunks.map(TranslogRecords.decode).collect { case c: ChunkRecord => c }
    assert(decoded.map(_.index) == chunks.indices && decoded.forall(_.count == chunks.size))
    assert(decoded.flatMap(_.bytes).toArray.sameElements(whole))
    assert(TranslogRecords.split(whole, whole.length) == Seq(whole))

  test("a chunk record with its index or count out of range fails with IOException"):
    for (index, count) <- Seq((0, 1), (3, 3), (-1, 3), (5, 2)) do
      val out = org.opensearch.common.io.stream.BytesStreamOutput()
      out.writeByte(TranslogRecords.FormatVersion)
      out.writeByte(4)
      out.writeVInt(index)
      out.writeVInt(count)
      out.writeByteArray(Array[Byte](1))
      val bytes = org.opensearch.core.common.bytes.BytesReference.toBytes(out.bytes())
      assertThrows[IOException](TranslogRecords.decode(bytes))

  test("an unknown version fails with IOException"):
    val bytes = TranslogRecords.encode(GlobalCheckpointRecord(1L, 1L))
    bytes(0) = 9
    assertThrows[IOException](TranslogRecords.decode(bytes))

  test("an unknown type fails with IOException"):
    val bytes = TranslogRecords.encode(GlobalCheckpointRecord(1L, 1L))
    bytes(1) = 77
    assertThrows[IOException](TranslogRecords.decode(bytes))

  test("a location maps back to its position"):
    val p = LogPosition(4L, 12345)
    val l = TranslogRecords.location(p, 10)
    assert(l.generation == 4L && l.translogLocation == 12345L && l.size == 10)
    assert(TranslogRecords.position(l) == p)
