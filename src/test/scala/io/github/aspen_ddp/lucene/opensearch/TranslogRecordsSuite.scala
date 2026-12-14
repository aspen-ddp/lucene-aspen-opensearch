package io.github.aspen_ddp.lucene.opensearch

import io.github.aspen_ddp.lucene.LogPosition
import org.opensearch.common.io.stream.BytesStreamOutput
import org.opensearch.core.common.bytes.BytesReference
import org.opensearch.index.translog.Translog
import org.scalatest.funsuite.AnyFunSuite

import java.io.IOException
import java.util.List as JList

class TranslogRecordsSuite extends AnyFunSuite:

  private def roundTrip(r: TranslogRecord): TranslogRecord =
    TranslogRecords.decode(TranslogRecords.encode(r))

  /** A record of type `recordType` in the current format, its body written by `body` */
  private def record(recordType: Int)(body: BytesStreamOutput => Unit): Array[Byte] =
    val out = BytesStreamOutput()
    out.writeByte(TranslogRecords.FormatVersion)
    out.writeByte(recordType.toByte)
    body(out)
    BytesReference.toBytes(out.bytes())

  /** One record of each type */
  private val everyType: Seq[(String, Array[Byte])] = Seq(
    "op" -> TranslogRecords.encode(OpRecord(Translog.Index("doc-1", 5L, 2L, "{\"a\":1}".getBytes("UTF-8")))),
    "trim" -> TranslogRecords.encode(TrimRecord(3L, 41L, LogPosition(2L, 100))),
    "global checkpoint" -> TranslogRecords.encode(GlobalCheckpointRecord(123456789L, 9L)),
    "chunk" -> TranslogRecords.encode(ChunkRecord(1, 3, Array.fill[Byte](40)(5))))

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
      val bytes = record(4): out =>
        out.writeVInt(index)
        out.writeVInt(count)
        out.writeByteArray(Array[Byte](1))
      assertThrows[IOException](TranslogRecords.decode(bytes))
      assertThrows[IOException](TranslogRecords.chunkHeader(bytes))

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

  test("a record cut short fails with IOException, for every type and every cut"):
    for (name, bytes) <- everyType; length <- 2 until bytes.length do
      withClue(s"$name record cut to $length of ${bytes.length} bytes: "):
        assertThrows[IOException](TranslogRecords.decode(bytes.take(length)))
    assertThrows[IOException](TranslogRecords.decode(Array[Byte](TranslogRecords.FormatVersion)))

  test("trailing bytes after a record fail with IOException, for every type"):
    for (name, bytes) <- everyType do
      withClue(s"$name record: "):
        assertThrows[IOException](TranslogRecords.decode(bytes :+ 0.toByte))

  test("an op record holding other than one operation fails with IOException"):
    val ops = JList.of[Translog.Operation](Translog.NoOp(1L, 1L, "one"), Translog.NoOp(2L, 1L, "two"))
    for held <- Seq(ops, JList.of[Translog.Operation]()) do
      val bytes = record(1)(out => Translog.writeOperations(out, held))
      val e = intercept[IOException](TranslogRecords.decode(bytes))
      assert(e.getMessage.contains(s"holds ${held.size} operations"), e.getMessage)

  test("a chunk's header is read without its bytes"):
    assert(TranslogRecords.chunkHeader(TranslogRecords.encode(ChunkRecord(2, 5, Array[Byte](1, 2, 3)))) == (2, 5))
    assertThrows[IOException](TranslogRecords.chunkHeader(TranslogRecords.encode(GlobalCheckpointRecord(1L, 1L))))
