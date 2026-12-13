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
