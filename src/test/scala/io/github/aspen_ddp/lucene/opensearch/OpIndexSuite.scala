package io.github.aspen_ddp.lucene.opensearch

import io.github.aspen_ddp.lucene.LogPosition
import org.scalatest.funsuite.AnyFunSuite
import org.scalatest.matchers.should.Matchers

import scala.collection.mutable
import scala.util.Random

/** `OpIndex.winners` against the direct reading of `Translog`'s rules: every trim marker checked for every operation */
class OpIndexSuite extends AnyFunSuite with Matchers:
  private final case class Op(p: LogPosition, seqNo: Long, term: Long)

  /** Drops what a marker covers, then of each sequence number keeps the highest term, the later in the log on a tie */
  private def reference(ops: Seq[Op], trims: Seq[TrimRecord], from: Long, to: Long): OpIndex.Winners =
    val best = mutable.HashMap.empty[Long, Op]
    var dropped = 0
    ops.filter(o => o.seqNo >= from && o.seqNo <= to).foreach: o =>
      val covered = trims.exists: t =>
        o.term < t.belowTerm && o.seqNo > t.aboveSeqNo && Ordering[LogPosition].lt(o.p, t.appliesBefore)
      if covered then
        dropped += 1
      else
        best.get(o.seqNo) match
          case Some(b) if b.term > o.term => dropped += 1
          case previous =>
            if previous.isDefined then dropped += 1
            best.put(o.seqNo, o)
    val winners = best.values.toSeq.sortBy(_.p)
    OpIndex.Winners(winners.map(_.p).toIndexedSeq, winners.map(_.seqNo).sorted.toIndexedSeq, dropped)

  private def indexOf(ops: Seq[Op], trims: Seq[(TrimRecord, LogPosition)]): OpIndex =
    val index = new OpIndex
    ops.foreach(o => index.add(o.p, o.seqNo, o.term, 10))
    trims.foreach((t, at) => index.addTrim(t, at))
    index

  test("winners: a marker drops older terms above its seqNo before it; the highest term, then the later, wins"):
    val ops = Seq(Op(LogPosition(1, 0), 0, 1), Op(LogPosition(1, 10), 1, 1), Op(LogPosition(1, 20), 2, 1),
      Op(LogPosition(1, 40), 2, 2), Op(LogPosition(1, 50), 1, 2), Op(LogPosition(1, 60), 1, 2),
      Op(LogPosition(1, 70), 3, 1))
    // Drops term-1 ops above seqNo 0 before position (1, 30): seqNos 1 and 2 at (1, 10) and (1, 20)
    val trims = Seq((TrimRecord(2, 0, LogPosition(1, 30)), LogPosition(1, 30)))
    val winners = indexOf(ops, trims).winners(0, 10)
    winners.positions shouldBe Seq(LogPosition(1, 0), LogPosition(1, 40), LogPosition(1, 60), LogPosition(1, 70))
    winners.seqNos shouldBe Seq(0L, 1L, 2L, 3L)
    winners.dropped shouldBe 3
    winners shouldBe reference(ops, trims.map(_._1), 0, 10)

  test("winners matches the direct reading of the rules on random histories"):
    val random = new Random(20261213L)
    (0 until 500).foreach: round =>
      var offset = 0
      val ops = Seq.fill(random.nextInt(60)):
        offset += 1 + random.nextInt(20)
        Op(LogPosition(offset / 100, offset % 100), random.nextInt(25).toLong, 1L + random.nextInt(4))
      val trims = Seq.fill(random.nextInt(8)):
        val before = random.nextInt(offset + 2)
        val appliesBefore = LogPosition(before / 100, before % 100)
        val t = TrimRecord(1L + random.nextInt(5), random.nextInt(27).toLong - 1, appliesBefore)
        (t, t.appliesBefore)
      val from = random.nextInt(25).toLong
      val to = from + random.nextInt(25)
      withClue(s"round $round, from $from to $to, ops $ops, trims $trims: "):
        indexOf(ops, trims).winners(from, to) shouldBe reference(ops, trims.map(_._1), from, to)
