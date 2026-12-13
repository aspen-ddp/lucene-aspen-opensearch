package io.github.aspen_ddp.lucene.opensearch

import io.github.aspen_ddp.lucene.LogPosition
import org.opensearch.index.seqno.SequenceNumbers

import scala.collection.mutable

/** In-memory index of the retained log: the position, sequence number, primary term and size of every operation, in
  * log order, and the trim markers. An operation split across chunk records is at its first chunk's position, and its
  * size is that of all its chunks. Not thread-safe: `AspenTranslogManager` guards it with its state lock
  */
final class OpIndex:
  import OpIndex.*

  private val ops = new java.util.TreeMap[LogPosition, Entry](Ordering[LogPosition])
  private val trims = mutable.ArrayBuffer.empty[(TrimRecord, LogPosition)]
  private var totalBytes = 0L
  private var max = SequenceNumbers.NO_OPS_PERFORMED
  /** `opsAbove` answers by sequence number, kept up to date as ops are added and dropped on a trim. The callers ask
    * about one or two values at a time (the safe commit's local checkpoint, the last commit's), each changing only on
    * a flush
    */
  private val above = mutable.LinkedHashMap.empty[Long, Totals]

  /** Records the operation at `p` (to `last`, its last chunk's position, if it is split), added `size` bytes long at
    * `addedAt` (epoch milliseconds)
    */
  def add(p: LogPosition, seqNo: Long, term: Long, size: Int, addedAt: Long = System.currentTimeMillis(),
          last: LogPosition = null): Unit =
    ops.put(p, Entry(seqNo, term, size, addedAt, if last == null then p else last))
    totalBytes += size
    max = math.max(max, seqNo)
    above.foreach: (from, totals) =>
      if seqNo > from then
        totals.count += 1
        totals.bytes += size

  /** Records a trim marker found at `at` */
  def addTrim(t: TrimRecord, at: LogPosition): Unit = trims += ((t, at))

  /** The trim markers in log order, with their positions */
  def trimMarkers: Seq[(TrimRecord, LogPosition)] = trims.toSeq

  def opCount: Int = ops.size

  def bytes: Long = totalBytes

  /** The number and bytes of the operations with a sequence number above `seqNo` */
  def opsAbove(seqNo: Long): (Int, Long) =
    val totals = above.getOrElse(seqNo, {
      val t = Totals(0, 0L)
      ops.values.forEach: e =>
        if e.seqNo > seqNo then
          t.count += 1
          t.bytes += e.size
      if above.size >= CachedQueries then above.remove(above.head._1)
      above.put(seqNo, t)
      t
    })
    (totals.count, totals.bytes)

  /** The position of the first operation, in log order, with a sequence number above `seqNo`: every operation before
    * it is at or below `seqNo`
    */
  def firstPositionAbove(seqNo: Long): Option[LogPosition] =
    val it = ops.entrySet.iterator
    var found = Option.empty[LogPosition]
    while found.isEmpty && it.hasNext do
      val entry = it.next()
      if entry.getValue.seqNo > seqNo then found = Some(entry.getKey)
    found

  /** `p`, or the first position of the operation whose chunks `p` falls inside of: a trim target that splits no op */
  def outsideOps(p: LogPosition): LogPosition =
    Option(ops.lowerEntry(p)) match
      case Some(e) if Ordering[LogPosition].gteq(e.getValue.last, p) => e.getKey
      case _ => p

  /** Forgets the operations and trim markers before `p`, the log having been trimmed there */
  def trimmedBefore(p: LogPosition): Unit =
    val gone = ops.headMap(p)
    gone.values.forEach(e => totalBytes -= e.size)
    gone.clear()
    trims.filterInPlace((_, at) => Ordering[LogPosition].gteq(at, p))
    max = SequenceNumbers.NO_OPS_PERFORMED
    ops.values.forEach(e => max = math.max(max, e.seqNo))
    above.clear()

  /** The highest sequence number of the retained operations, `NO_OPS_PERFORMED` if there are none */
  def maxSeqNo: Long = max

  /** When the oldest retained operation was added (epoch milliseconds), if any */
  def oldestAddedAt: Option[Long] = Option(ops.firstEntry()).map(_.getValue.addedAt)

  /** The operations a snapshot of sequence numbers `from` to `to` (inclusive) yields, as `Translog`'s snapshots resolve
    * them: an operation a trim marker covers is dropped, then of the operations of one sequence number the one of the
    * highest primary term wins, and of those the later in the log
    */
  def winners(from: Long, to: Long): Winners =
    val best = mutable.HashMap.empty[Long, (LogPosition, Long)]
    var dropped = 0
    ops.forEach: (p, e) =>
      if e.seqNo >= from && e.seqNo <= to then
        if trims.exists((t, _) => covers(t, p, e)) then
          dropped += 1
        else
          best.get(e.seqNo) match
            case Some((_, term)) if term > e.term => dropped += 1
            case previous =>
              if previous.isDefined then dropped += 1
              best.put(e.seqNo, (p, e.term))
    val byPosition = best.iterator.map((seqNo, pt) => (pt._1, seqNo)).toArray.sortBy(_._1)
    Winners(byPosition.map(_._1).toIndexedSeq, byPosition.map(_._2).sorted.toIndexedSeq, dropped)

object OpIndex:
  /** An operation of the log, its last record at `last`. `addedAt` is when this process added or loaded it */
  final case class Entry(seqNo: Long, term: Long, size: Int, addedAt: Long, last: LogPosition)

  /** A snapshot's operations: their positions in log order, their sequence numbers in order, and how many operations
    * in range lost to a duplicate or a trim marker
    */
  final case class Winners(positions: IndexedSeq[LogPosition], seqNos: IndexedSeq[Long], dropped: Int)

  /** A trim marker drops an operation of an older term than `belowTerm`, above `aboveSeqNo`, before the marker */
  private def covers(t: TrimRecord, p: LogPosition, e: Entry): Boolean =
    e.term < t.belowTerm && e.seqNo > t.aboveSeqNo && Ordering[LogPosition].lt(p, t.appliesBefore)

  private final case class Totals(var count: Int, var bytes: Long)

  private val CachedQueries = 4
