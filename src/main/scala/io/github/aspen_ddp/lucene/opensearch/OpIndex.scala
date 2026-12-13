package io.github.aspen_ddp.lucene.opensearch

import io.github.aspen_ddp.lucene.LogPosition
import org.opensearch.index.seqno.SequenceNumbers

import scala.collection.mutable

/** In-memory index of the retained log: the position, sequence number, primary term and size of every operation, in
  * log order, and the trim markers. Not thread-safe: `AspenTranslogManager` guards it with its state lock
  */
final class OpIndex:
  import OpIndex.*

  private val ops = new java.util.TreeMap[LogPosition, Entry](Ordering[LogPosition])
  private val trims = mutable.ArrayBuffer.empty[(TrimRecord, LogPosition)]
  private var totalBytes = 0L
  private var max = SequenceNumbers.NO_OPS_PERFORMED
  /** `opsAbove` answers by sequence number, kept up to date as ops are added. The callers ask about one or two
    * values at a time (the safe commit's local checkpoint, the last commit's), each changing only on a flush
    */
  private val above = mutable.LinkedHashMap.empty[Long, Totals]

  /** Records the operation at `p`, added `size` bytes long at `addedAt` (epoch milliseconds) */
  def add(p: LogPosition, seqNo: Long, term: Long, size: Int, addedAt: Long = System.currentTimeMillis()): Unit =
    ops.put(p, Entry(seqNo, term, size, addedAt))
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

  /** The highest sequence number of the retained operations, `NO_OPS_PERFORMED` if there are none */
  def maxSeqNo: Long = max

  /** When the oldest retained operation was added (epoch milliseconds), if any */
  def oldestAddedAt: Option[Long] = Option(ops.firstEntry()).map(_.getValue.addedAt)

object OpIndex:
  /** An operation of the log. `addedAt` is when this process added or loaded it */
  final case class Entry(seqNo: Long, term: Long, size: Int, addedAt: Long)

  private final case class Totals(var count: Int, var bytes: Long)

  private val CachedQueries = 4
