package io.github.aspen_ddp.lucene.opensearch

import io.github.aspen_ddp.lucene.LogPosition
import org.opensearch.common.io.stream.BytesStreamOutput
import org.opensearch.index.translog.Translog

import org.opensearch.core.common.bytes.BytesReference

import java.io.IOException
import java.nio.ByteBuffer
import java.util.List as JList

/** A record in a shard's translog AspenLog */
sealed trait TranslogRecord

/** A translog operation */
final case class OpRecord(op: Translog.Operation) extends TranslogRecord

/** Operations of terms below `belowTerm` and with sequence numbers above `aboveSeqNo`, written before `appliesBefore`,
  * are trimmed
  */
final case class TrimRecord(belowTerm: Long, aboveSeqNo: Long, appliesBefore: LogPosition) extends TranslogRecord

/** The global checkpoint, as of `primaryTerm` */
final case class GlobalCheckpointRecord(globalCheckpoint: Long, primaryTerm: Long) extends TranslogRecord

/** Record format: byte 0 is the version, byte 1 the type, then a stream body */
object TranslogRecords:
  val FormatVersion: Byte = 1

  private val TypeOp: Byte = 1
  private val TypeTrim: Byte = 2
  private val TypeGlobalCheckpoint: Byte = 3

  def encode(r: TranslogRecord): Array[Byte] =
    val out = BytesStreamOutput()
    out.writeByte(FormatVersion)
    r match
      case OpRecord(op) =>
        out.writeByte(TypeOp)
        Translog.writeOperations(out, JList.of(op))
      case TrimRecord(belowTerm, aboveSeqNo, appliesBefore) =>
        out.writeByte(TypeTrim)
        out.writeZLong(belowTerm)
        out.writeZLong(aboveSeqNo)
        out.writeVLong(appliesBefore.segment)
        out.writeVInt(appliesBefore.offset)
      case GlobalCheckpointRecord(globalCheckpoint, primaryTerm) =>
        out.writeByte(TypeGlobalCheckpoint)
        out.writeZLong(globalCheckpoint)
        out.writeZLong(primaryTerm)
    BytesReference.toBytes(out.bytes())

  /** @throws IOException for an unknown version or type */
  def decode(bytes: Array[Byte]): TranslogRecord =
    if bytes.length < 2 then
      throw IOException(s"translog record too short: ${bytes.length} bytes")
    if bytes(0) != FormatVersion then
      throw IOException(s"unknown translog record version ${bytes(0)}")
    val in = BytesReference.fromByteBuffer(ByteBuffer.wrap(bytes, 2, bytes.length - 2)).streamInput()
    bytes(1) match
      case TypeOp =>
        val ops = Translog.readOperations(in, "aspen")
        if ops.size() != 1 then
          throw IOException(s"translog op record holds ${ops.size()} operations")
        OpRecord(ops.get(0))
      case TypeTrim =>
        val belowTerm = in.readZLong()
        val aboveSeqNo = in.readZLong()
        val segment = in.readVLong()
        val offset = in.readVInt()
        TrimRecord(belowTerm, aboveSeqNo, LogPosition(segment, offset))
      case TypeGlobalCheckpoint =>
        GlobalCheckpointRecord(in.readZLong(), in.readZLong())
      case t =>
        throw IOException(s"unknown translog record type $t")

  /** generation = segment, translogLocation = offset */
  def location(p: LogPosition, size: Int): Translog.Location =
    Translog.Location(p.segment, p.offset.toLong, size)

  def position(l: Translog.Location): LogPosition =
    LogPosition(l.generation, l.translogLocation.toInt)
