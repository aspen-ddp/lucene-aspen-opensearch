package io.github.aspen_ddp.lucene.opensearch

import org.opensearch.index.seqno.SequenceNumbers

/** The sequence-number state an Aspen primary adds to the user data of each NRT checkpoint it publishes, which a
  * read-only replica reads back from the checkpoint's `SegmentInfos`. The other keys (history and translog UUIDs) are
  * the writer's last commit's, which the publisher keeps
  */
object CheckpointUserData:
  /** The primary term of the primary that published the checkpoint */
  val PrimaryTermKey = "aspen.primary_term"

  /** The published point holds every operation up to `localCheckpoint`, the processed checkpoint captured before the
    * refresh. It may hold later ones too, so `localCheckpoint` is also given as the max sequence number: a reader
    * knows of nothing above it for certain
    */
  def encode(localCheckpoint: Long, primaryTerm: Long): java.util.Map[String, String] =
    java.util.Map.of(
      SequenceNumbers.LOCAL_CHECKPOINT_KEY, localCheckpoint.toString,
      SequenceNumbers.MAX_SEQ_NO, localCheckpoint.toString,
      PrimaryTermKey, primaryTerm.toString)

  /** @param primaryTerm `None` for user data without `PrimaryTermKey`, such as a commit's */
  final case class Decoded(localCheckpoint: Long, maxSeqNo: Long, primaryTerm: Option[Long])

  /** Reads a checkpoint's user data, or a commit's. A missing sequence number is `NO_OPS_PERFORMED`, as OpenSearch
    * reads a commit's
    */
  def decode(userData: java.util.Map[String, String]): Decoded =
    val info = SequenceNumbers.loadSeqNoInfoFromLuceneCommit(userData.entrySet())
    Decoded(info.localCheckpoint, info.maxSeqNo, Option(userData.get(PrimaryTermKey)).map(_.toLong))
