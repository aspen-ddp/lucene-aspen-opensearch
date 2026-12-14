package io.github.aspen_ddp.lucene.opensearch

import io.github.aspen_ddp.lucene.Prewarm
import org.apache.logging.log4j.LogManager
import org.apache.lucene.analysis.standard.StandardAnalyzer
import org.apache.lucene.document.{Field, NumericDocValuesField, StoredField}
import org.apache.lucene.index.{Term, TieredMergePolicy}
import org.apache.lucene.search.IndexSearcher
import org.apache.lucene.search.similarities.BM25Similarity
import org.apache.lucene.store.Directory
import org.opensearch.cluster.ClusterModule
import org.opensearch.common.settings.Settings
import org.opensearch.common.unit.TimeValue
import org.opensearch.common.xcontent.XContentType
import org.opensearch.core.common.bytes.BytesArray
import org.opensearch.core.indices.breaker.NoneCircuitBreakerService
import org.opensearch.core.xcontent.NamedXContentRegistry
import org.opensearch.index.IndexSettings
import org.opensearch.index.codec.CodecService
import org.opensearch.index.engine.{Engine, EngineConfig, InternalEngine, TranslogHandler}
import org.opensearch.index.mapper.{IdFieldMapper, ParseContext, ParsedDocument, RoutingFieldMapper, SeqNoFieldMapper,
  SourceFieldMapper, Uid, VersionFieldMapper}
import org.opensearch.index.seqno.{RetentionLeases, SequenceNumbers}
import org.opensearch.index.translog.Translog
import org.opensearch.index.translog.listener.TranslogEventListener
import org.opensearch.threadpool.ThreadPool

import java.util.Collections
import java.util.concurrent.atomic.AtomicLong
import java.util.stream.Stream

/** `AspenPrimaryEngine` (OpenSearch's `InternalEngine` publishing each refresh) over an `AspenDirectory`, with `AspenTranslogProvider` as its translog provider. The
  * engine config follows `EngineTestCase.config`, built by hand because `EngineTestCase` cannot even be initialised
  * outside OpenSearch's randomized runner (its static setup needs OpenSearch's Java agent): a fixed
  * `TieredMergePolicy`, `StandardAnalyzer`, `BM25Similarity` and the default codec, and the global
  * checkpoint supplied by `globalCheckpoint` instead of a `ReplicationTracker`. `close` deletes the scratch translog
  * path; the engines and `dir` are the caller's to close
  *
  * @param dir usually an `AspenDirectory`, or a wrapper over one
  * @param durability the index's `index.translog.durability`
  * @param settings index settings added to the fixture's own
  * @param readOnlyReplica wires `config` as a read-only replica's (which needs `index.replication.type` to be
  *                        `SHARED_STORE` in `settings`)
  */
final class EngineFixture(dir: Directory, threadPool: ThreadPool, durability: Translog.Durability,
                          val provider: AspenTranslogProvider = AspenTranslogProvider(),
                          settings: Settings = Settings.EMPTY, readOnlyReplica: Boolean = false)
    extends AutoCloseable:
  val shard: ShardFixture = ShardFixture(dir, threadPool,
    Settings.builder().put(IndexSettings.INDEX_TRANSLOG_DURABILITY_SETTING.getKey, durability.name).put(settings)
      .build())

  /** The global checkpoint the engine sees */
  val globalCheckpoint: AtomicLong = AtomicLong(SequenceNumbers.NO_OPS_PERFORMED)
  val primaryTerm: AtomicLong = AtomicLong(1L)

  /** A new shard: an empty index associated with a new translog history in Aspen */
  def bootstrap(): Unit =
    shard.store.createEmpty(shard.indexSettings.getIndexVersionCreated.luceneVersion)
    val uuid = provider.createNewHistory(shard.context, SequenceNumbers.NO_OPS_PERFORMED, primaryTerm.get, null)
    shard.store.associateIndexWithNewTranslog(uuid)

  def config: EngineConfig =
    new EngineConfig.Builder()
      .shardId(shard.shardId)
      .threadPool(threadPool)
      .indexSettings(shard.indexSettings)
      .warmer(null)
      .store(shard.store)
      .mergePolicy(new TieredMergePolicy())
      .analyzer(new StandardAnalyzer())
      .similarity(new BM25Similarity())
      .codecService(new CodecService(null, shard.indexSettings, LogManager.getLogger(classOf[EngineFixture]),
        java.util.List.of()))
      .eventListener(new Engine.EventListener {})
      .queryCache(IndexSearcher.getDefaultQueryCache)
      .queryCachingPolicy(IndexSearcher.getDefaultQueryCachingPolicy)
      .translogConfig(shard.translogConfig)
      .flushMergesAfter(TimeValue.timeValueMinutes(5))
      .externalRefreshListener(Collections.emptyList())
      .internalRefreshListener(Collections.emptyList())
      .indexSort(null)
      .circuitBreakerService(new NoneCircuitBreakerService())
      .globalCheckpointSupplier(() => globalCheckpoint.get)
      .retentionLeasesSupplier(() => RetentionLeases.EMPTY)
      .primaryTermSupplier(() => primaryTerm.get)
      .tombstoneDocSupplier(EngineFixture.TombstoneDocs)
      .translogProvider(provider)
      .readOnlyReplica(readOnlyReplica)
      .build()

  /** Opens an engine on the shard and recovers it from its translog, as `EngineTestCase.createEngine` does
    *
    * @param listener told of translog events after the engine's own listener
    * @param warm     warms the engine's new readers (tests record the calls)
    */
  def openEngine(listener: TranslogEventListener = TranslogEventListener.NOOP_TRANSLOG_EVENT_LISTENER,
                 warm: AspenPrimaryEngine.Warm = Prewarm.warm): InternalEngine =
    val engine = new AspenPrimaryEngine(config, listener, warm)
    val handler = new TranslogHandler(EngineFixture.XContentRegistry, shard.indexSettings, engine)
    engine.translogManager().recoverFromTranslog(handler, engine.getProcessedLocalCheckpoint, Long.MaxValue)
    engine

  /** Indexes a document on the primary. With `Durability.REQUEST` it then syncs its location, as a write action does
    * before acknowledging
    */
  def index(engine: InternalEngine, id: String, source: String = "{}"): Engine.IndexResult =
    val doc = EngineFixture.parsedDoc(id, source)
    val result = engine.index(new Engine.Index(new Term(IdFieldMapper.NAME, Uid.encodeId(id)), primaryTerm.get, doc))
    Option(result.getFailure).foreach(e => throw e)
    if durability == Translog.Durability.REQUEST then
      engine.translogManager().ensureTranslogSynced(Stream.of(result.getTranslogLocation))
    result

  override def close(): Unit = shard.close()

object EngineFixture:
  val XContentRegistry: NamedXContentRegistry = new NamedXContentRegistry(ClusterModule.getNamedXWriteables)

  /** Tombstones as `EngineTestCase.tombstoneDocSupplier` makes them */
  val TombstoneDocs: EngineConfig.TombstoneDocSupplier = new EngineConfig.TombstoneDocSupplier:
    override def newDeleteTombstoneDoc(id: String): ParsedDocument = newDeleteTombstoneDoc(id, null)

    override def newDeleteTombstoneDoc(id: String, routing: String): ParsedDocument =
      val doc = new ParseContext.Document()
      doc.add(new Field(IdFieldMapper.NAME, Uid.encodeId(id), IdFieldMapper.Defaults.FIELD_TYPE))
      val version = new NumericDocValuesField(VersionFieldMapper.NAME, 0)
      doc.add(version)
      val seqID = tombstoneSeqID(doc)
      if routing != null then doc.add(new StoredField(RoutingFieldMapper.NAME, routing))
      new ParsedDocument(version, seqID, id, routing, java.util.List.of(doc), new BytesArray("{}"), XContentType.JSON,
        null)

    override def newNoopTombstoneDoc(reason: String): ParsedDocument =
      val doc = new ParseContext.Document()
      val seqID = tombstoneSeqID(doc)
      val version = new NumericDocValuesField(VersionFieldMapper.NAME, 0)
      doc.add(version)
      val ref = new BytesArray(reason).toBytesRef
      doc.add(new StoredField(SourceFieldMapper.NAME, ref.bytes, ref.offset, ref.length))
      new ParsedDocument(version, seqID, null, null, java.util.List.of(doc), null, XContentType.JSON, null)

  /** Adds empty sequence-number fields, marked as a tombstone, to `doc` */
  private def tombstoneSeqID(doc: ParseContext.Document): SeqNoFieldMapper.SequenceIDFields =
    val seqID = SeqNoFieldMapper.SequenceIDFields.emptySeqID()
    doc.add(seqID.seqNo)
    doc.add(seqID.seqNoDocValue)
    doc.add(seqID.primaryTerm)
    seqID.tombstoneField.setLongValue(1)
    doc.add(seqID.tombstoneField)
    seqID

  /** A document with `_id`, `_version`, sequence-number fields and `source`, as `EngineTestCase.testParsedDocument` */
  def parsedDoc(id: String, source: String): ParsedDocument =
    val document = new ParseContext.Document()
    val uid = new Field(IdFieldMapper.NAME, Uid.encodeId(id), IdFieldMapper.Defaults.FIELD_TYPE)
    val version = new NumericDocValuesField("_version", 0)
    val seqID = SeqNoFieldMapper.SequenceIDFields.emptySeqID()
    document.add(uid)
    document.add(version)
    document.add(seqID.seqNo)
    document.add(seqID.seqNoDocValue)
    document.add(seqID.primaryTerm)
    val bytes = new BytesArray(source)
    val ref = bytes.toBytesRef
    document.add(new StoredField(SourceFieldMapper.NAME, ref.bytes, ref.offset, ref.length))
    new ParsedDocument(version, seqID, id, null, java.util.List.of(document), bytes, XContentType.JSON, null)
