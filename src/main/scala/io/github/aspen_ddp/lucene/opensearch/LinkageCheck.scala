package io.github.aspen_ddp.lucene.opensearch

import org.apache.logging.log4j.LogManager

/** Forces the classes this plugin bundles to load and link when the node starts, so a packaging problem (a class
  * shaded or excluded by mistake, a clash with OpenSearch's own classes) shows up at startup in the node log
  */
object LinkageCheck:
  private val log = LogManager.getLogger(classOf[AspenEnginePlugin])

  def run(): Unit =
    val classes = Seq(
      classOf[io.github.aspen_ddp.lucene.AspenDirectory],
      classOf[io.github.aspen_ddp.lucene.AspenLog],
      classOf[com.google.protobuf.Message],
      classOf[io.netty.channel.Channel],
      classOf[com.github.luben.zstd.Zstd],
    )
    log.info("lucene-aspen-opensearch linkage check: " + classes.map(_.getName).mkString(", "))
