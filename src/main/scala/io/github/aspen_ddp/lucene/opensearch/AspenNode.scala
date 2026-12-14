package io.github.aspen_ddp.lucene.opensearch

import io.github.aspen_ddp.aspen.client.AspenClient
import io.github.aspen_ddp.lucene.{DirectoryOptions, IndexConfig}

import scala.concurrent.ExecutionContext
import scala.util.Try

/** What a node's Aspen shards share: the node's `AspenClient`, the configuration of the shard indexes it creates, and
  * the options of their directories. Crash-only: nothing depends on `close`, which only releases the client early
  *
  * @param release closes the client and what it runs on, best-effort; run once by `close`
  */
final class AspenNode(val client: AspenClient, val config: IndexConfig, val options: DirectoryOptions,
                      release: () => Unit = () => ())(using val executionContext: ExecutionContext):
  private val released = java.util.concurrent.atomic.AtomicBoolean(false)

  /** Releases the client, best-effort; later calls do nothing */
  def close(): Unit =
    if released.compareAndSet(false, true) then
      Try(release())

object AspenNode:
  /** lucene-aspen's default directory options, with leases naming the node, and `write.lock` waited for until a crashed
    * holder's lease could have expired (`leaseExpiry` plus one renewal interval). Only takeovers at an equal primary
    * term wait (the engine's lock token is its term, and a higher term takes the lock at once): an aborted relocation
    * hand-off whose target died holding the lock. The wait is long enough that the source's reopening does not use up
    * OpenSearch's allocation retries
    */
  def directoryOptions(nodeId: String): DirectoryOptions =
    val defaults = DirectoryOptions()
    defaults.copy(holder = nodeId, lockWait = defaults.leaseExpiry + defaults.leaseRenewInterval)
