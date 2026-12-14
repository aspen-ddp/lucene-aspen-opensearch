package io.github.aspen_ddp.lucene.opensearch

import org.opensearch.cluster.routing.{RoutingNode, ShardRouting}
import org.opensearch.cluster.routing.allocation.RoutingAllocation
import org.opensearch.cluster.routing.allocation.decider.{AllocationDecider, Decision}

/** Refuses relocating the shards of `index.aspen.enabled` indices until replicas exist (Todo.txt item 1): moving a
  * shard means opening its Aspen index on another node while the old node's writer is still live. The paths:
  * `canRebalance` (the balancer's rebalancing), `canMoveAway` (the balancer moving a shard off a node that cannot keep
  * it, such as an exclude filter), `canAllocate(started shard)` (the target of any relocation, including a reroute
  * `move` command). Initial allocation (unassigned shards) and a restarted node's own copy are allowed, and
  * `canRemain` is `YES` so a shard on its node is never failed by this decider
  */
final class AspenRelocationDecider extends AllocationDecider:
  override def canRebalance(shardRouting: ShardRouting, allocation: RoutingAllocation): Decision =
    refuse(shardRouting, allocation)

  override def canMoveAway(shardRouting: ShardRouting, allocation: RoutingAllocation): Decision =
    refuse(shardRouting, allocation)

  override def canAllocate(shardRouting: ShardRouting, node: RoutingNode, allocation: RoutingAllocation): Decision =
    if shardRouting.started then
      refuse(shardRouting, allocation)
    else
      allocation.decision(Decision.YES, AspenRelocationDecider.Name, "the shard is not a relocation")

  override def canRemain(shardRouting: ShardRouting, node: RoutingNode, allocation: RoutingAllocation): Decision =
    allocation.decision(Decision.YES, AspenRelocationDecider.Name, "shards may remain where they are")

  private def refuse(shardRouting: ShardRouting, allocation: RoutingAllocation): Decision =
    val index = allocation.metadata.index(shardRouting.index)
    if index != null && AspenEnginePlugin.Enabled.get(index.getSettings) then
      allocation.decision(Decision.NO, AspenRelocationDecider.Name, AspenRelocationDecider.Message)
    else
      allocation.decision(Decision.YES, AspenRelocationDecider.Name, "the index does not use %s",
        AspenEnginePlugin.Enabled.getKey)

object AspenRelocationDecider:
  val Name = "aspen_relocation"
  val Message = "shards of index.aspen.enabled indices cannot be relocated yet"
