package wvlet.lang.compiler.analyzer

import wvlet.lang.model.plan.*

/**
  * Mappings from LogicalPlan and its rank (e.g., syntax order, dataflow order)
  */
type LogicalPlanRankTable = Map[LogicalPlan, Int]
object LogicalPlanRankTable:
  val empty: LogicalPlanRankTable = Map.empty[LogicalPlan, Int]

object LogicalPlanRank:

  private def collectNodesInPostOrder(l: LogicalPlan): List[LogicalPlan] =
    val nodes = List.newBuilder[LogicalPlan]
    l.dfs {
      case q: Query =>
      // Query node is a placeholder
      case p: PackageDef =>
      // Ignore package definition
      case w: WithQuery =>
      // Ignore with definition as it's always preceeds the main query
      case b: BracedRelation =>
      // Ignore the brace only node
      case plan: LogicalPlan =>
        nodes += plan
    }
    nodes.result()

  /**
    * Compute the dataflow rank table of the LogicalPlan nodes in the given plan
    * @param l
    * @return
    */
  def dataflowRank(l: LogicalPlan): LogicalPlanRankTable =
    val postOrder = collectNodesInPostOrder(l)
    Map.from(
      postOrder
        .zipWithIndex
        .map: (n, i) =>
          n -> (i + 1)
    )
  end dataflowRank

end LogicalPlanRank
