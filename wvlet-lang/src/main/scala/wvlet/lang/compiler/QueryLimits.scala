/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package wvlet.lang.compiler

import wvlet.lang.api.StatusCode
import wvlet.lang.model.SyntaxTreeNode
import wvlet.lang.model.expr.ArrayConstructor
import wvlet.lang.model.expr.Expression
import wvlet.lang.model.expr.Literal
import wvlet.lang.model.plan.ModelScan
import wvlet.lang.model.plan.Values

import scala.collection.mutable

/** The limits on the depth and the size of a query, which end its compilation in an error */
object QueryLimits:
  /**
    * How many nodes the definitions that a query uses may add to it. A definition that uses another
    * one twice doubles the query, so a chain of a few dozen would never end
    */
  private val maxAddedNodes = 100000

  /** The same for vals, which may hold long lists and take less time per node */
  private val maxNodesOfVals = 1000000

  /** How many partial queries one application may stand for, as each adds a level to the query */
  private val maxPartialQueries = 1000

  /** Counts the partial queries that one application stands for */
  class PartialQueries private[QueryLimits] ():
    private var count = 0

    /** Whether one more is too many */
    def isTooMany(): Boolean =
      count += 1
      count > maxPartialQueries

  def partialQueries: PartialQueries = PartialQueries()

  /** Adds up what the definitions of one query add to it */
  class Growth private[QueryLimits] (maxAdded: Int, nodesOfRowsPerNode: Int = 1):
    private var added = 0L
    private val used  = mutable.Set.empty[Symbol]

    /** `depth` is the number of models that were being expanded around `scan` */
    private case class LateBody(scan: ModelScan, model: Symbol, depth: Int)
    private var lateBodies = List.empty[LateBody]

    /**
      * Expands models that the body of `model` names only after its parameters are bound, when the
      * context of the model is closed already
      */
    def withLateBody[A](scan: ModelScan, model: Symbol, depth: Int)(body: => A): A =
      val outer = lateBodies
      lateBodies = LateBody(scan, model, depth) :: outer
      try body
      finally lateBodies = outer

    /** With other arguments, the body may read other models, so it isn't a cycle yet */
    private def isSame(b: LateBody, scan: ModelScan, model: Symbol): Boolean =
      (b.model eq model) && b.scan.modelArgs == scan.modelArgs

    /**
      * The names of the models being expanded, if `scan` closes a cycle: from the late body of the
      * same model and arguments, or all of them when `model` is one of the `active` ones
      */
    def cycleTo(scan: ModelScan, model: Symbol, active: List[Symbol]): Option[List[String]] =
      val bodies = lateBodies.reverse
      // The models around each late body come before it, unless they are around the previous one too
      val parts = bodies
        .zip(0 :: bodies.map(_.depth))
        .map((b, start) => active.slice(start, b.depth).map(_.name.name) -> b.scan.name.name)
      val last = active.drop(bodies.lastOption.fold(0)(_.depth)).map(_.name.name)
      if active.exists(_ eq model) then
        Some(parts.flatMap((around, name) => around :+ name) ++ last)
      else
        bodies.indexWhere(isSame(_, scan, model)) match
          case -1 =>
            None
          case i =>
            Some(parts(i)._2 :: parts.drop(i + 1).flatMap((around, name) => around :+ name) ++ last)

    /**
      * Whether the query is too large with one more copy of the definition. Its first copy doesn't
      * count, however long the author wrote it
      */
    def isTooLargeWithCopyOf(definition: Symbol, written: SyntaxTreeNode): Boolean =
      if !used.add(definition) then
        added += nodesOf(written, maxAdded + 1L, nodesOfRowsPerNode)
      added > maxAdded

    /** Whether the query is too large with `expanded` in place of `written` */
    def isTooLarge(written: SyntaxTreeNode, expanded: SyntaxTreeNode): Boolean =
      if !(written eq expanded) then
        val before = nodesOf(written, Int.MaxValue, nodesOfRowsPerNode)
        added += nodesOf(expanded, before + maxAdded + 1, nodesOfRowsPerNode) - before
      added > maxAdded

  end Growth

  def growthByDefinitions: Growth = Growth(maxAddedNodes, nodesOfRowsPerNode = 10)

  def growthByVals: Growth = Growth(maxNodesOfVals)

  /** Whether the row holds no query, whose own rows would weigh less at every level */
  private def isOfLiterals(row: Expression): Boolean =
    row match
      case a: ArrayConstructor =>
        a.values.forall(_.isInstanceOf[Literal])
      case _ =>
        false

  /**
    * The number of nodes in the tree, or `limit` when there are more. A shared node counts again.
    * Rows of literals may be many, and take less time per node
    */
  private def nodesOf(node: SyntaxTreeNode, limit: Long, nodesOfRowsPerNode: Int): Long =
    var count = 0L
    val rest  = mutable.ArrayDeque[Any](node)
    while rest.nonEmpty && count < limit do
      rest.removeLast() match
        case v: Values if nodesOfRowsPerNode > 1 && v.rows.forall(isOfLiterals) =>
          count += 1 + nodesOf(v, limit * nodesOfRowsPerNode, 1) / nodesOfRowsPerNode
        case n: SyntaxTreeNode =>
          count += 1
          rest ++= n.productIterator
        case xs: Seq[?] =>
          rest ++= xs
        case Some(x) =>
          rest += x
        case _ =>
    count.min(limit)

  /** Runs one step of a compilation, whose recursion ends in an error of the query's author */
  def withinStack[A](step: String)(body: => A): A =
    try
      body
    catch
      case StackOverflow() =>
        throw StatusCode
          .EXPRESSION_DEPTH_LIMIT_EXCEEDED
          .newException(
            s"Max expression depth limit exceeded: the query is nested too deeply to compile (${step})"
          )

end QueryLimits
