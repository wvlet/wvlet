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
package wvlet.lang.model.plan

import wvlet.lang.compiler.Context
import wvlet.lang.compiler.Name
import wvlet.lang.compiler.SourceFile
import wvlet.lang.model.DataType.EmptyRelationType
import wvlet.lang.model.expr.NameExpr.EmptyName
import wvlet.lang.model.expr.Attribute
import wvlet.lang.model.expr.AttributeList
import wvlet.lang.model.expr.Expression
import wvlet.lang.model.expr.NameExpr
import wvlet.lang.model.RelationType
import wvlet.lang.model.RelationTypeList
import wvlet.lang.model.SyntaxTreeNode
import wvlet.lang.model.TreeNode
import wvlet.uni.util.ULID
import wvlet.lang.api.StatusCode
import wvlet.lang.api.LinePosition
import wvlet.lang.api.Span
import wvlet.lang.api.Span.NoSpan

enum PlanProperty:
  // Used for recording a Symbol defined for the tree
  case SymbolOfTree

trait LogicalPlan extends SyntaxTreeNode:
  // Ephemeral properties of the plan node, which will be used during compilation phases
  private var properties = Map.empty[PlanProperty, Any]

  def setProperty[A](key: PlanProperty, value: A): this.type =
    properties += key -> value
    this

  def hasProperty(key: PlanProperty): Boolean      = properties.contains(key)
  def getProperty[A](key: PlanProperty): Option[A] = properties.get(key).map(_.asInstanceOf[A])

  def isEmpty: Boolean  = false
  def nonEmpty: Boolean = !isEmpty

  def pp(using ctx: Context = Context.NoContext): String = LogicalPlanPrinter.print(this)

  // True if all input attributes are resolved.
  lazy val resolved: Boolean = childExpressions.forall(_.resolved) && resolvedChildren

  def resolvedChildren: Boolean = children.forall(_.resolved)

  def unresolvedExpressions: Seq[Expression] = collectExpressions { case x: Expression =>
    !x.resolved
  }

  // def inputAttributeList: AttributeList  = AttributeList.fromSeq(inputAttributes)
  // def outputAttributeList: AttributeList = AttributeList.fromSeq(outputAttributes)

  // Input attributes (column names) of the relation
  // def inputAttributes: Seq[Attribute] = children.flatMap(_.outputAttributes)
  // Output attributes (column names) of the relation
  // def outputAttributes: Seq[Attribute]

  /**
    * All child nodes of this plan node
    *
    * @return
    */
  def children: List[LogicalPlan]

  // Input attributes (column names) of the relation
  def relationType: RelationType
  def inputRelationType: RelationType

  /**
    * Return child expressions associated to this LogicalPlan node
    *
    * @return
    *   child expressions of this node
    */
  def childExpressions: Seq[Expression] =
    def collectExpression(x: Any): Seq[Expression] =
      x match
        case e: Expression =>
          e :: Nil
        case p: LogicalPlan =>
          Nil
        case Some(x) =>
          collectExpression(x)
        case s: Iterable[?] =>
          s.flatMap(collectExpression).toSeq
        case other =>
          Nil

    productIterator
      .flatMap { x =>
        collectExpression(x)
      }
      .toSeq

  /**
    * Apply `f` to the child plans, and to every plan inside the expressions: to a subquery, and to
    * the subqueries in what `f` returned for it
    */
  def mapChildren(f: LogicalPlan => LogicalPlan): LogicalPlan = mapChildren(f, outermost = false)

  /**
    * Apply `f` to the child plans and to the outermost plans inside the expressions only, for an
    * `f` that reaches the plans nested in them itself: [[mapChildren]] would apply it once more per
    * level of nesting
    */
  def mapChildrenOutermost(f: LogicalPlan => LogicalPlan): LogicalPlan = mapChildren(
    f,
    outermost = true
  )

  private def mapChildren(f: LogicalPlan => LogicalPlan, outermost: Boolean): LogicalPlan =
    var changed = false

    def transformElement(arg: Any): AnyRef =
      arg match
        case e: Expression =>
          val newExpr =
            if outermost then
              e.mapOutermostPlans(f)
            else
              e.transformPlan { case x =>
                f(x)
              }
          if !newExpr.eq(e) then
            changed = true
          newExpr
        case l: LogicalPlan =>
          val newPlan = f(l)
          if !newPlan.eq(l) then
            changed = true
          newPlan
        case Some(x) =>
          Some(transformElement(x))
        case s: Seq[?] =>
          s.map(transformElement)
        case other: AnyRef =>
          other
        case null =>
          null

    val newArgs = productIterator.map(transformElement).toIndexedSeq
    if changed then
      copyInstance(newArgs)
    else
      this

  end mapChildren

  /**
    * This plan with new copies of its nodes, which have computed no relation type yet, except for
    * the subtrees whose root `isKept`
    */
  def renewed(isKept: LogicalPlan => Boolean): LogicalPlan =
    if isKept(this) then
      this
    else
      val withChildren = mapChildrenOutermost(_.renewed(isKept))
      if withChildren eq this then
        copyInstance(productIterator.map(_.asInstanceOf[AnyRef]).toIndexedSeq)
      else
        withChildren

  private def recursiveTraverse[U](f: PartialFunction[LogicalPlan, U])(arg: Any): Unit =
    def loop(v: Any): Unit =
      v match
        case e: Expression =>
          e.traversePlan(f)
        case l: LogicalPlan =>
          if f.isDefinedAt(l) then
            f.apply(l)
          l.productIterator.foreach(x => loop(x))
        case Some(x) =>
          Some(loop(x))
        case s: Seq[?] =>
          s.map(x => loop(x))
        case other: AnyRef =>
        case null          =>

    loop(arg)

  /**
    * Recursively traverse plan nodes and apply the given function to LogicalPlan nodes
    *
    * @param rule
    */
  def traverse[U](rule: PartialFunction[LogicalPlan, U]): Unit = recursiveTraverse(rule)(this)

  /**
    * Recursively traverse the child plan nodes and apply the given function to LogicalPlan nodes
    *
    * @param rule
    */
  def traverseChildren[U](rule: PartialFunction[LogicalPlan, U]): Unit = productIterator.foreach(
    child => recursiveTraverse(rule)(child)
  )

  private def recursiveTraverseOnce[U](f: PartialFunction[LogicalPlan, U])(arg: Any): Unit =
    def loop(v: Any): Unit =
      v match
        case e: Expression =>
          e.traversePlanOnce(f)
        case l: LogicalPlan =>
          if f.isDefinedAt(l) then
            f.apply(l)
          else
            l.productIterator.foreach(x => loop(x))
        case Some(x) =>
          Some(loop(x))
        case s: Seq[?] =>
          s.map(x => loop(x))
        case other: AnyRef =>
        case null          =>

    loop(arg)

  /**
    * Recursively traverse the plan nodes until the rule matches.
    *
    * @param rule
    * @tparam U
    */
  def traverseOnce[U](rule: PartialFunction[LogicalPlan, U]): Unit =
    recursiveTraverseOnce(rule)(this)

  /**
    * Recursively traverse the child plan nodes until the rule matches.
    *
    * @param rule
    * @tparam U
    */
  def traverseChildrenOnce[U](rule: PartialFunction[LogicalPlan, U]): Unit = productIterator
    .foreach(child => recursiveTraverseOnce(rule)(child))

  /**
    * Recursively traverse LogicalPlan and apply the rule in the depth-first manner.
    * @param rule
    * @return
    */
  def dfs(rule: PartialFunction[LogicalPlan, Unit]): Unit =
    traverseChildrenOnce(_.dfs(rule))
    if rule.isDefinedAt(this) then
      rule.apply(this)

  /**
    * Iterate through LogicalPlans and apply matching rules for transformation. The transformation
    * will be applied to the current node as well.
    *
    * @param rule
    * @return
    */
  def transform(rule: PartialFunction[LogicalPlan, LogicalPlan]): LogicalPlan =
    val newNode: LogicalPlan = rule.applyOrElse(this, identity[LogicalPlan])
    if newNode.eq(this) then
      mapChildrenOutermost(_.transform(rule))
    else
      newNode.mapChildrenOutermost(_.transform(rule))

  def transformUp(rule: PartialFunction[LogicalPlan, LogicalPlan]): LogicalPlan =
    val newNode = this.mapChildrenOutermost(_.transformUp(rule))
    rule.applyOrElse(newNode, identity[LogicalPlan])

  /**
    * Traverse the tree until finding the nodes matching the pattern. All nodes found from the root
    * will be transformed, and no further recursive match will occur from the transformed nodes.
    *
    * If you want to continue the transformation for the child nodes, use [[transformChildren]] or
    * [[transformChildrenOnce]] inside the rule.
    *
    * @param rule
    * @return
    */
  def transformOnce(rule: PartialFunction[LogicalPlan, LogicalPlan]): LogicalPlan =
    val newNode: LogicalPlan = rule.applyOrElse(this, identity[LogicalPlan])
    if newNode.eq(this) then
      transformChildrenOnce(rule)
    else
      // The root node was transformed
      newNode

  /**
    * Transform child node only once
    *
    * @param rule
    * @return
    */
  def transformChildren(rule: PartialFunction[LogicalPlan, LogicalPlan]): LogicalPlan =
    var changed = false

    def transformElement(arg: Any): AnyRef =
      arg match
        case e: Expression =>
          e
        case l: LogicalPlan =>
          val newPlan = rule.applyOrElse(l, identity[LogicalPlan])
          if !newPlan.eq(l) then
            changed = true
          newPlan
        case Some(x) =>
          Some(transformElement(x))
        case s: Seq[?] =>
          s.map(transformElement)
        case other: AnyRef =>
          other
        case null =>
          null

    val newArgs = productIterator.map(transformElement).toIndexedSeq
    if changed then
      copyInstance(newArgs)
    else
      this

  /**
    * Apply [[transformOnce]] for all child nodes.
    *
    * @param rule
    * @return
    */
  def transformChildrenOnce(rule: PartialFunction[LogicalPlan, LogicalPlan]): LogicalPlan =
    var changed = false

    def recursiveTransform(arg: Any): AnyRef =
      arg match
        case e: Expression =>
          e
        case l: LogicalPlan =>
          val newPlan = l.transformOnce(rule)
          if !newPlan.eq(l) then
            changed = true
          newPlan
        case Some(x) =>
          Some(recursiveTransform(x))
        case s: Seq[?] =>
          s.map(recursiveTransform)
        case other: AnyRef =>
          other
        case null =>
          null

    val newArgs = productIterator.map(recursiveTransform).toIndexedSeq
    if changed then
      copyInstance(newArgs)
    else
      this

  /**
    * Applies `rule` to the expressions of this plan and of the plans below it. It gets each of them
    * as a whole, not the expressions nested in it
    */
  def transformExpressions(rule: PartialFunction[Expression, Expression]): LogicalPlan =
    var changed = false

    def loopOnlyPlan(arg: Any): AnyRef =
      arg match
        case e: Expression =>
          e
        case l: LogicalPlan =>
          val newPlan = l.transformExpressions(rule)
          if l eq newPlan then
            l
          else
            changed = true
            newPlan
        case Some(x) =>
          Some(loopOnlyPlan(x))
        case s: Seq[?] =>
          s.map(loopOnlyPlan)
        case other: AnyRef =>
          other
        case null =>
          null

    // Transform child expressions first
    val newPlan = transformChildExpressions(rule)
    val newArgs = newPlan.productIterator.map(loopOnlyPlan).toSeq
    if changed then
      copyInstance(newArgs)
    else
      newPlan

  end transformExpressions

  /**
    * Applies `f` to each query in the expressions of this plan, the innermost ones first. `f` sees
    * a query without having to enter its expressions
    */
  def mapSubqueries(f: Relation => Relation): LogicalPlan = transformUpExpressions {
    case e: Expression =>
      e.mapPlans {
        case r: Relation =>
          f(r)
        case other =>
          other
      }
  }

  /**
    * Depth-first transformation of expression
    *
    * @param rule
    * @return
    */
  def transformUpExpressions(rule: PartialFunction[Expression, Expression]): LogicalPlan =
    var changed = false

    def iter(arg: Any): AnyRef =
      arg match
        case e: Expression =>
          val newExpr = e.transformUpExpression(rule)
          if e eq newExpr then
            e
          else
            changed = true
            newExpr
        case l: LogicalPlan =>
          val newPlan = l.transformUpExpressions(rule)
          if l eq newPlan then
            l
          else
            changed = true
            newPlan
        case Some(x) =>
          Some(iter(x))
        case s: Seq[?] =>
          s.map(iter)
        case other: AnyRef =>
          other
        case null =>
          null

    val newArgs = productIterator.map(iter).toIndexedSeq
    if changed then
      copyInstance(newArgs)
    else
      this

  end transformUpExpressions

  /**
    * Transform only child expressions
    *
    * @param rule
    * @return
    */
  def transformChildExpressions(rule: PartialFunction[Expression, Expression]): LogicalPlan =
    var changed = false

    def iterOnce(arg: Any): AnyRef =
      arg match
        case e: Expression =>
          val newExpr = rule.applyOrElse(e, identity[Expression])
          if e eq newExpr then
            e
          else
            changed = true
            newExpr
        case l: LogicalPlan =>
          l
        case Some(x) =>
          Some(iterOnce(x))
        case s: Seq[?] =>
          s.map(iterOnce)
        case other: AnyRef =>
          other
        case null =>
          null

    val newArgs = productIterator.map(iterOnce).toIndexedSeq
    if changed then
      copyInstance(newArgs)
    else
      this

  /**
    * List all input expressions to the plan
    *
    * @return
    */
  def inputExpressions: List[Expression] =
    def recursiveCollect(arg: Any): List[Expression] =
      arg match
        case e: Expression =>
          e :: e.collectSubExpressions
        case l: LogicalPlan =>
          l.inputExpressions
        case Some(x) =>
          recursiveCollect(x)
        case s: Seq[?] =>
          s.flatMap(recursiveCollect).toList
        case other: AnyRef =>
          Nil
        case null =>
          Nil

    productIterator.flatMap(recursiveCollect).toList

  /**
    * Collect from all input expressions and report matching expressions
    *
    * @param rule
    * @return
    */
  def collectExpressions(cond: PartialFunction[Expression, Boolean]): List[Expression] =
    val l = List.newBuilder[Expression]
    traverseExpressions(
      new PartialFunction[Expression, Unit]:
        override def isDefinedAt(x: Expression): Boolean = cond.isDefinedAt(x)

        override def apply(v1: Expression): Unit =
          if cond.apply(v1) then
            l += v1
    )
    l.result()

  /**
    * Applies the rule to the expressions of every operator, also of those inside subqueries, of
    * which [[traverseExpressions]] visits only the top operator. An expression may be visited twice
    */
  def traverseAllExpressions[U](rule: PartialFunction[Expression, U]): Unit = traverse {
    case p: LogicalPlan =>
      p.childExpressions.foreach(_.traverseExpressions(rule))
  }

  def traverseExpressions[U](rule: PartialFunction[Expression, U]): Unit =
    def recursiveTraverse(arg: Any): Unit =
      arg match
        case e: Expression =>
          e.traverseExpressions(rule)
        case l: LogicalPlan =>
          l.traverseExpressions(rule)
        case Some(x) =>
          recursiveTraverse(x)
        case s: Seq[?] =>
          s.foreach(recursiveTraverse)
        case other: AnyRef =>
        case null          =>

    productIterator.foreach(recursiveTraverse)

end LogicalPlan

trait LeafPlan extends LogicalPlan:
  override def children: List[LogicalPlan]     = Nil
  override def inputRelationType: RelationType = EmptyRelationType

trait UnaryPlan extends LogicalPlan:
  def child: LogicalPlan
  override def children: List[LogicalPlan]     = child :: Nil
  override def inputRelationType: RelationType =
    child match
      case r: Relation =>
        r.relationType
      case _ =>
        EmptyRelationType

trait BinaryPlan extends LogicalPlan:
  def left: LogicalPlan
  def right: LogicalPlan
  override def children: List[LogicalPlan] = List(left, right)

object LogicalPlan:
  val empty = PackageDef(name = EmptyName, statements = Nil, span = NoSpan)
