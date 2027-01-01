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
package wvlet.lang.model.expr

import wvlet.lang.api.Span.NoSpan
import wvlet.lang.api.Span
import wvlet.lang.api.StatusCode
import wvlet.lang.model.*
import wvlet.lang.model.DataType.*
import wvlet.lang.model.plan.LogicalPlan
import wvlet.lang.model.plan.LogicalPlanPrinter
import wvlet.uni.log.LogSupport

/**
  */
trait Expression extends SyntaxTreeNode with LogSupport:
  def pp: String = LogicalPlanPrinter.printExpr(this)
  def children: Seq[Expression]

  /**
    * Column name without qualifier
    * @return
    */
  def attributeName: String = "?"
  def dataTypeName: String  = dataType.typeDescription

  /**
    * The data type of this expression: the type assigned to the tpe field by the Typer when
    * resolved, or a structurally computed fallback. tpe is the single authoritative type record
    * (issue #71 / #392); subclasses customize only the structural fallback
    */
  final def dataType: DataType = typedOr(structuralType)

  /**
    * The structural fallback type of this expression, used while the tpe field is not resolved yet
    * (e.g. before or during typing)
    */
  protected def structuralType: DataType = DataType.UnknownType

  /**
    * Returns the resolved type assigned to the tpe field by the Typer, or the given structural
    * fallback. dataType overrides use this so that in-place typing takes precedence over a
    * structural computation that may be unresolved
    */
  protected def typedOr(fallback: => DataType): DataType =
    tpe match
      case dt: DataType if dt.isResolved =>
        dt
      case _ =>
        fallback

  /**
    * Set the recorded type again to the one that the children give, if they give one. An array or a
    * map of mixed values keeps its recorded type, which may be the declared one of an inlined def
    */
  def refreshStructuralType(): Unit =
    structuralType match
      case DataType.ArrayType(DataType.AnyType) =>
        ()
      case DataType.MapType(k, v) if k == DataType.AnyType || v == DataType.AnyType =>
        ()
      case t if t.isResolved =>
        tpe = t
      case _ =>
        ()

  def isIdentifier: Boolean =
    this match
      case _: Identifier =>
        true
      case _ =>
        false

  /** `f` applied to each element, in a loop that adds few frames per level of a deep expression */
  protected def mapElements(f: Any => AnyRef): IndexedSeq[AnyRef] =
    val n    = productArity
    val args = Array.ofDim[AnyRef](n)
    var i    = 0
    while i < n do
      args(i) = f(productElement(i))
      i += 1
    scala.collection.immutable.ArraySeq.unsafeWrapArray(args)

  def transformPlan(rule: PartialFunction[LogicalPlan, LogicalPlan]): Expression =
    def recursiveTransform(arg: Any): AnyRef =
      arg match
        case e: Expression =>
          e.transformPlan(rule)
        case l: LogicalPlan =>
          l.transform(rule)
        case Some(x) =>
          Some(recursiveTransform(x))
        case s: Seq[?] =>
          s.map(recursiveTransform)
        case other: AnyRef =>
          other
        case null =>
          null

    val newArgs = mapElements(recursiveTransform)
    copyInstance(newArgs)

  /**
    * Apply the function to the outermost plans in this expression, at any depth, but not to the
    * plans nested in them: a traversal `f` reaches those itself
    */
  def mapOutermostPlans(f: LogicalPlan => LogicalPlan): Expression =
    var changed                = false
    def iter(arg: Any): AnyRef =
      arg match
        case e: Expression =>
          val newExpr = e.mapOutermostPlans(f)
          if !newExpr.eq(e) then
            changed = true
          newExpr
        case l: LogicalPlan =>
          val newPlan = f(l)
          if !newPlan.eq(l) then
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

    val newArgs = mapElements(iter)
    if changed then
      copyInstance(newArgs)
    else
      this

  end mapOutermostPlans

  /** Apply the function to the plans that are direct children of this expression */
  def mapPlans(f: LogicalPlan => LogicalPlan): Expression =
    var changed                = false
    def iter(arg: Any): AnyRef =
      arg match
        case l: LogicalPlan =>
          val newPlan = f(l)
          if !newPlan.eq(l) then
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

    val newArgs = mapElements(iter)
    if changed then
      copyInstance(newArgs)
    else
      this

  end mapPlans

  def traversePlan[U](rule: PartialFunction[LogicalPlan, U]): Unit =
    def recursiveTraverse(arg: Any): Unit =
      arg match
        case e: Expression =>
          e.traversePlan(rule)
        case l: LogicalPlan =>
          l.traverse(rule)
        case Some(x) =>
          Some(recursiveTraverse(x))
        case s: Seq[?] =>
          s.map(recursiveTraverse)
        case other: AnyRef =>
        case null          =>
    productIterator.foreach(recursiveTraverse)

  def traversePlanOnce[U](rule: PartialFunction[LogicalPlan, U]): Unit =
    def recursiveTraverse(arg: Any): Unit =
      arg match
        case e: Expression =>
          e.traversePlanOnce(rule)
        case l: LogicalPlan =>
          l.traverseOnce(rule)
        case Some(x) =>
          Some(recursiveTraverse(x))
        case s: Seq[?] =>
          s.map(recursiveTraverse)
        case other: AnyRef =>
        case null          =>
    productIterator.foreach(recursiveTraverse)

  /**
    * Recursively transform the expression in breadth-first order. In a query inside it, `rule` gets
    * each expression as a whole ([[LogicalPlan.transformExpressions]])
    * @param rule
    * @return
    */
  def transformExpression(rule: PartialFunction[Expression, Expression]): Expression =
    var changed                              = false
    def recursiveTransform(arg: Any): AnyRef =
      arg match
        case e: Expression =>
          val newPlan = e.transformExpression(rule)
          if e eq newPlan then
            e
          else
            changed = true
            newPlan
        case l: LogicalPlan =>
          val newPlan = l.transformExpressions(rule)
          if l eq newPlan then
            l
          else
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

    // First apply the rule to itself
    val newExpr: Expression = rule.applyOrElse(this, identity[Expression])

    // Next, apply the rule to child nodes
    val newArgs = newExpr.mapElements(recursiveTransform)
    if changed then
      newExpr.copyInstance(newArgs)
    else
      newExpr

  end transformExpression

  /**
    * Recursively transform the expression in depth-first order
    * @param rule
    * @return
    */
  def transformUpExpression(rule: PartialFunction[Expression, Expression]): Expression =
    var changed                = false
    def iter(arg: Any): AnyRef =
      arg match
        case e: Expression =>
          val newPlan = e.transformUpExpression(rule)
          if e eq newPlan then
            e
          else
            changed = true
            newPlan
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

    // Apply the rule first to child nodes
    val newArgs = mapElements(iter)
    val newExpr =
      if changed then
        copyInstance(newArgs)
      else
        this

    // Finally, apply the rule to itself
    rule.applyOrElse(newExpr, identity[Expression])

  end transformUpExpression

  /**
    * Apply the function to each direct child expression (one level, no recursion into the results)
    * and rebuild this node when any child changes. Callers drive their own recursion, which enables
    * traversals that resolve certain parent-child pairs as a unit (e.g. a FunctionApply and its
    * base DotRef in the Typer's function inlining). A LogicalPlan child (e.g. a subquery
    * expression's plan) has the function applied to each of its nodes' direct expressions, unless
    * `intoPlans` is false.
    */
  def mapChildExpressions(f: Expression => Expression, intoPlans: Boolean = true): Expression =
    var changed = false
    // The plans nested in the expressions are left to f. Visiting them here too would double the
    // work per level of nesting
    def mapPlan(l: LogicalPlan): LogicalPlan = l
      .transformChildren { case p =>
        mapPlan(p)
      }
      .transformChildExpressions { case e: Expression =>
        f(e)
      }
    def iter(arg: Any): AnyRef =
      arg match
        case e: Expression =>
          val newExpr = f(e)
          if !(newExpr eq e) then
            changed = true
          newExpr
        case l: LogicalPlan if !intoPlans =>
          l
        case l: LogicalPlan =>
          val newPlan = mapPlan(l)
          if !(newPlan eq l) then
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
    val newArgs = mapElements(iter)
    if changed then
      copyInstance(newArgs)
    else
      this

  end mapChildExpressions

  def transformChildExpressions(rule: PartialFunction[Expression, Expression]): this.type =
    var changed = false

    def iterOnce(arg: Any): AnyRef =
      arg match
        case e: Expression =>
          val newExpr = e.transformUpExpression(rule)
          if e eq newExpr then
            e
          else
            changed = true
            newExpr
        case l: LogicalPlan =>
          val newPlan = l.transformChildExpressions(rule)
          if l eq newPlan then
            l
          else
            changed = true
            newPlan
        case Some(x) =>
          Some(iterOnce(x))
        case s: Seq[?] =>
          s.map(iterOnce)
        case other: AnyRef =>
          other
        case null =>
          null

    val newArgs = mapElements(iterOnce)
    if changed then
      copyInstance(newArgs)
    else
      this

  end transformChildExpressions

  def collectSubExpressions: List[Expression] =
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

    if rule.isDefinedAt(this) then
      rule.apply(this)
    // Unlike transform, this will traverse the selected children by the Expression
    children.foreach(recursiveTraverse)

  def collectExpressions(cond: PartialFunction[Expression, Boolean]): List[Expression] =
    val l = List.newBuilder[Expression]
    traverseExpressions(
      new PartialFunction[Expression, Unit]:
        override def isDefinedAt(x: Expression): Boolean = cond.isDefinedAt(x)
        override def apply(v1: Expression): Unit         =
          if cond.apply(v1) then
            l += v1
    )
    l.result()

  lazy val resolved: Boolean    = resolvedChildren
  def unresolved: Boolean       = !resolved
  def resolvedChildren: Boolean = children.forall(_.resolved) && resolvedInputs
  def resolvedInputs: Boolean   = dataType.isResolved

  def withDataType(dt: DataType): Expression =
    this match
      case e: TypedExpression =>
        e.copy(targetType = dt)
      case _ =>
        TypedExpression(this, dt, this.span)

end Expression

trait LeafExpression extends Expression:
  override def children: Seq[Expression] = Nil

trait UnaryExpression extends Expression:
  def child: Expression
  override def children: Seq[Expression] = Seq(child)

trait BinaryExpression extends Expression:
  def left: Expression
  def right: Expression
  def operatorName: String

  override protected def structuralType: DataType = DataType.BooleanType

  override def children: Seq[Expression] = Seq(left, right)
  override def toString: String = s"${getClass.getSimpleName}(left:${left}, right:${right})"

object Expression:
  def concat(expr: Seq[Expression])(merger: (Expression, Expression) => Expression): Expression =
    require(expr.length > 0, None)
    if expr.length == 1 then
      expr.head
    else
      expr
        .tail
        .foldLeft(expr.head) { case (prev, next) =>
          merger(prev, next)
        }

  def concatWithAnd(expr: Seq[Expression]): Expression =
    concat(expr) { case (a, b) =>
      And(a, b, NoSpan)
    }

  def concatWithEq(expr: Seq[Expression]): Expression =
    concat(expr) { case (a, b) =>
      Eq(a, b, NoSpan)
    }

  def newIdentifier(x: String): Identifier =
    if x.startsWith("`") && x.endsWith("`") then
      BackQuotedIdentifier(x.stripPrefix("`").stripSuffix("`"), DataType.UnknownType, NoSpan)
    else if x.matches("[0-9]+") then
      DigitIdentifier(x, NoSpan)
    else if !x.matches("[0-9a-zA-Z_]*") then
      // Quotations are needed with special characters to generate valid SQL
      BackQuotedIdentifier(x, DataType.UnknownType, NoSpan)
    else
      UnquotedIdentifier(x, NoSpan)

end Expression
