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
package wvlet.lang.model

import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.*

/**
  * The names that a node holds as names, such as the table of `from now` and the alias in
  * `id as now`. A transform that replaces the name `now` where it is a value, by the body of a
  * function or by a val, must leave them alone. A new node with a field of the type `NameExpr`
  * belongs here
  */
private[model] object NameSlots:
  /** `newArgs` of a copy of `node`, with the names back that a value replaced */
  def restore(node: SyntaxTreeNode, newArgs: Seq[AnyRef]): Seq[AnyRef] =
    val fields = of(node)
    if fields.isEmpty then
      newArgs
    else
      val before = node.productIterator.toIndexedSeq
      fields.foldLeft(newArgs) { (args, field) =>
        // The first one: the name of `select id` can be the same object as its expression
        val i = before.indexWhere(_.asInstanceOf[AnyRef] eq field)
        if i < 0 || i >= args.size then
          args
        else
          val restored = restoreField(node, field, args(i))
          if restored eq args(i) then
            args
          else
            args.updated(i, restored)
      }

  private def restoreField(node: SyntaxTreeNode, before: Any, after: AnyRef): AnyRef =
    (before, after) match
      case (name: Expression, e: Expression) =>
        if isName(node, e) then
          e
        else
          name
      case (Some(name), Some(e: AnyRef)) =>
        val restored = restoreField(node, name, e)
        if restored eq e then
          after
        else
          Some(restored)
      case (names: Seq[?], es: Seq[?]) if names.size == es.size =>
        val restored = names
          .zip(es)
          .map((name, e) => restoreField(node, name, e.asInstanceOf[AnyRef]))
        if restored.lazyZip(es).forall((r, e) => r eq e.asInstanceOf[AnyRef]) then
          after
        else
          restored
      case _ =>
        after

  private def isName(node: SyntaxTreeNode, e: Expression): Boolean =
    e match
      case _: Identifier =>
        true
      case _: NameExpr =>
        // `t` may become `main.t`, but not a parameter of a lambda
        !node.isInstanceOf[LambdaExpr | PivotKey | UnpivotKey]
      case _: StringLiteral =>
        // The path of a file to save to
        node.isInstanceOf[Update]
      case _ =>
        false

  /** The fields with names: a name, or a list of names */
  private def of(node: SyntaxTreeNode): List[AnyRef] =
    node match
      // Expressions
      case c: SingleColumn =>
        List(c.nameExpr)
      case d: DotRef =>
        List(d.name)
      case f: FunctionApply =>
        List(f.columnAliases)
      case k: UnresolvedGroupingKey =>
        List(k.name)
      case a: Alias =>
        List(a.nameExpr)
      case l: LambdaExpr =>
        List(l.args)
      case w: Window =>
        List(w.base)
      case i: InterpolatedString =>
        List(i.prefix)
      case i: BackquoteInterpolatedIdentifier =>
        List(i.prefix)
      case j: JoinUsing =>
        List(j.columns)
      case a: AllColumns =>
        List(a.nameExpr)
      case a: AllColumnsWithModifiers =>
        List(a.excludes)
      case a: UnresolvedAttribute =>
        List(a.nameExpr)
      case m: MultiSourceColumn =>
        List(m.nameExpr)
      case k: PivotKey =>
        List(k.name)
      case k: UnpivotKey =>
        List(k.valueColumnName, k.unpivotColumnName, k.targetColumns)
      // Relations
      case t: TableRef =>
        List(t.name)
      case a: AliasedRelation =>
        List(a.alias)
      case t: TableFunctionCall =>
        List(t.name)
      case n: NamedRelation =>
        List(n.name)
      case i: InsertInto =>
        List(i.target, i.columns)
      case a: AppendTo =>
        List(a.target, a.columns, a.keyColumns)
      case i: InsertOps =>
        List(i.target, i.columns)
      case u: UpdateAssignment =>
        List(u.target)
      case o: SaveOption =>
        List(o.key)
      case t: HasTableOrFileName =>
        List(t.target)
      case e: ExcludeColumnsFromRelation =>
        List(e.columnNames)
      case s: ShiftColumns =>
        List(s.shiftItems)
      case p: PartialQueryApply =>
        List(p.partialQueryRef)
      case l: LateralView =>
        List(l.tableAlias, l.columnAliases)
      case c: CastAs =>
        List(c.target)
      case c: CallTool =>
        List(c.qualifier, c.toolName)
      case s: Show =>
        List(s.inExpr)
      case s: ShowGrants =>
        List(s.objectName)
      case r: RunFlow =>
        List(r.flowName)
      case j: FlowJump =>
        List(j.targetFlow)
      case m: FlowMerge =>
        List(m.sources)
      case r: FlowRoute =>
        List(r.elseTarget)
      case s: StageDef =>
        List(s.inputRefs, s.dependsOn, s.engine)
      case _ =>
        Nil

end NameSlots
