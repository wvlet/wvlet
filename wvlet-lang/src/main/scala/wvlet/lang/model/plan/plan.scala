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

import wvlet.lang.catalog.Catalog.TableName
import wvlet.lang.api.LinePosition
import wvlet.lang.api.Span
import wvlet.lang.compiler.TermName
import wvlet.lang.compiler.TypeName
import wvlet.lang.compiler.SourceFile
import wvlet.lang.model.DataType.EmptyRelationType
import wvlet.lang.model.DataType.NamedType
import wvlet.lang.model.DataType.TypeParameter
import wvlet.lang.model.DataType
import wvlet.lang.model.expr.SubQueryExpression
import wvlet.lang.model.RelationType
import wvlet.lang.model.expr.Attribute
import wvlet.lang.model.expr.Expression
import wvlet.lang.model.expr.NameExpr
import wvlet.lang.model.expr.QualifiedName
import wvlet.lang.model.plan.LogicalPlan

sealed trait LanguageStatement extends TopLevelStatement with LeafPlan:
  override def isEmpty: Boolean            = true
  override def children: List[LogicalPlan] = Nil

  override def relationType: RelationType      = EmptyRelationType
  override def inputRelationType: RelationType = EmptyRelationType

trait HasSourceFile:
  def sourceFile: SourceFile

// Top-level definition for each source file
case class PackageDef(
    name: QualifiedName,
    statements: List[LogicalPlan],
    sourceFile: SourceFile = SourceFile.NoSourceFile,
    span: Span
) extends LanguageStatement
    with HasSourceFile:
  override def isEmpty: Boolean            = statements.isEmpty
  override def children: List[LogicalPlan] = statements

case class Import(importRef: NameExpr, alias: Option[NameExpr], span: Span)
    extends LanguageStatement

case class TypeAlias(alias: NameExpr, sourceTypeName: NameExpr, span: Span)
    extends LanguageStatement

case class TypeDef(
    name: TypeName,
    params: List[TypeParameter],
    defContexts: List[DefContext],
    // The `extends` parent list (#2012). Multiple parents compose mixins: structural
    // types/tables contribute columns, traits contribute def members. The first parent also
    // serves as the subtype-chain parent (owner symbol, SchemaType parent), preserving the
    // single-parent semantics of scalar traits (`trait ip_address extends string`) and dialect
    // markers (`type duckdb extends db_context`)
    parents: List[NameExpr],
    elems: List[TypeElem],
    span: Span,
    // true for `table <name> [in ...] = { ... }` table-shape declarations, which share the
    // TypeDef machinery but print back as `table` and can seed `create table <name>` actions
    isTableDef: Boolean = false,
    // true for `trait <name> [in <dialect>] [extends <type>] = { ... }` method-interface
    // declarations (#2001): def members only, never storage, printed back as `trait`
    isTrait: Boolean = false,
    // `table <name> like <source>` (#1995): declaration-side shape reuse. The columns come from
    // the referenced table declaration, resolved lazily at symbol-completion time
    likeSource: Option[NameExpr] = None
) extends LanguageStatement:

  /**
    * The `<catalog>.<schema>` table binding of `type <name> in <catalog>.<schema>`. Single-part
    * contexts (e.g. `in duckdb`) are dialect scopes, never table bindings
    */
  def tableBinding: Option[(String, String)] = defContexts
    .iterator
    .map(_.contextType.nameParts)
    .collectFirst { case catalog :: schema :: Nil =>
      (catalog, schema)
    }

end TypeDef

// type elements (def or column (field) definition)
sealed trait TypeElem extends Expression

case class TopLevelFunctionDef(functionDef: FunctionDef, span: Span) extends LanguageStatement

// def ... { ... } in the type definition
case class FunctionDef(
    name: TermName,
    args: List[DefArg],
    defContexts: List[DefContext],
    retType: Option[DataType],
    expr: Option[Expression],
    span: Span
) extends TypeElem:
  override def children: List[Expression] = Nil

case class DefArg(
    name: TermName,
    givenDataType: DataType,
    defaultValue: Option[Expression],
    span: Span
) extends Expression:
  override protected def structuralType: DataType = givenDataType
  override def children: List[Expression]         = Nil

case class FieldDef(
    name: TermName,
    fieldType: NameExpr,
    params: List[TypeParameter],
    body: Option[Expression],
    span: Span,
    // Column constraints (#1997): soft words in field position, e.g. `id: int primary key`
    primaryKey: Boolean = false,
    unique: Boolean = false,
    notNull: Boolean = false
) extends TypeElem:
  override def children: List[Expression] = Nil

/**
  * Definition scope (e.g., in xxx)
  * @param name
  * @param tpe
  * @param nodeLocation
  */
case class DefContext(name: Option[NameExpr], contextType: NameExpr, span: Span) extends Expression:
  override def children: List[Expression] = Nil

case class ModelDef(
    name: TableName,
    params: List[DefArg],
    givenRelationType: Option[RelationType],
    child: Query,
    span: Span,
    // `model m with { materialized: 'table' } = { ... }`: how `wvlet build` persists the model
    config: List[ConfigItem] = Nil,
    // `model m in <connector> = { ... }`: the connector that runs the body
    connector: Option[NameExpr] = None,
    // `model m extends a, b = { ... }`: declarations whose columns the model has, and whose
    // `primary key` columns are its key
    parents: List[NameExpr] = Nil
) extends LogicalPlan
    with HasTableName
    with LanguageStatement:
  override def children: List[LogicalPlan] = Nil

  override def relationType: RelationType = givenRelationType.getOrElse(child.relationType)

case class ValDef(name: TermName, dataType: DataType, expr: Expression, span: Span)
    extends LanguageStatement

/**
  * Statement repetition: `for <variable> in <iterable> { <body> }`. The iterable is an array-valued
  * expression, or a SubQueryExpression that supplies the values of its single column, or its rows
  * as structs when it has several columns. The body is compiled once; at run time each iteration
  * binds the variable like a `val` in a new child context and executes the body statements in
  * order. With `until (<query>)`, the query runs after each iteration, and the loop stops early
  * once it returns a row.
  */
case class ForLoop(
    variable: TermName,
    iterable: Expression,
    until: Option[SubQueryExpression],
    body: List[LogicalPlan],
    span: Span
) extends LanguageStatement:
  override def isEmpty: Boolean            = body.isEmpty
  override def children: List[LogicalPlan] = body

/**
  * A multi-table commit: `transaction { <statements> }`, or `BEGIN; <statements>; COMMIT;` in SQL.
  * The writes of the body are staged and become visible together at the end of the block; an error
  * or a failed `test` in the body discards them. `rollback` (SQL `ROLLBACK`) always discards them.
  */
case class TransactionBlock(body: List[LogicalPlan], rollback: Boolean, span: Span)
    extends LanguageStatement:
  override def isEmpty: Boolean            = body.isEmpty
  override def children: List[LogicalPlan] = body

/**
  * A partial query definition that can be applied to relations via pipe. Unlike ModelDef which
  * defines a complete query starting with 'from', PartialQueryDef defines a query fragment starting
  * with an operator (where, select, etc.) that can be composed with any relation.
  *
  * Example: def is_active = where age > 18 def core_fields = select id, name def older_than(min:
  * int) = where age > min
  *
  * Usage: from users | is_active | core_fields
  */
case class PartialQueryDef(
    name: TermName,
    params: List[DefArg],
    body: Relation,
    span: Span,
    defContexts: List[DefContext] = Nil
) extends LanguageStatement

/**
  * A named mapping of rows to a built-in type class, such as `edge[A]` or `interval[A]`:
  * `extend job_run as interval[timestamp] = { def interval_start = created_at; ... }`. When `name`
  * is a table, its rows get the mapping; `cast as name` gives it to the rows of a query.
  *
  * @param name
  *   The mapping name, which may also name a table
  * @param traitName
  *   The type class, e.g., edge or interval
  * @param typeArg
  *   The type argument A, which each def must have
  * @param defs
  *   One def per member of the type class, an expression over the input columns
  */
case class ExtendDef(
    name: NameExpr,
    traitName: NameExpr,
    typeArg: DataType,
    defs: List[FunctionDef],
    span: Span
) extends LanguageStatement

/**
  * FlowDef represents a data flow/workflow definition.
  *
  * A flow is a collection of named stages that define a data pipeline with branching, merging, and
  * control flow capabilities. Unlike PartialQueryDef which is a reusable query fragment, FlowDef
  * represents a complete workflow with multiple interconnected stages.
  *
  * Example:
  * {{{
  * flow CustomerJourney(entry_segment: string) = {
  *   stage entry = from users | where segment_id = entry_segment
  *   stage check = from entry | switch { case _.active -> engaged; else -> dormant }
  *   stage engaged = from check | activate('email')
  *   stage dormant = from check | end()
  * }
  * }}}
  *
  * @param name
  *   The name of the flow
  * @param dependency
  *   Optional dependency on another flow
  * @param params
  *   Parameters for the flow
  * @param config
  *   Configuration items for the flow (e.g., schedule, timezone)
  * @param stages
  *   List of stage definitions within the flow
  * @param span
  *   Source location
  */
case class FlowDef(
    name: TermName,
    dependency: Option[FlowDependency],
    params: List[DefArg],
    config: List[ConfigItem],
    stages: List[StageDef],
    span: Span
) extends LanguageStatement:

  /** The stages of the flow, each followed by those of its `fork` */
  def allStages: List[StageDef] = stages.flatMap { s =>
    val nested = List.newBuilder[StageDef]
    s.body
      .foreach {
        _.traverse { case f: FlowFork =>
          nested ++= f.stages
        }
      }
    s :: nested.result()
  }

end FlowDef
