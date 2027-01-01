package wvlet.lang.model.plan

import wvlet.lang.compiler.pipeline.SnapshotConfig
import wvlet.lang.api.LinePosition
import wvlet.lang.api.Span
import wvlet.lang.model.DataType.EmptyRelationType
import wvlet.lang.model.RelationType
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.*

import scala.collection.immutable.ListMap

/**
  * A base trait for all update operations (e.g., add/delete the table contents).
  */
trait Update extends TopLevelStatement with HasTableOrFileName:
  override def relationType: RelationType = EmptyRelationType
  // Default category for Update is DML, but can be overridden (e.g., Truncate is DDL)
  override def category: StatementCategory    = StatementCategory.DML
  override def requiresExecuteUpdate: Boolean = true

object Update:
  /**
    * Extract partition write options from a relation if it's a PartitioningHint, and return the
    * unwrapped child relation and the options.
    */
  def extractPartitionOptions(relation: Relation): (Relation, List[PartitionWriteOption]) =
    relation match
      case hint: PartitioningHint =>
        (hint.child, hint.partitionWriteOptions)
      case other =>
        (other, Nil)

trait Save extends Update with UnaryRelation

case class SaveOption(key: Identifier, value: Expression, span: Span) extends LeafExpression

case class SaveTo(
    child: Relation,
    target: TableOrFileName,
    saveOptions: List[SaveOption],
    span: Span,
    // `save to t if not exists`: seed-once semantics (CREATE TABLE IF NOT EXISTS ... AS);
    // false = create-or-replace, the save-to default
    ifNotExists: Boolean = false
) extends Save

case class AppendTo(
    child: Relation,
    target: TableOrFileName,
    columns: List[NameExpr] = Nil,
    span: Span,
    // `append to t on k1, k2`: keyed insert-or-update. Rows whose key columns match an
    // existing row replace its non-key columns; the rest insert (lowered to MERGE INTO).
    // Empty = plain insert
    keyColumns: List[NameExpr] = Nil,
    // `when matched|unmatched|missing [and cond] then ...` clauses of a keyed append, tried in
    // order (MERGE INTO); empty = replace on match, insert otherwise
    mergeClauses: List[MergeClause] = Nil
) extends Save:
  def isMerge: Boolean = mergeClauses.nonEmpty

  /** The name merge clauses use for the table row: the table name's last part */
  def mergeAlias: String =
    target match
      case q: QualifiedName =>
        q.leafName
      case l: StringLiteral =>
        l.unquotedValue

/**
  * Adds the changes of the rows of `child` since the last build to the history of `snapshot` model
  * `model`, creating the table when it doesn't exist. Planned by `wvlet build`: it has no syntax
  */
case class SaveSnapshot(
    child: Relation,
    target: TableOrFileName,
    model: String,
    key: List[String],
    config: SnapshotConfig,
    span: Span
) extends Save

/** Which rows a merge clause applies to */
enum MergeKind(val keyword: String):
  // A table row whose key an incoming row has
  case Matched extends MergeKind("matched")
  // An incoming row whose key no table row has
  case Unmatched extends MergeKind("unmatched")
  // A table row whose key no incoming row has
  case Missing extends MergeKind("missing")

/** The action of a merge clause */
enum MergeAction:
  case Update(sets: List[UpdateAssignment])
  case Delete
  // Empty assignments: the incoming row's columns by name
  case Insert(sets: List[UpdateAssignment])

  def assignments: List[UpdateAssignment] =
    this match
      case MergeAction.Update(a) =>
        a
      case MergeAction.Insert(a) =>
        a
      case MergeAction.Delete =>
        Nil

/**
  * `when <kind> [and <condition>] then <action>` of a keyed append. In its expressions, `new.<c>`
  * is the incoming row and `<table>.<c>` the table row
  */
case class MergeClause(
    kind: MergeKind,
    condition: Option[Expression],
    action: MergeAction,
    span: Span
) extends Expression:
  override def children: Seq[Expression] = condition.toSeq ++ action.assignments

  // The assignments are in the action, which isn't an expression
  override protected def mapElements(f: Any => AnyRef): IndexedSeq[AnyRef] =
    def mapped(sets: List[UpdateAssignment]) = f(sets).asInstanceOf[List[UpdateAssignment]]
    val newAction                            =
      action match
        case MergeAction.Update(sets) =>
          MergeAction.Update(mapped(sets))
        case MergeAction.Insert(sets) =>
          MergeAction.Insert(mapped(sets))
        case MergeAction.Delete =>
          action
    IndexedSeq(kind, f(condition), newAction, f(span))

object MergeClause:
  /** Fails on an action its kind of row can't take: only an incoming row with a new key inserts */
  def validate(c: MergeClause)(using wvlet.lang.compiler.CompilationUnit): Unit =
    val ok =
      (c.kind, c.action) match
        case (MergeKind.Unmatched, _: MergeAction.Insert) =>
          true
        case (MergeKind.Unmatched, _) =>
          false
        case (_, _: MergeAction.Insert) =>
          false
        case _ =>
          true
    if !ok then
      val allowed =
        if c.kind == MergeKind.Unmatched then
          "insert"
        else
          "update or delete"
      throw wvlet
        .lang
        .api
        .StatusCode
        .SYNTAX_ERROR
        .newException(
          s"when ${c.kind.keyword} takes ${allowed}, not ${actionName(c.action)}",
          c.sourceLocationOfCompilationUnit
        )

  def actionName(a: MergeAction): String =
    a match
      case _: MergeAction.Update =>
        "update"
      case MergeAction.Delete =>
        "delete"
      case _: MergeAction.Insert =>
        "insert"

end MergeClause

/**
  * Delete qualifying rows from the target table
  * @param child
  * @param target
  * @param span
  */
case class Delete(child: Relation, target: TableOrFileName, span: Span) extends Save

/**
  * Flow-style row update: `from t where ... update col = expr, ...`. Like Delete, the child must
  * reduce to filters over a single table reference (validated at parse time)
  */
case class UpdateColumns(
    child: Relation,
    target: TableOrFileName,
    assignments: List[UpdateAssignment],
    span: Span
) extends Save

case class Truncate(target: TableOrFileName, span: Span) extends Update with LeafPlan

/**
  * Create or replace a view from a query: flow form `from ... save as view v` or block form
  * `save as view v { query }`. A row-consuming statement, so it lives in the save family;
  * semantically DDL (defines a catalog object)
  */
case class CreateView(target: TableOrFileName, replace: Boolean, child: Relation, span: Span)
    extends Save:
  override def category: StatementCategory = StatementCategory.DDL

// SQL equivalent operators

enum CreateMode:
  case NoOverwrite
  case IfNotExists
  case Replace

case class CreateTableAs(
    target: TableOrFileName,
    createMode: CreateMode,
    child: Relation,
    properties: List[(NameExpr, Expression)] = Nil,
    partitionWriteOptions: List[PartitionWriteOption] = Nil,
    span: Span,
    // The table's `COMMENT '...'`
    comment: Option[String] = None
) extends Save:
  override def relationType: RelationType = EmptyRelationType
  // CreateTableAs is semantically DDL (creates schema), kept under Save/Update for JDBC routing
  override def category: StatementCategory = StatementCategory.DDL

case class InsertInto(
    target: TableOrFileName,
    columns: List[NameExpr],
    child: Relation,
    partitionWriteOptions: List[PartitionWriteOption] = Nil,
    span: Span
) extends Save:
  override def relationType: RelationType = EmptyRelationType

case class InsertOverwrite(
    target: TableOrFileName,
    child: Relation,
    partitionWriteOptions: List[PartitionWriteOption] = Nil,
    span: Span
) extends Save
