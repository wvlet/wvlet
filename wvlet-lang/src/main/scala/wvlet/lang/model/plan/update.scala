package wvlet.lang.model.plan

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
    keyColumns: List[NameExpr] = Nil
) extends Save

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
