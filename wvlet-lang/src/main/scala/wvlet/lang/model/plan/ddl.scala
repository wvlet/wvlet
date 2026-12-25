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

import wvlet.lang.compiler.TermName
import wvlet.lang.api.LinePosition
import wvlet.lang.api.Span
import wvlet.lang.api.StatusCode
import wvlet.lang.model.DataType.EmptyRelationType
import wvlet.lang.model.DataType
import wvlet.lang.model.RelationType
import wvlet.lang.model.expr.*

/*
 * SQL statements for changing the table schema or catalog
 */
trait DDL extends TopLevelStatement with LeafPlan:
  override def relationType: RelationType  = EmptyRelationType
  override def category: StatementCategory = StatementCategory.DDL

case class TableDef(name: NameExpr, params: Seq[TableDefParam], span: Span) extends DDL:

  def getParam(paramName: NameExpr): Option[NameExpr] = params
    .find(_.name == paramName)
    .map(_.paramValue)

  def getType: Option[NameExpr] = params.find(_.name.fullName == "type").map(_.paramValue)

case class TableDefParam(name: NameExpr, paramValue: NameExpr, span: Span) extends Expression:
  override def children: Seq[Expression] = Nil

case class CreateSchema(
    schema: NameExpr,
    ifNotExists: Boolean,
    properties: Option[Seq[SchemaProperty]],
    span: Span,
    // `create schema s in '<uri>'` (#1995): a self-describing storage location, rendered as a
    // schema property (e.g. Trino's WITH (location = ...)) on engines that support one
    location: Option[StringLiteral] = None,
    // `with key: value, ...` engine properties riding outside the keyword budget
    options: List[SaveOption] = Nil
) extends DDL

case class DropSchema(
    schema: NameExpr,
    ifExists: Boolean,
    span: Span,
    // `drop schema s with cascade: true` (#1995): drop the contained objects as well
    cascade: Boolean = false
) extends DDL

case class DropDatabase(database: NameExpr, ifExists: Boolean, cascade: Boolean, span: Span)
    extends DDL

case class RenameDatabase(database: NameExpr, renameTo: NameExpr, span: Span) extends DDL

case class CreateTable(
    table: NameExpr,
    ifNotExists: Boolean,
    tableElems: List[TableElement],
    properties: List[(NameExpr, Expression)] = Nil,
    span: Span,
    // `create or replace table t`: drop-and-recreate, following SQL semantics exactly
    replace: Boolean = false,
    // The table's `COMMENT '...'`
    comment: Option[String] = None
) extends DDL

case class DropTable(table: NameExpr, ifExists: Boolean, span: Span) extends DDL

/**
  * Import an external database under an alias: `import database 'file.duckdb' [as archive] [with
  * read_only: true]` (also spelled `use '...' as archive`). The path is self-describing (file
  * extension or URI scheme selects the engine type); engine-specific modifiers ride in the trailing
  * `with` options
  */
case class AttachDatabase(
    path: StringLiteral,
    alias: NameExpr,
    options: List[SaveOption],
    span: Span
) extends DDL

/**
  * Create an L-Store database at a path and import it: `create database '<path>' as x [with
  * profile: 'p']`. With `if not exists`, a folder that holds a database already is imported instead
  */
case class CreateDatabase(
    path: StringLiteral,
    alias: NameExpr,
    ifNotExists: Boolean,
    span: Span,
    options: List[SaveOption] = Nil
) extends DDL

/** Name the current version of the current database: `create snapshot month_close` */
case class CreateSnapshot(name: NameExpr, span: Span) extends DDL

/**
  * A branch of the current database, from its current branch at a version (the latest by default):
  * `create branch exp [at version 120]`
  */
case class CreateBranch(name: NameExpr, pin: Option[TablePin], span: Span) extends DDL

/**
  * A workspace of the current L-Store database, a versioned tree of files named like a table:
  * `create workspace docs [if not exists] [with k: v]`
  */
case class CreateWorkspace(
    name: NameExpr,
    ifNotExists: Boolean,
    options: List[SaveOption],
    span: Span
) extends DDL

/** Drop a workspace and its entries: `drop workspace docs [if exists]` */
case class DropWorkspace(name: NameExpr, ifExists: Boolean, span: Span) extends DDL

/**
  * Upload local files into a workspace as one commit: `put 'out' to docs/'runs/' [with message:
  * '...']`. A glob or folder keeps the paths below its folder, under the target folder (a path
  * ending in `/`, or the workspace itself); a target file path takes one file
  */
case class PutWorkspaceFiles(
    source: StringLiteral,
    workspace: NameExpr,
    path: Option[StringLiteral],
    options: List[SaveOption],
    span: Span
) extends DDL

/**
  * Delete paths and folders (ending in `/`; `'/'` for all) of a workspace as one commit:
  * `remove docs/'a.md', docs/'tmp/' [with message: '...']`
  */
case class RemoveWorkspaceFiles(
    workspace: NameExpr,
    paths: List[StringLiteral],
    options: List[SaveOption],
    span: Span
) extends DDL

/**
  * Merge a branch's workspaces into branch `into` (the current one without):
  * `merge branch dev [into main] [with message: '...']`. Conflicts are staged
  */
case class MergeBranch(
    source: NameExpr,
    into: Option[NameExpr],
    options: List[SaveOption],
    span: Span
) extends DDL

/**
  * Settle a conflict of a merge staged into the current branch:
  * `resolve docs/'a.md' using ours|theirs|base|'<local file>' [with merge_id: '<id>']`
  *
  * @param using
  *   The name `ours`, `theirs`, or `base`, or a string literal naming a local file
  */
case class ResolveConflict(
    workspace: NameExpr,
    path: StringLiteral,
    using: Expression,
    options: List[SaveOption],
    span: Span
) extends DDL

object ResolveConflict:
  /** The versions of a path in conflict that settle it */
  val Sides: Set[String] = Set("ours", "theirs", "base")

/** Drop a merge staged into the current branch, or its only one: `abort merge ['<id>']` */
case class AbortMerge(mergeId: Option[StringLiteral], span: Span) extends DDL

/**
  * Undo (`revert`) or apply again (`cherry-pick`) a changeset of an L-Store database's workspaces
  * as a commit on the current branch: `revert changeset 12`, `cherry-pick changeset 12.1 from
  * branch dev` (transaction 1 of version 12 alone)
  */
case class PickChangeset(
    operation: String,
    version: Long,
    ordinal: Option[Int],
    from: Option[NameExpr],
    options: List[SaveOption],
    span: Span
) extends DDL

/**
  * Replay a branch's changesets onto another branch's head: `rebase branch dev onto main as dev2`
  * makes branch dev2, and without `as` branch dev is re-created with the result
  */
case class RebaseBranch(source: NameExpr, onto: NameExpr, as: Option[NameExpr], span: Span)
    extends DDL

object PickChangeset:
  val Revert     = "revert"
  val CherryPick = "cherry-pick"

/** Read and write branch `name` of the current database for the session: `use branch exp` */
case class UseBranch(name: NameExpr, span: Span) extends DDL

/** Drop a branch of the current database: `drop branch exp` */
case class DropBranch(name: NameExpr, span: Span) extends DDL

/**
  * A named cursor on the current branch of the current database, at its latest version:
  * `create subscription etl [on orders, customers] [with max_lag: '3 days']`. Expiry keeps the
  * changes after it for the tables it follows (every table without `on`) until its consumer lags
  * past `max_lag`
  */
case class CreateSubscription(
    name: NameExpr,
    tables: List[QualifiedName],
    options: List[SaveOption],
    span: Span
) extends DDL

/** Drop a subscription of the current branch: `drop subscription etl` */
case class DropSubscription(name: NameExpr, span: Span) extends DDL

/**
  * Move a subscription's cursor to the last version its consumer finished: `advance subscription
  * etl to version 130`
  */
case class AdvanceSubscription(name: NameExpr, version: Long, span: Span) extends DDL

/**
  * Restore a table of an L-Store database as a commit that keeps its versions: `restore table t`
  * (the latest dropped `t`), `restore table t at version 120` (the table named `t` then, dropped or
  * live), and `as t2` to restore it under another name
  */
case class RestoreTable(table: NameExpr, pin: Option[TablePin], as: Option[NameExpr], span: Span)
    extends DDL

/**
  * A table whose rows are another table's, without copying data: `create table a clone b [at
  * version 120]`. Later changes to either are not visible in the other
  */
case class CloneTable(table: NameExpr, source: NameExpr, pin: Option[TablePin], span: Span)
    extends DDL

// Unified ALTER TABLE structure. A `reshape t { ... }` block carries multiple operations;
// SQL emits one ALTER TABLE statement per operation
case class AlterTable(
    table: NameExpr,
    ifExists: Boolean,
    operations: List[AlterTableOps],
    span: Span
) extends DDL

object AlterTable:
  /** Single-operation form used by the SQL parser (one op per ALTER TABLE statement) */
  def apply(table: NameExpr, ifExists: Boolean, operation: AlterTableOps, span: Span): AlterTable =
    AlterTable(table, ifExists, List(operation), span)

// ALTER TABLE operations
sealed trait AlterTableOps:
  def nodeName: String = this.getClass.getSimpleName
  def span: Span

case class RenameTableOp(newName: NameExpr, span: Span) extends AlterTableOps

case class AddColumnOp(column: ColumnDef, ifNotExists: Boolean = false, span: Span)
    extends AlterTableOps

case class DropColumnOp(column: NameExpr, ifExists: Boolean = false, span: Span)
    extends AlterTableOps

case class RenameColumnOp(
    oldName: NameExpr,
    newName: NameExpr,
    ifExists: Boolean = false,
    span: Span
) extends AlterTableOps

case class AlterColumnSetDataTypeOp(
    column: NameExpr,
    dataType: DataType,
    using: Option[Expression] = None,
    span: Span
) extends AlterTableOps

case class AlterColumnDropNotNullOp(column: NameExpr, span: Span) extends AlterTableOps

case class AlterColumnSetDefaultOp(column: NameExpr, defaultValue: Expression, span: Span)
    extends AlterTableOps

case class AlterColumnDropDefaultOp(column: NameExpr, span: Span) extends AlterTableOps

case class AlterColumnSetNotNullOp(column: NameExpr, span: Span) extends AlterTableOps

case class SetAuthorizationOp(
    principal: NameExpr,
    principalType: Option[String] = None, // "USER" or "ROLE"
    span: Span
) extends AlterTableOps

case class SetPropertiesOp(properties: List[(NameExpr, Expression)], span: Span)
    extends AlterTableOps

case class ExecuteOp(
    command: NameExpr,
    parameters: List[(NameExpr, Expression)] = Nil,
    where: Option[Expression] = None,
    span: Span
) extends AlterTableOps

case class DropView(viewName: NameExpr, ifExists: Boolean, span: Span) extends DDL
