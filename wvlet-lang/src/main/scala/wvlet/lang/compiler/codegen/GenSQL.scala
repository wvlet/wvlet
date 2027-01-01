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
package wvlet.lang.compiler.codegen

import wvlet.lang.compiler.analyzer.AccessCheck
import wvlet.lang.compiler.analyzer.StructFields
import wvlet.lang.compiler.codegen.SqlTemplate.*
import wvlet.lang.compiler.remote.RemoteAccess
import wvlet.lang.BuildInfo
import wvlet.lang.api.SourceLocation
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.Catalog
import wvlet.lang.catalog.Catalog.TableName
import wvlet.lang.compiler.planner.ExecutionPlanner
import wvlet.lang.compiler.pipeline.ModelBuildSpec
import wvlet.lang.compiler.pipeline.SnapshotModel
import wvlet.lang.compiler.pipeline.SnapshotSQL
import wvlet.lang.compiler.analyzer.TableBindings
import wvlet.lang.compiler.typer.Typer
import wvlet.lang.compiler.transform.ExpressionEvaluator
import wvlet.lang.compiler.transform.HiveHoistCTEs
import wvlet.lang.compiler.transform.PreprocessLocalExpr
import wvlet.lang.compiler.CatalogSite
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.Name
import wvlet.lang.compiler.Phase
import wvlet.lang.compiler.PinnedModels
import wvlet.lang.compiler.QueryLimits
import wvlet.lang.compiler.SourceIO
import wvlet.lang.compiler.SourceLocator
import wvlet.lang.compiler.Symbol
import wvlet.lang.compiler.TermName
import wvlet.lang.compiler.ValSymbolInfo
import wvlet.lang.model.DataType
import wvlet.lang.model.RelationType
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.*
import wvlet.lang.compiler.transform.MergePlan
import wvlet.lang.model.plan.JoinType.*

import scala.util.control.NonFatal

case class GeneratedSQL(sql: String, plan: Relation)

object GenSQL extends Phase("generate-sql"):

  override def run(unit: CompilationUnit, context: Context): CompilationUnit =
    // Generate SQL from the resolved plan
    // generateSQL(unit.resolvedPlan)
    // Attach the generated SQL to the CompilationUnit
    unit

  private def sqlGeneratorFor(dbType: DBType)(using ctx: Context): SqlGenerator = SqlGenerator(
    CodeFormatterConfig().copy(sqlDBType = dbType)
  )

  def generateSQL(unit: CompilationUnit, targetPlan: Option[LogicalPlan] = None)(using
      ctx: Context
  ): String =
    val statements = List.newBuilder[String]

    def loop(p: ExecutionPlan)(using ctx: Context): Unit =
      p match
        case ExecuteTasks(tasks) =>
          tasks.foreach(loop)
        case ExecuteQuery(plan) =>
          plan match
            case r: Relation =>
              val gen = GenSQL.generateSQLFromRelation(r)(using ctx)
              statements += gen.sql
            case other =>
              warn(ctx.hideSecrets(s"Unsupported query type: ${other.pp}"))
        case ExecuteSave(save, queryPlan) =>
          statements ++= generateSaveSQL(save, ctx)
        case ExecuteValDef(v) =>
          bindVal(v)
        case ExecuteFor(f, body) =>
          // Without an engine, only constant array iterables can be unrolled into SQL
          loopArrayValues(f.iterable)(using ctx) match
            case Some(values) =>
              if f.until.nonEmpty then
                warn(
                  "Generating SQL for every iteration: a for-loop checks until only when it runs"
                )
              values.foreach { value =>
                loop(body)(using loopIterationContext(f, value)(using ctx))
              }
            case None =>
              warn(
                ctx.hideSecrets(
                  s"Cannot generate SQL for a for-loop over a non-constant iterable: ${f
                      .iterable
                      .pp}"
                )
              )
        case cmd: ExecuteCommand =>
          cmd.execute match
            case ExecuteExpr(e, _) =>
              val sql = generateExecute(e)(using ctx)
              statements += sql
            // Imported L-Store databases and devices exist only on the wvlet engine
            case u @ (_: UseDatabase | _: UseDevice) =>
              throw StatusCode
                .NOT_IMPLEMENTED
                .newException(
                  s"${u.nodeName} is supported only by the wvlet engine, not ${ctx.dbType}",
                  u.sourceLocation
                )
            case _ =>
              warn(ctx.hideSecrets(s"Unsupported command: ${cmd}"))
        case ExecuteDDL(ddl) =>
          statements ++= generateDDLSQL(ddl, ctx)
        case ExecuteTransaction(t, body) =>
          if ctx.dbType != DBType.DuckDB && ctx.dbType != DBType.Snowflake then
            throw StatusCode
              .NOT_IMPLEMENTED
              .newException(
                s"transaction { ... } is not supported on ${ctx.dbType}: it compiles to " +
                  "BEGIN TRANSACTION ... COMMIT on DuckDB and Snowflake, and runs on the wvlet " +
                  "engine with an L-Store database",
                t.sourceLocation
              )
          statements += "BEGIN TRANSACTION"
          loop(body)
          statements += (
            if t.rollback then
              "ROLLBACK"
            else
              "COMMIT"
          )
        case ExecuteNothing =>
        // ok
        case other =>
          warn(ctx.hideSecrets(s"Unsupported execution plan: ${other.pp}"))
    end loop

    val executionPlan =
      if targetPlan.isEmpty then
        if unit.executionPlan.isEmpty then
          ExecutionPlanner.plan(unit, ctx)
        else
          unit.executionPlan
      else
        // Create an execution plan for sub queries
        ExecutionPlanner.plan(unit, targetPlan.get)(using ctx)
    loop(executionPlan)
    val queries = statements.result()
    val sql     = queries.mkString("\n;\n")
    if queries.size > 1 then
      // Add a last semicolon for multiple statements
      s"${sql}\n;"
    else
      sql

  end generateSQL

  private val HeaderPrefix = "-- wvlet "

  /** `sql` without the comment that names the wvlet version and the statement's source line */
  def withoutHeader(sql: String): String =
    if sql.startsWith(HeaderPrefix) then
      sql.dropWhile(_ != '\n').stripPrefix("\n")
    else
      sql

  private def withHeader(sql: String, sourceLocation: SourceLocation)(using ctx: Context): String =
    def headerComment: String =
      val header = Seq.newBuilder[String]
      header += s"version=${BuildInfo.version}"
      val src =
        if !ctx.compilationUnit.sourceFile.isEmpty then
          header += s"src=${sourceLocation.lineLocationString}"
      SqlComment.line(s"wvlet ${header.result().mkString(", ")}")

    s"${headerComment}\n${sql}"

  def generateSQLFromRelation(q: Relation, addHeader: Boolean = true)(using
      ctx: Context
  ): GeneratedSQL =
    val expanded =
      if ctx.dbType == DBType.Hive then
        QueryLimits.withinStack("hoist CTEs")(HiveHoistCTEs.hoist(expand(q, ctx)))
      else
        expand(q, ctx)
    val gen = sqlGeneratorFor(ctx.dbType)
    val sql = gen.print(expanded)

    val query: String =
      if addHeader then
        withHeader(sql, q.sourceLocation)
      else
        sql
    trace(ctx.hideSecrets(s"[plan]\n${expanded.pp}\n[SQL]\n${query}"))
    GeneratedSQL(query, expanded)

  /**
    * The SQL of one part of a federated statement, in the dialect of the connector it runs on,
    * which may differ from the dialect the statement was compiled for
    */
  def generateFragmentSQL(q: Relation, dbType: DBType)(using ctx: Context): String =
    val expanded = expand(q, ctx)
    sqlGeneratorFor(dbType).print(expanded)

  /** Render a side-effecting catalog statement (create/drop schema or table, truncate) as SQL */
  def generateDDLSQL(ddl: TopLevelStatement, context: Context): List[String] =
    given Context = context
    checkTarget(ddl)
    val gen = sqlGeneratorFor(context.dbType)
    ddl match
      // Attachment runs on DuckDB. Generic is the CLI's default (no explicit profile) context
      // type while the default execution engine is DuckDB, so it must pass the guard too
      case a: AttachDatabase
          if context.dbType != DBType.DuckDB && context.dbType != DBType.Generic =>
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(
            s"import database '...' as ${a
                .alias
                .fullName} (database attachment) is not supported on ${context.dbType}",
            a.sourceLocation
          )
      case t: Truncate if t.isForTable && boundTargetName(t.targetName) != t.targetName =>
        List(
          withHeader(s"truncate table ${sqlName(boundTargetName(t.targetName))}", t.sourceLocation)
        )
      // L-Store databases, versions, and snapshots exist only on the wvlet engine
      case d @ (
            _: CreateDatabase | _: CreateSnapshot | _: CreateBranch | _: UseBranch | _: DropBranch |
            _: RestoreTable | _: CreateWorkspace | _: DropWorkspace | _: PutWorkspaceFiles |
            _: RemoveWorkspaceFiles | _: MergeBranch | _: ResolveConflict | _: AbortMerge |
            _: PickChangeset | _: RebaseBranch | _: CreateSubscription | _: DropSubscription |
            _: AdvanceSubscription
          ) =>
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(
            s"${d.nodeName} is supported only by the wvlet engine, not ${context.dbType}",
            d.sourceLocation
          )
      case c: CloneTable if c.pin.nonEmpty || context.dbType != DBType.Snowflake =>
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(
            s"create table ... clone is not supported on ${context.dbType}",
            c.sourceLocation
          )
      // Schema locations and properties render as Trino's WITH (...) clause; engines without
      // schema properties (e.g. DuckDB) reject them loudly instead of dropping the semantics.
      // Generic stays dialect-neutral and prints the Trino spelling
      case c: CreateSchema
          if (c.location.nonEmpty || c.options.nonEmpty) && context.dbType != DBType.Trino &&
            context.dbType != DBType.Generic =>
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(
            s"create schema ${c.schema.fullName} with a location or options is not supported " +
              s"on ${context.dbType}",
            c.sourceLocation
          )
      // Declared column defaults and key constraints render into the CREATE TABLE columns;
      // engines without them (e.g. Trino) reject the create loudly instead of dropping the
      // semantics. Generic stays dialect-neutral and prints the standard spelling
      case c: CreateTable if unsupportedColumnFeature(c.tableElems).nonEmpty =>
        throw columnFeatureNotSupported(
          unsupportedColumnFeature(c.tableElems).get,
          c.table.fullName,
          c.sourceLocation
        )
      case c: CreateTable if c.replace && !context.dbType.supportCreateOrReplace =>
        // Engines without CREATE OR REPLACE decompose it into an explicit drop + create
        c.tableElems
          .collectFirst {
            case l: LikeTableDef if l.tableName.fullName.equalsIgnoreCase(c.table.fullName) =>
              throw StatusCode
                .NOT_IMPLEMENTED
                .newException(
                  s"create or replace table ${c.table.fullName} can't copy the columns of the " +
                    s"table that it replaces on ${context.dbType}",
                  l.sourceLocation
                )
          }
        withHeader(s"drop table if exists ${sqlName(c.table.fullName)}", c.sourceLocation) ::
          createTableSQL(c.copy(replace = false), gen)
      case c: CreateTable =>
        createTableSQL(c, gen)
      case a: AlterTable if a.operations.size > 1 =>
        // A reshape block carries multiple operations; emit one ALTER TABLE statement per
        // operation so each runs as its own SQL statement
        a.operations
          .map { op =>
            withHeader(
              gen.print(AlterTable(a.table, a.ifExists, List(op), a.span)),
              a.sourceLocation
            )
          }
      case _ =>
        List(withHeader(gen.print(ddl), ddl.sourceLocation))
    end match

  end generateDDLSQL

  /** CREATE TABLE, then `COMMENT ON TABLE` for databases without an inline table comment */
  private def createTableSQL(c: CreateTable, gen: SqlGenerator)(using
      context: Context
  ): List[String] =
    c.comment match
      case Some(comment) if SqlGenerator.commentOnDBTypes.contains(context.dbType) =>
        List(
          withHeader(gen.print(c.copy(comment = None)), c.sourceLocation),
          withHeader(
            SqlGenerator.commentOnTableSQL(context.dbType, sqlName(c.table.fullName), comment),
            c.sourceLocation
          )
        )
      case _ =>
        List(withHeader(gen.print(c), c.sourceLocation))

  /**
    * The effective write target and declared columns for an `append to`/`save to` table name. A
    * `table ... in <catalog>.<schema>` declaration matching the reference qualifies the target with
    * its binding — so writes land where reads of the declared name resolve — while other names keep
    * the current default-schema qualification
    */
  private def writeTargetOf(targetName: String)(using
      context: Context
  ): (TableName, List[ColumnDef]) =
    val decl = TableBindings.declarationAtRun(targetName)
    val cols = decl.map(_.columns).getOrElse(Nil)
    decl.flatMap(_.boundName) match
      case Some(bound) =>
        (bound.in(context.dbType), cols)
      case None =>
        val tbl = TableName.parse(targetName)
        (
          TableName(tbl.catalog, Some(tbl.schema.getOrElse(context.connectionSchema)), tbl.name),
          cols
        )

  /**
    * The name that a statement writes `targetName` by: the location of its `table ... in`
    * declaration if it has one, where reads of the name resolve, and the written name otherwise
    */
  private def boundTargetName(targetName: String)(using context: Context): String = TableBindings
    .declarationAtRun(targetName)
    .flatMap(_.boundName)
    .map(_.in(context.dbType).fullName)
    .getOrElse(targetName)

  /**
    * Fails if `query` reads the table `targetName`, which is dropped before the query runs where
    * the database can't replace a table in one step
    */
  private def checkNotReadByItsReplacement(targetName: String, query: Relation, at: Save)(using
      context: Context
  ): Unit =
    // A name without a catalog is in the current one
    def keyOf(name: String): List[String] =
      val t       = writeTargetOf(name)._1
      val catalog =
        if context.dbType.supportCatalogNames then
          t.catalog.orElse(Some(context.catalog.catalogName))
        else
          None
      (catalog.toList ++ t.schema :+ t.name).map(_.toLowerCase)
    val target                                         = keyOf(targetName)
    def check(p: LogicalPlan, ctes: Set[String]): Unit = p.traverseOnce {
      case w: WithQuery =>
        val names = w.queryDefs.map(_.alias.leafName.toLowerCase)
        // A CTE reads those before it, and WITH RECURSIVE also itself and later ones
        val visible =
          w.queryDefs
            .zip(names)
            .foldLeft(
              if w.isRecursive then
                ctes ++ names
              else
                ctes
            ) { case (seen, (d, name)) =>
              check(d, seen)
              seen + name
            }
        check(w.queryBody, visible)
      case r: Relation if WithQuery.nameReadBy(r).exists(ctes.contains) =>
      case t: (TableRef | HasTableName)                                 =>
        val name =
          t match
            case r: TableRef =>
              r.name.fullName
            case h: HasTableName =>
              h.name.fullName
        if keyOf(name) == target then
          throw StatusCode
            .NOT_IMPLEMENTED
            .newException(
              s"${context.dbType} can't replace a table in one step, so ${targetName} would be " +
                "dropped before the query reads it. Save to another table",
              at.sourceLocation
            )
    }
    check(query, Set.empty)

  end checkNotReadByItsReplacement

  /**
    * The declared column feature the target engine cannot express in CREATE TABLE, if any: column
    * defaults (#1997 defaults slice) or key constraints (#1997 constraints slice)
    */
  private def unsupportedColumnFeature(tableElems: List[TableElement])(using
      context: Context
  ): Option[String] =
    def has(f: ColumnDef => Boolean): Boolean = tableElems.exists {
      case c: ColumnDef =>
        f(c)
      case _ =>
        false
    }
    if has(_.defaultValue.nonEmpty) && !context.dbType.supportColumnDefaultValues then
      Some("column default values")
    else if has(c => c.primaryKey || c.unique) && !context.dbType.supportKeyConstraints then
      Some("key constraints (primary key / unique)")
    else
      None

  private def columnFeatureNotSupported(feature: String, tableName: String, loc: SourceLocation)(
      using context: Context
  ): WvletLangException = StatusCode
    .NOT_IMPLEMENTED
    .newException(
      s"creating table ${tableName} with ${feature} is not supported on ${context.dbType}",
      loc
    )

  /** Hive takes the WITH clause before INSERT, not after it */
  private def insertSQL(target: String, query: GeneratedSQL)(using ctx: Context): String =
    query.plan match
      case w: WithQuery if ctx.dbType == DBType.Hive =>
        val gen = sqlGeneratorFor(ctx.dbType)
        s"${gen.printWithClause(w)}\ninsert into ${target}\n${gen.print(w.queryBody)}"
      case _ =>
        s"insert into ${target}\n${query.sql}"

  // Unnamed columns have placeholder names such as <empty>
  private[codegen] def isUnnamed(column: String): Boolean =
    column.isEmpty || column == "*" || column.startsWith("<")

  /** Tells the column names of a SQL query by asking the database, without reading its rows */
  type DescribeQuery = String => List[String]

  /**
    * The output column names, known also when the columns' types aren't. None if some are unknown
    */
  private[codegen] def columnNamesOf(t: RelationType): Option[List[String]] =
    val names = t.fields.map(_.name.name)
    t match
      case a: DataType.AliasedType =>
        columnNamesOf(a.baseType)
      // Databases order the columns of a merged join differently: see joinColumnNamesOf
      case c: DataType.ConcatType
          if c.mergedColumns.isDefined || c.inputTypes.exists(columnNamesOf(_).isEmpty) =>
        None
      case a: DataType.AggregationType if !a.isResolved =>
        None
      case _ if t.hasUnknownColumns || names.isEmpty || names.contains("*") =>
        None
      case _ =>
        Some(names)

  /**
    * Whether `r` may have more columns than its list of aliases, as its input's are unknown. Trino
    * takes only a full list
    */
  private[codegen] def hasOpenAliases(r: Relation, dbType: DBType)(using Context): Boolean =
    r match
      case AliasedRelation(child, _, Some(_), _) =>
        dbType != DBType.Trino && outputColumnNamesOf(child).isEmpty
      case _ =>
        r.children
          .exists {
            case c: Relation =>
              hasOpenAliases(c, dbType)
            case _ =>
              false
          }

  /** The output column names of a query, with the stars over known columns expanded */
  private[compiler] def outputColumnNamesOf(r: Relation)(using ctx: Context): Option[List[String]] =
    r match
      case j: Join =>
        joinColumnNamesOf(j)
      case w: WithQuery =>
        outputColumnNamesOf(w.queryBody)
      case a @ AliasedRelation(_, _, Some(columns), _) =>
        // The columns after a shorter list of aliases keep their names
        val aliases = columns.map(_.name.name)
        Some(aliases ++ outputColumnNamesOf(a.child).getOrElse(Nil).drop(aliases.size))
      case a: AliasedRelation =>
        outputColumnNamesOf(a.child)
      case n: NamedRelation =>
        outputColumnNamesOf(n.child)
      case p: Project =>
        val names = p
          .selectItems
          .zip(p.relationType.fields)
          .map {
            case (SingleColumn(_, _: Wildcard, _), _) =>
              outputColumnNamesOf(p.child)
            case (SingleColumn(_, DotRef(q: NameExpr, _: Wildcard, _, _), _), _) =>
              RelationType.findRelation(p.child.relationType, q.leafName).flatMap(columnNamesOf)
            case (_, field) =>
              Some(List(field.name.name)).filterNot(_.contains("*"))
          }
        Option.when(names.forall(_.isDefined))(names.flatten.flatten)
      case a: AddColumnsToRelation =>
        outputColumnNamesOf(a.child).map { names =>
          val (existing, added) = AddedColumns.names(a.child.relationType, names, a.newColumns)
          existing ++ added
        }
      case p: PrependColumnsToRelation =>
        outputColumnNamesOf(p.child).map { names =>
          val (existing, added) = AddedColumns.names(p.child.relationType, names, p.newColumns)
          added ++ existing
        }
      case s @ (_: ExcludeColumnsFromRelation | _: RenameColumnsFromRelation | _: ShiftColumns)
          if s.relationType.hasUnknownColumns =>
        val input = s.child.relationType.fields.map(_.name.name)
        // The type has the names, unless it lacks some of the input's
        Option.when(outputColumnNamesOf(s.child).contains(input))(
          s.relationType.fields.map(_.name.name)
        )
      // Operators that keep the columns, such as where and limit
      case u: UnaryRelation if u.relationType eq u.child.relationType =>
        outputColumnNamesOf(u.child)
      case _ if AddedColumns.isPivoted(r) =>
        None
      case _ =>
        columnNamesOf(r.relationType)

  /**
    * The columns of `select *` over a join. A join on the same columns gives them once: in their
    * place in the left input on DuckDB, and before all others on Trino, as in standard SQL
    */
  private def joinColumnNamesOf(j: Join)(using ctx: Context): Option[List[String]] =
    val keys =
      j.cond match
        case c: JoinOnTheSameColumns =>
          Some(c.columns.map(_.leafName))
        case _ =>
          j.naturalKeys
    for
      left  <- outputColumnNamesOf(j.left)
      right <- outputColumnNamesOf(j.right)
      names <-
        (j.cond, keys) match
          case (_: NaturalJoin, None) =>
            None
          case (_, None) =>
            Some(left ++ right)
          case (_, Some(ks)) =>
            def isKey(n: String) = ks.exists(_.equalsIgnoreCase(n))
            ctx.dbType match
              case DBType.DuckDB =>
                Some(left ++ right.filterNot(isKey))
              case DBType.Trino =>
                Some(ks ++ left.filterNot(isKey) ++ right.filterNot(isKey))
              case _ =>
                None
    yield names

  /**
    * The target columns of `append to` a table without a column list: the query's column names, so
    * rows match the table by name. None (by position) when the names are the table's in order, or
    * none of them is a table column (rows without names). Some names matching and others not, or
    * missing, is an error. `describe` tells the columns of a query that the compiler doesn't know,
    * such as raw SQL; without it, appending such a query is an error, since it may swap values
    */
  private def appendColumnsByName(
      a: AppendTo,
      tableName: String,
      tableNames: Seq[String],
      input: Relation,
      sql: String,
      describe: Option[DescribeQuery]
  )(using context: Context): Option[List[String]] =
    def has(n: String)           = tableNames.exists(_.equalsIgnoreCase(n))
    lazy val names: List[String] = outputColumnNamesOf(input)
      .orElse(describe.map(_(sql)))
      .getOrElse(
        throw StatusCode
          .COLUMN_NOT_FOUND
          .newException(
            s"The columns of the rows appended to ${tableName} aren't known until the query runs, " +
              "so they can't be matched to the table's columns by name. Select the columns by " +
              s"name, or list the target columns as in append to ${a.targetName}(${tableNames
                  .mkString(", ")})",
            a.sourceLocation
          )
      )
    if tableNames.isEmpty then
      None
    else if names.size == tableNames.size && names.zip(tableNames).forall(_.equalsIgnoreCase(_)) ||
      !names.exists(has)
    then
      None
    else
      checkColumnsExist(a, tableName, tableNames, names)
      if names.distinctBy(_.toLowerCase).size != names.size then
        throw StatusCode
          .SYNTAX_ERROR
          .newException(
            s"The appended rows have duplicate column names: ${names.mkString(", ")}",
            a.sourceLocation
          )
      Some(names.map(sqlColumn))
    end if

  end appendColumnsByName

  /** Fails for columns of the appended rows that the table doesn't have */
  private def checkColumnsExist(
      a: AppendTo,
      tableName: String,
      tableNames: Seq[String],
      names: List[String]
  )(using Context): Unit =
    val missing = names.filterNot(n => tableNames.exists(_.equalsIgnoreCase(n)))
    if missing.nonEmpty then
      val fix =
        if a.keyColumns.isEmpty then
          "rename the query's columns, or list the target columns as in " +
            s"append to ${a.targetName}(${tableNames.take(names.size).mkString(", ")})"
        else
          "rename or exclude the query's columns"
      throw StatusCode
        .COLUMN_NOT_FOUND
        .newException(
          s"Table ${tableName} has no column ${missing
              .map(n =>
                if isUnnamed(n) then
                  "(without a name)"
                else
                  n
              )
              .mkString(", ")} (columns: ${tableNames.mkString(
              ", "
            )}). `append to` matches columns by name: ${fix}",
          a.sourceLocation
        )

  end checkColumnsExist

  /**
    * The MERGE INTO statement of a merge (`append to t on keys when ...`): the incoming rows are
    * `__wv_new`, which `new.<c>` in the clauses refers to, and the table row keeps the table's name
    */
  private def mergeSQL(
      a: AppendTo,
      fullTableName: String,
      columns: List[String],
      sourceSQL: String
  )(using context: Context): String =
    val dbType = context.dbType
    if a.mergeClauses.exists(_.kind == MergeKind.Missing) &&
      !Set(DBType.DuckDB, DBType.PostgreSQL, DBType.SQLServer, DBType.BigQuery).contains(dbType)
    then
      throw StatusCode
        .NOT_IMPLEMENTED
        .newException(s"when missing is not supported on ${dbType}", a.sourceLocation)
    if dbType == DBType.Hive && a.mergeClauses.count(_.kind == MergeKind.Matched) > 2 then
      throw StatusCode
        .NOT_IMPLEMENTED
        .newException("Hive allows at most two when matched clauses", a.sourceLocation)
    MergePlan.checkAssignments(fullTableName, a.mergeClauses, columns)
    val gen                          = sqlGeneratorFor(dbType)
    val src                          = "__wv_new"
    val alias                        = "__wv_t"
    val keys                         = a.keyColumns.map(_.leafName)
    val source                       = a.child.relationType.fields.map(_.name.name)
    def print(e: Expression): String = gen.print(
      expandExpression(
        e.transformUpExpression {
          case d @ DotRef(q: Identifier, n, t, sp) if q.leafName == MergePlan.SourceAlias =>
            DotRef(UnquotedIdentifier(src, q.span), n, t, sp)
          case d @ DotRef(q: Identifier, n, t, sp) if q.leafName.equalsIgnoreCase(a.mergeAlias) =>
            DotRef(UnquotedIdentifier(alias, q.span), n, t, sp)
        },
        columns
      )
    )
    def assignments(a: List[UpdateAssignment]): String = a
      .map(x => s"${writtenColumn(x.target)} = ${print(x.expr)}")
      .mkString(", ")
    val clauses =
      a.mergeClauses
        .map { c =>
          val kind =
            c.kind match
              case MergeKind.Matched =>
                "matched"
              case MergeKind.Unmatched =>
                "not matched"
              case MergeKind.Missing =>
                "not matched by source"
          val cond   = c.condition.map(e => s" and ${print(e)}").getOrElse("")
          val action =
            c.action match
              case MergeAction.Delete =>
                "delete"
              case MergeAction.Update(x) =>
                s"update set ${assignments(x)}"
              case MergeAction.Insert(Nil) =>
                val cols = columns.filter(c =>
                  source.isEmpty || source.exists(_.equalsIgnoreCase(c))
                )
                val names = cols.map(sqlColumn)
                s"insert (${names.mkString(", ")}) values (${names
                    .map(c => s"${src}.${c}")
                    .mkString(", ")})"
              case MergeAction.Insert(x) =>
                s"insert (${x.map(e => writtenColumn(e.target)).mkString(", ")}) values (${x
                    .map(e => print(e.expr))
                    .mkString(", ")})"
          s"\nwhen ${kind}${cond} then ${action}"
        }
        .mkString
    val on = keys.map(sqlColumn).map(k => s"${alias}.${k} = ${src}.${k}").mkString(" and ")
    sql"""merge into ${sqlName(fullTableName)} as ${alias} using (
       |${sourceSQL}
       |) as ${src} on ${on}${clauses}"""

  end mergeSQL

  /** The name of a table that a statement writes to, which can be any text in backquotes */
  private def sqlName(name: String)(using context: Context): String = context.dbType.tableName(name)

  /** A column of a table or a query in SQL, in the dialect's quotes when it needs them */
  private def sqlColumn(name: String)(using context: Context): String =
    if NameExpr.isPlainName(name) && !NameExpr.isKeyword(name) then
      name
    else
      context.dbType.identifierQuote(name)

  /**
    * A column that a statement names to write to, quoted only when it is in the source: Snowflake
    * reads `type` as TYPE but "type" as another column
    */
  private def writtenColumn(name: NameExpr)(using context: Context): String =
    name match
      case _: BackQuotedIdentifier | _: DoubleQuotedIdentifier =>
        context.dbType.identifierQuote(name.leafName)
      case _ =>
        sqlName(name.fullName)

  /**
    * Records a build of a snapshot model: creates its table when missing, or merges the versions
    * the build ends and starts. Without `describe` (a dry run) it gives both statements, or only
    * the query's rows when its columns aren't known
    */
  private def snapshotSQL(s: SaveSnapshot, describe: Option[DescribeQuery])(using
      context: Context
  ): List[String] =
    if context.dbType != DBType.DuckDB && context.dbType != DBType.Wvlet then
      throw StatusCode
        .NOT_IMPLEMENTED
        .newException(
          s"model ${s.model}: materialized: 'snapshot' is not supported on ${context
              .dbType} yet. Build it on the wvlet engine or DuckDB"
        )
    def invalid(msg: String) = StatusCode
      .INVALID_MODEL_CONFIG
      .newException(s"model ${s.model}: ${msg}")
    val query = generateSQLFromRelation(s.child, addHeader = false).sql
    outputColumnNamesOf(s.child).orElse(describe.map(_(query))) match
      case None =>
        val note = s"The build compares these rows with the history in ${s.targetName}"
        List(s"${SqlComment.line(note)}\n${query}")
      case Some(columns) =>
        SnapshotModel.checkColumns(s.model, columns, s.key, s.config).foreach(e => throw invalid(e))
        val stored = describe.flatMap { d =>
          // Reading a missing table fails
          try
            Some(d(s"select * from ${sqlName(s.targetName)}"))
          catch
            case NonFatal(e) =>
              debug(s"${s.targetName} is not readable: ${e.getMessage}")
              None
        }
        stored
          .flatMap(SnapshotSQL.columnMismatch(s.targetName, columns, _))
          .foreach(e => throw invalid(e))
        val sql =
          if context.dbType == DBType.DuckDB then
            SnapshotSQL.duckdb(columns, s.key, s.config)
          else
            SnapshotSQL.engine(columns, s.key, s.config, "cast(now() as timestamp)")
        val source = s"(\n${query}\n) as q"
        // Each is one statement, so a failed first build leaves no table. Without `if not exists`, a
        // history that couldn't be read fails the build
        def create = s"create table ${sqlName(s.targetName)} as\n${sql.firstVersions(source)}"
        def merge  = sql.merge(source, sqlName(s.targetName))
        (describe, stored) match
          case (None, _) =>
            List(s"-- The first build\n${create}", s"-- Later builds\n${merge}")
          case (_, None) =>
            List(create)
          case _ =>
            List(merge)
    end match

  end snapshotSQL

  /**
    * SQL for appending into a table that does not exist yet. When a `table` shape declaration is in
    * scope, the table is created from the declared columns (so declared types win over the query's
    * inferred ones) and the rows are inserted into it; otherwise the append reduces to CREATE TABLE
    * AS with the query's shape
    */
  private def appendToNewTableSQL(
      a: AppendTo,
      fullTableName: String,
      declaredCols: List[ColumnDef],
      query: GeneratedSQL,
      describe: Option[DescribeQuery]
  )(using context: Context): List[String] =
    val baseSQL = query.sql
    if declaredCols.nonEmpty then
      unsupportedColumnFeature(declaredCols).foreach { feature =>
        throw columnFeatureNotSupported(feature, fullTableName, a.sourceLocation)
      }
      val gen       = sqlGeneratorFor(context.dbType)
      val createSQL = gen.print(
        CreateTable(
          // Prints a plain name as the insert does, without quotes on a keyword
          if fullTableName.split("\\.", -1).forall(NameExpr.isPlainName) then
            UnquotedIdentifier(fullTableName, a.span)
          else
            TableName.parse(fullTableName).toExpr
          ,
          ifNotExists = true,
          tableElems = declaredCols,
          span = a.span
        )
      )
      val columnNames =
        if a.columns.nonEmpty then
          a.columns.map(writtenColumn)
        else
          appendColumnsByName(
            a,
            fullTableName,
            declaredCols.map(_.columnName.leafName),
            a.child,
            baseSQL,
            describe
          ).getOrElse(Nil)
      val columnList =
        if columnNames.nonEmpty then
          s" (${columnNames.mkString(", ")})"
        else
          ""
      List(
        withHeader(createSQL, a.sourceLocation),
        withHeader(insertSQL(s"${sqlName(fullTableName)}${columnList}", query), a.sourceLocation)
      )
    else
      List(withHeader(s"create table ${sqlName(fullTableName)} as\n${baseSQL}", a.sourceLocation))
    end if

  end appendToNewTableSQL

  /**
    * The values of a constant for-loop iterable in iteration order: the elements of an array
    * expression, or of the array bound to a referenced val. None for any other expression
    */
  def loopArrayValues(iterable: Expression, depth: Int = 0)(using
      ctx: Context
  ): Option[List[Expression]] =
    iterable match
      case a: ArrayConstructor =>
        Some(a.values.map(v => ExpressionEvaluator.eval(v)))
      case i: Identifier if depth < 10 =>
        ctx.findTermSymbolByName(i.leafName).map(_.symbolInfo) match
          case Some(v: ValSymbolInfo) =>
            loopArrayValues(v.expr, depth + 1)
          case _ =>
            None
      case _ =>
        None

  /**
    * Bind a val to its expression, in which the vals before it are replaced by theirs. A runner
    * calls ValEvaluator.bind instead, which also computes the parts that could change
    *
    * @param evaluate
    *   Computes parts of the expression, before the name of the val is in scope: a query in the
    *   expression may have a column of that name. Returns the expression with their values, and
    *   [[ValSymbolInfo.evaluatedParts]]
    */
  def bindVal(v: ValDef, evaluate: Expression => (Expression, List[Option[Expression]]) = (_, Nil))(
      using ctx: Context
  ): Unit =
    val (rename, bind) = bindingRules(Set(v.name.name))
    val expr           = ExpressionEvaluator
      .eval(v.expr)
      .transformUpExpression(rename)
      .transformUpExpression(bind)
    if QueryLimits.growthByVals.isTooLarge(v.expr, expr) then
      throw valsTooLarge(s"val ${v.name.name} is", v)
    val (value, evaluatedParts) = evaluate(expr)
    v.symbol.symbolInfo = ValSymbolInfo(
      ctx.owner,
      v.symbol,
      v.name,
      value.dataType,
      value,
      ctx.compilationUnit,
      evaluatedParts = evaluatedParts
    )
    ctx.enter(v.symbol)

  private def valsTooLarge(what: String, at: LogicalPlan)(using Context): Throwable = StatusCode
    .INLINE_EXPANSION_LIMIT_EXCEEDED
    .newException(
      s"${what} too large: vals are repeated in it too many times",
      SourceLocator.locationOf(at)
    )

  /**
    * Create the context of one for-loop iteration: a child context where the loop variable is bound
    * to the given value like a val. Vals defined in the loop body enter this context too, so they
    * stay scoped to the iteration
    */
  def loopIterationContext(loop: ForLoop, value: Expression)(using ctx: Context): Context =
    val iterCtx = ctx.newContext(loop.symbol)
    val sym     = Symbol(ctx.global.newSymbolId, loop.span)
    sym.tree = loop
    sym.symbolInfo = ValSymbolInfo(
      iterCtx.owner,
      sym,
      loop.variable,
      value.dataType,
      value,
      ctx.compilationUnit
    )
    // Add rather than enter: the loop variable shadows a same-named outer val or loop variable
    iterCtx.scope.add(loop.variable, sym)
    iterCtx

  /**
    * Resolve an interpolated save target (``save to s`t_${name}` ``) with the values bound in the
    * context (e.g. for-loop variables)
    */
  def bindSaveTarget(save: Save)(using ctx: Context): Save = bindNames(save).asInstanceOf[Save]

  /**
    * Resolve the interpolated names of a statement that changes data: the target of a save, a
    * delete, an update, or a truncate, and every name of a DDL statement
    */
  def bindNames(statement: LogicalPlan)(using ctx: Context): LogicalPlan =
    val bind: PartialFunction[Expression, Expression] = { case b: BackquoteInterpolatedIdentifier =>
      // Not its prefix, which a val named s would replace
      val parts = b.parts.map(_.transformUpExpression(contextBindingRule(Set.empty)))
      PreprocessLocalExpr.EvalBackquoteInterpolation.transformExpression(b.copy(parts = parts), ctx)
    }
    def bound[E <: Expression](e: E): E = e.transformUpExpression(bind).asInstanceOf[E]
    // The value may be a name with a schema, whose parts are quoted one by one
    def boundName(e: Expression): Expression =
      (e, bound(e)) match
        case (_: BackquoteInterpolatedIdentifier, i: BackQuotedIdentifier) =>
          val parts = i.unquotedValue.split("\\.", -1).toList
          if parts.exists(_.isEmpty) then
            i
          else
            parts
              .map(p => BackQuotedIdentifier(p, DataType.UnknownType, i.span): NameExpr)
              .reduceLeft((a, b) => DotRef(a, b, DataType.UnknownType, i.span))
        case (_, other) =>
          other
    // A delete and an update name their table in what they read
    def boundTable(r: Relation): Relation = r
      .transform { case t: TableRef =>
        t.copy(name = boundName(t.name).asInstanceOf[QualifiedName])
      }
      .asInstanceOf[Relation]

    statement match
      case d: Delete =>
        val copied = d.copy(
          child = boundTable(d.child),
          target = boundName(d.target).asInstanceOf[TableOrFileName]
        )
        copied.copyMetadataFrom(d)
        copied
      case u: UpdateColumns =>
        val copied = u.copy(
          child = boundTable(u.child),
          target = boundName(u.target).asInstanceOf[TableOrFileName],
          assignments = u.assignments.map(bound)
        )
        copied.copyMetadataFrom(u)
        copied
      case u: Update =>
        u.transformChildExpressions {
          case e if e eq u.target =>
            boundName(e)
        }
      case a: AlterTable =>
        // The operations aren't expressions
        val operations = a
          .operations
          .map {
            case o: RenameTableOp =>
              o.copy(newName = boundName(o.newName).asInstanceOf[NameExpr])
            case o: RenameColumnOp =>
              o.copy(oldName = bound(o.oldName), newName = bound(o.newName))
            case o: AddColumnOp =>
              o.copy(column = bound(o.column))
            case o: DropColumnOp =>
              o.copy(column = bound(o.column))
            case o: AlterColumnSetDataTypeOp =>
              o.copy(column = bound(o.column))
            case o: AlterColumnDropNotNullOp =>
              o.copy(column = bound(o.column))
            case o: AlterColumnSetDefaultOp =>
              o.copy(column = bound(o.column))
            case o: AlterColumnDropDefaultOp =>
              o.copy(column = bound(o.column))
            case o: AlterColumnSetNotNullOp =>
              o.copy(column = bound(o.column))
            case other =>
              other
          }
        val copied = a.copy(
          table = boundName(a.table).asInstanceOf[NameExpr],
          operations = operations
        )
        copied.copyMetadataFrom(a)
        copied
      case d: DDL =>
        d.transformChildExpressions { case e =>
          boundName(e)
        }
      case other =>
        other
    end match

  end bindNames

  /** Whether a name that [[bindNames]] resolves is still unknown */
  def hasUnboundName(statement: LogicalPlan): Boolean =
    // Every field, as the children of a node leave out some, such as the last part of a name
    def isUnbound(x: Any): Boolean =
      x match
        case _: BackquoteInterpolatedIdentifier =>
          true
        case s: Iterable[?] =>
          s.exists(isUnbound)
        case p: Product =>
          p.productIterator.exists(isUnbound)
        case _ =>
          false
    statement match
      case u: Update =>
        isUnbound(u.target)
      case d: DDL =>
        d.productIterator.exists(isUnbound)
      case s: Show =>
        isUnbound(s.inExpr)
      case _ =>
        false

  /**
    * Fails for a statement that changes a hosted catalog, which only the wvlet engine writes: a SQL
    * engine may have another catalog of the same name
    */
  def checkTarget(statement: LogicalPlan)(using ctx: Context): Unit =
    val target =
      statement match
        case s: Save if s.isForTable =>
          Some(s.targetName)
        case t: Truncate if t.isForTable =>
          Some(t.targetName)
        case c: CreateTable =>
          Some(c.table.fullName)
        case d: DropTable =>
          Some(d.table.fullName)
        case a: AlterTable =>
          Some(a.table.fullName)
        case c: CreateSchema =>
          Some(c.schema.fullName)
        case d: DropSchema =>
          Some(d.schema.fullName)
        case _ =>
          None
    target
      .map(_.split("\\.").toList)
      .foreach {
        case catalog :: _ :: _ if ctx.connectorCatalog(catalog).exists(_.isHosted) =>
          throw StatusCode
            .NOT_IMPLEMENTED
            .newException(
              s"Only the wvlet engine writes to the catalog ${catalog}: switch to the profile's " +
                "wvlet connector first, as in use wvlet"
            )
        case _ =>
      }

  end checkTarget

  /**
    * The SQL statements of a save. Callers that run them pass `describe`, so that `append to` can
    * match the columns of queries that the compiler doesn't know by name
    */
  def generateSaveSQL(
      unboundSave: Save,
      context: Context,
      describe: Option[DescribeQuery] = None
  ): List[String] =
    given Context  = context
    val save       = bindSaveTarget(unboundSave)
    val statements = List.newBuilder[String]

    def changedColumns: Seq[String] = save.inputRelation.relationType.fields.map(_.name.name)

    // The rows that an update or a delete changes
    def whereOf(statement: String): String = SqlGenerator
      .rowCondition(save.inputRelation)(other =>
        throw StatusCode
          .SYNTAX_ERROR
          .newException(s"Unsupported ${statement} input: ${other.nodeName}", other.sourceLocation)
      )
      .map(c =>
        s"\nwhere ${sqlGeneratorFor(context.dbType).print(expandExpression(c, changedColumns))}"
      )
      .getOrElse("")
    checkTarget(save)
    save match
      case c: CreateTableAs =>
        val baseSQL = generateSQLFromRelation(c.inputRelation, addHeader = false)
        val ctasCmd =
          c.createMode match
            case CreateMode.Replace =>
              if context.dbType.supportCreateOrReplace then
                "create or replace table"
              else
                // For databases that don't support CREATE OR REPLACE, we need to drop first
                checkNotReadByItsReplacement(c.targetName, baseSQL.plan, c)
                statements +=
                  withHeader(
                    s"drop table if exists ${sqlName(boundTargetName(c.targetName))}",
                    c.sourceLocation
                  )
                "create table"
            case CreateMode.IfNotExists =>
              "create table if not exists"
            case CreateMode.NoOverwrite =>
              "create table"

        val comment = c
          .comment
          .flatMap(SqlGenerator.inlineTableCommentSQL(context.dbType, _))
          .map(" " + _)
          .getOrElse("")
        val properties = sqlGeneratorFor(context.dbType).printTableProperties(c.properties)
        val ctasSQL    = withHeader(
          s"${ctasCmd} ${sqlName(
              boundTargetName(c.targetName)
            )}${comment}${properties} as\n${baseSQL.sql}",
          c.sourceLocation
        )
        statements += ctasSQL
        c.comment
          .filter(_ => SqlGenerator.commentOnDBTypes.contains(context.dbType))
          .foreach { comment =>
            statements +=
              withHeader(
                SqlGenerator.commentOnTableSQL(
                  context.dbType,
                  sqlName(boundTargetName(c.targetName)),
                  comment
                ),
                c.sourceLocation
              )
          }
      case c: CreateView =>
        val baseSQL = generateSQLFromRelation(c.inputRelation, addHeader = false)
        val cmd     =
          if c.replace then
            "create or replace view"
          else
            "create view"
        statements +=
          withHeader(
            s"${cmd} ${sqlName(boundTargetName(c.targetName))} as\n${baseSQL.sql}",
            c.sourceLocation
          )
      case s: SaveTo if s.isForTable =>
        val baseSQL = generateSQLFromRelation(save.inputRelation, addHeader = false)
        // A binding-matched `table ... in <catalog>.<schema>` declaration redirects the save
        // target to its bound location; other names keep their written spelling
        val targetName        = boundTargetName(s.targetName)
        var needsTableCleanup = false
        val ctasCmd           =
          if s.ifNotExists then
            // `save to t if not exists`: seed once, no-op when the table exists
            "create table if not exists"
          else if context.dbType.supportCreateOrReplace then
            s"create or replace table"
          else
            needsTableCleanup = true
            "create table"
        val options =
          if s.saveOptions.nonEmpty && context.dbType.supportCreateTableWithOption then
            val gen = sqlGeneratorFor(context.dbType)
            if context.dbType == DBType.Hive then
              gen.printTableProperties(s.saveOptions.map(opt => opt.key -> opt.value))
            else
              s.saveOptions
                .map { opt =>
                  s"${sqlName(opt.key.fullName)}=${gen.print(opt.value)}"
                }
                .mkString(" with (", ", ", ")")
          else
            ""
        val ctasSQL = withHeader(
          s"${ctasCmd} ${sqlName(targetName)}${options} as\n${baseSQL.sql}",
          s.sourceLocation
        )

        if needsTableCleanup then
          checkNotReadByItsReplacement(s.targetName, baseSQL.plan, s)
          val dropSQL = s"drop table if exists ${sqlName(targetName)}"
          // TODO: May need to wrap drop-ctas in a transaction
          statements += withHeader(dropSQL, s.sourceLocation)

        statements += ctasSQL
      case s: SaveSnapshot =>
        statements ++= snapshotSQL(s, describe).map(withHeader(_, s.sourceLocation))
      case s: SaveTo if s.isForFile && context.dbType.supportSaveAsFile =>
        val baseSQL    = GenSQL.generateSQLFromRelation(save.inputRelation, addHeader = false)
        val targetPath = context.dataFilePath(s.targetName)
        RemoteAccess.checkWrite(targetPath)
        val copySQL = s"copy (${baseSQL.sql}) to ${context.dbType.stringLiteral(targetPath)}"
        val sql     =
          if s.saveOptions.isEmpty then
            copySQL
          else
            val g    = sqlGeneratorFor(context.dbType)
            val opts = s
              .saveOptions
              .map { opt =>
                s"${sqlName(opt.key.fullName)} ${g.print(opt.value)}"
              }
              .mkString("(", ", ", ")")
            s"${copySQL} ${opts}"
        statements += withHeader(sql, s.sourceLocation)
      case a: AppendTo if a.isForTable && a.isMerge =>
        val baseSQL          = GenSQL.generateSQLFromRelation(save.inputRelation, addHeader = false)
        val (targetTable, _) = writeTargetOf(a.targetName)(using context)
        context.catalog.getTable(targetTable) match
          case Some(t) =>
            statements +=
              withHeader(
                mergeSQL(a, targetTable.fullName, t.columns.map(_.name).toList, baseSQL.sql),
                a.sourceLocation
              )
          case None =>
            throw StatusCode
              .TABLE_NOT_FOUND
              .newException(
                s"Table ${targetTable
                    .fullName} is not found: a merge with when clauses needs the table",
                a.sourceLocation
              )
      case a: AppendTo if a.isForTable && a.keyColumns.nonEmpty =>
        // Keyed append (`append to t on k1, k2`): insert-or-update, lowered to MERGE INTO.
        // Rows whose keys match an existing row replace its non-key columns; the rest insert
        val baseSQL = GenSQL.generateSQLFromRelation(save.inputRelation, addHeader = false)
        val (targetTable, declaredCols) = writeTargetOf(a.targetName)(using context)
        val fullTableName               = targetTable.fullName
        context.catalog.getTable(targetTable) match
          case Some(t) =>
            val tableColumns              = t.columns.map(_.name).toList
            def columnOf(name: String)    = tableColumns.find(_.equalsIgnoreCase(name))
            val (keyColumns, unknownKeys) = a
              .keyColumns
              .map(_.leafName)
              .partition(columnOf(_).isDefined)
            val keys = keyColumns.flatMap(columnOf)
            if unknownKeys.nonEmpty then
              throw StatusCode
                .SYNTAX_ERROR
                .newException(
                  s"Key column(s) ${unknownKeys.mkString(
                      ", "
                    )} not found in table ${fullTableName}",
                  a.sourceLocation
                )
            // Columns that the rows don't have keep their values, or get their defaults
            val listed     = a.columns.map(_.leafName)
            val rowColumns = outputColumnNamesOf(save.inputRelation).filterNot(_ =>
              hasOpenAliases(save.inputRelation, context.dbType)
            )
            val allColumns =
              if listed.nonEmpty then
                listed.map(c => columnOf(c).getOrElse(c))
              else
                val names = rowColumns.orElse(describe.map(_(baseSQL.sql)))
                names.foreach(checkColumnsExist(a, t.fullName, tableColumns, _))
                names
                  .map(names => tableColumns.filter(c => names.exists(_.equalsIgnoreCase(c))))
                  .filter(columns => keys.forall(columns.contains))
                  .getOrElse(tableColumns)
            if listed.nonEmpty then
              val keysNotListed = keys.filterNot(allColumns.contains)
              if keysNotListed.nonEmpty then
                throw StatusCode
                  .SYNTAX_ERROR
                  .newException(
                    s"Key column(s) ${keysNotListed.mkString(", ")} not found in the column list " +
                      s"of append to ${a.targetName}",
                    a.sourceLocation
                  )
              rowColumns
                .filter(_.size != listed.size)
                .foreach { names =>
                  throw StatusCode
                    .SYNTAX_ERROR
                    .newException(
                      s"${listed.size} target columns are given but the appended rows have " +
                        s"${names.size}",
                      a.sourceLocation
                    )
                }
            // A column list names the columns of the rows by position
            val source =
              if listed.isEmpty || rowColumns.exists(_.corresponds(listed)(_.equalsIgnoreCase(_)))
              then
                "src"
              else if context.dbType == DBType.Hive then
                // A subquery's alias has no column names there
                throw StatusCode
                  .NOT_IMPLEMENTED
                  .newException(
                    "Hive can't rename the columns of appended rows. Give them the names of the " +
                      "listed columns in the query",
                    a.sourceLocation
                  )
              else
                s"src(${allColumns.map(sqlColumn).mkString(", ")})"
            val updateColumns = allColumns.filterNot(keys.contains)
            val onCond        = keys.map(sqlColumn).map(k => s"t.${k} = src.${k}").mkString(" and ")
            val updateSet = updateColumns.map(sqlColumn).map(c => s"${c} = src.${c}").mkString(", ")
            val insertCols  = allColumns.map(sqlColumn).mkString(", ")
            val insertVals  = allColumns.map(c => s"src.${sqlColumn(c)}").mkString(", ")
            val whenMatched =
              if updateColumns.isEmpty then
                ""
              else
                s"\nwhen matched then update set ${updateSet}"
            val mergeSQL =
              sql"""merge into ${sqlName(fullTableName)} as t using (
                 |${baseSQL.sql}
                 |) as ${source} on ${onCond}${whenMatched}
                 |when not matched then insert (${insertCols}) values (${insertVals})"""
            statements += withHeader(mergeSQL, a.sourceLocation)
          case None =>
            // No existing table: nothing to merge with, so the keyed append reduces to a create
            statements ++= appendToNewTableSQL(a, fullTableName, declaredCols, baseSQL, describe)
        end match
      case u: UpdateColumns =>
        val gen = sqlGeneratorFor(context.dbType)

        val setClause = u
          .assignments
          .map { a =>
            s"${writtenColumn(a.target)} = ${gen.print(expandExpression(a.expr, changedColumns))}"
          }
          .mkString(", ")
        val sql =
          s"update ${sqlName(boundTargetName(u.targetName))} set ${setClause}${whereOf("update")}"
        statements += withHeader(sql, u.sourceLocation)
      case a: AppendTo if a.isForTable =>
        val baseSQL = GenSQL.generateSQLFromRelation(save.inputRelation, addHeader = false)
        val (targetTable, declaredCols) = writeTargetOf(a.targetName)(using context)
        val fullTableName               = targetTable.fullName
        context.catalog.getTable(targetTable) match
          case Some(t) =>
            val columnList =
              if a.columns.nonEmpty then
                s" (${a.columns.map(writtenColumn).mkString(", ")})"
              else
                appendColumnsByName(
                  a,
                  t.fullName,
                  t.columns.map(_.name),
                  save.inputRelation,
                  baseSQL.sql,
                  describe
                ).map(cols => s" (${cols.mkString(", ")})").getOrElse("")
            statements +=
              withHeader(
                insertSQL(s"${sqlName(fullTableName)}${columnList}", baseSQL),
                save.sourceLocation
              )
          case None =>
            statements ++= appendToNewTableSQL(a, fullTableName, declaredCols, baseSQL, describe)
      case a: AppendTo if a.isForFile && context.dbType == DBType.DuckDB =>
        val baseSQL    = GenSQL.generateSQLFromRelation(save.inputRelation, addHeader = false)
        val targetPath = context.dataFilePath(a.targetName)
        RemoteAccess.checkWrite(targetPath)
        if SourceIO.existsFile(targetPath) then
          val sql =
            sql"""copy (
               |  (select * from ${context.dbType.stringLiteral(targetPath)})
               |  union all
               |  (${baseSQL.sql}
               |  )
               |)
               |to ${context.dbType.stringLiteral(targetPath)} (USE_TMP_FILE true)"""
          statements += withHeader(sql, a.sourceLocation)
        else
          // The check above doesn't see remote files, and a copy would replace them
          if RemoteAccess.isRemote(targetPath) then
            throw StatusCode
              .NOT_IMPLEMENTED
              .newException(
                "DuckDB can't append to a remote file. Use save to, or run it on the wvlet engine",
                a.sourceLocation
              )
          val sql = s"copy (${baseSQL.sql}) to ${context.dbType.stringLiteral(targetPath)}"
          statements += withHeader(sql, a.sourceLocation)
      case d: Delete =>
        val sql = s"delete from ${sqlName(boundTargetName(d.targetName))}${whereOf("delete")}"
        statements += withHeader(sql, d.sourceLocation)
      case i: InsertInto =>
        val baseSQL = generateSQLFromRelation(i.inputRelation, addHeader = false)
        val columns =
          if i.columns.isEmpty then
            ""
          else
            i.columns.map(writtenColumn).mkString(" (", ", ", ")")
        statements +=
          withHeader(
            insertSQL(s"${sqlName(boundTargetName(i.targetName))}${columns}", baseSQL),
            i.sourceLocation
          )
      case other =>
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(
            s"${other.nodeName} is not implemented yet for ${context.dbType}",
            other.sourceLocation(using context)
          )
    end match
    statements.result()

  end generateSaveSQL

  def generateExecute(expr: Expression)(using context: Context): String =
    val gen = sqlGeneratorFor(context.dbType)
    val sql = gen.print(expr)
    withHeader(sql, expr.sourceLocation)

  /**
    * The maximum depth of nested model expansions, used as a safety net against runaway expansion
    */
  private inline val maxModelExpansionDepth = 100

  /**
    * Expand referenced model queries by populating model arguments
    * @param relation
    * @param ctx
    * @return
    */
  def expand(relation: Relation, ctx: Context): Relation =
    QueryLimits.withinStack("expand models")(expandAndCheck(relation, ctx))

  /**
    * Bind the vals in an expression of a statement that changes a table with `columns`, and expand
    * the models in its subqueries. A name that is both a val and a column is refused: with
    * `val id = 5`, `where id = 5` would hold for every row
    */
  private def expandExpression(e: Expression, columns: Seq[String])(using
      ctx: Context
  ): Expression =
    val nonReferences = StructFields.nonReferences(e)
    e.traverseExpressions {
      case i: Identifier
          if !nonReferences.containsKey(i) && columns.exists(_.equalsIgnoreCase(i.leafName)) =>
        ctx
          .scope
          .lookupSymbol(Name.termName(i.leafName))
          .map(_.symbolInfo)
          .foreach {
            case _: ValSymbolInfo =>
              throw StatusCode
                .INVALID_ARGUMENT
                .newException(
                  s"'${i.leafName}' is the name of a val and of a column of the table to change. " +
                    "Rename the val",
                  SourceLocator.locationOf(i)
                )
            case _ =>
          }
    }
    expand(Filter(EmptyRelation(e.span), e, e.span), ctx) match
      case f: Filter =>
        f.filterExpr
      case _ =>
        e

  private def expandAndCheck(relation: Relation, ctx: Context): Relation =
    val expanded = expandRelation(relation, QueryLimits.growthByDefinitions)(using ctx)
    checkRawSQL(expanded)(using ctx)
    // Every scan that reaches a backend must have passed the access check
    AccessCheck.assertScansChecked(expanded)(using ctx)
    expanded

  // The SQL of `sql"..." in <connector>` is printed as it is, so it would run on any connector
  private def checkRawSQL(expanded: Relation)(using ctx: Context): Unit =
    ctx.pinnedModels match
      case PinnedModels.OnlyOf(connector) =>
        expanded.traverse {
          case r: RawSQL if r.connector.exists(_ != connector()) =>
            throw runsElsewhere("sql\"...\"", r.connector.get, connector(), r)
        }
      case _ =>

  private def runsElsewhere(part: String, pinned: String, running: String, at: Relation)(using
      Context
  ): Throwable = StatusCode
    .NOT_IMPLEMENTED
    .newException(
      s"${part} runs on ${pinned}, but this query runs on ${running}, which can't read its rows " +
        s"here. Run the query on ${pinned}, such as after `use connector ${pinned}`, or as " +
        s"`stage <name> in ${pinned}` in a flow",
      SourceLocator.locationOf(at)
    )

  /**
    * Expand model references in the given relation. The chain of enclosing contexts
    * (Context.outersIterator) works as the expansion stack: each model expansion pushes a new
    * Context owned by the model symbol, so nested expansions can detect cycles and resolve local
    * bindings in the right frame.
    */
  private def expandRelation(relation: Relation, growth: QueryLimits.Growth)(using
      ctx: Context
  ): Relation =
    // Substitute identifiers bound in the current context (vals, model args) and evaluate
    // backquote interpolations exactly once for this region. As ModelScan is a leaf plan,
    // unexpanded model bodies are not in the tree yet, while ModelScan.modelArgs are. This
    // resolves model arguments in the caller's context before they are bound in the callee.
    val expanded = expandAllModels(substituteContextBindings(relation), growth)
    // In SQL, a cast reads the value of a column, as in DuckDB
    if ctx.compilationUnit.isSQL then
      expanded
    else
      CsvTextCasts.rewrite(expanded)

  end expandRelation

  /** Inline the models that a relation reads, also in the subqueries of its expressions */
  private def expandAllModels(substituted: Relation, growth: QueryLimits.Growth)(using
      ctx: Context
  ): Relation =
    // transformOnce of expandModels doesn't visit the plans in expressions, so expand the models of
    // subqueries first, the innermost ones before those around them. Inlined bodies come later, and
    // have theirs expanded in a context of their own
    val subqueriesExpanded = substituted
      .mapSubqueries(expandModels(_, growth))
      .asInstanceOf[Relation]
    expandModels(subqueriesExpanded, growth)

  end expandAllModels

  /** Inline the models that a relation reads, other than in the subqueries of its expressions */
  private def expandModels(substituted: Relation, growth: QueryLimits.Growth)(using
      ctx: Context
  ): Relation =
    val repeated = repeatedModelScans(substituted)
    // Inline model scans. Each expansion enters a new Context via ctx.newContext(modelSymbol).
    // The expansion is top-down, so an aliased model reference (stg_orders as o) is seen before
    // its model scan is replaced, and runs once: inlined bodies are already fully expanded
    val inlined = substituted.transformOnce {
      case a @ AliasedRelation(m: ModelScan, _, _, _) =>
        // The user's alias replaces the model name as the qualifier, as for an aliased table.
        // A new node even when m stays, so that the scan isn't tried again as a bare reference
        a.copy(child = inlineModel(m, growth).getOrElse(m))
      case m: ModelScan if repeated.exists(_ eq m) =>
        // The model name is already taken in this join scope (from m join m): leave the
        // repeated body unnamed, as SQL rejects a duplicate alias
        inlineModel(m, growth).getOrElse(m)
      case m: ModelScan =>
        // Name the inlined body after the model, so that its columns can be qualified by the
        // model name (stg_orders.customer_id) like the columns of a table
        inlineModel(m, growth)
          .map(rel => AliasedRelation(rel, NameExpr.fromString(m.name.name, m.span), None, m.span))
          .getOrElse(m)
    }

    // Names in limit expressions are bound now, so fold them into literal limits. The walk rebuilds
    // expressions, so it's only made when there is one
    var hasLimit = false
    inlined.traverse { case _: UnresolvedLimit =>
      hasLimit = true
    }
    val folded =
      if hasLimit then
        inlined.transformUp { case l: UnresolvedLimit =>
          Limit(l.child, constantLimit(l), l.span)
        }
      else
        inlined
    folded.asInstanceOf[Relation]

  end expandModels

  /**
    * Unaliased model scans that must not be named after their model, because the name is already
    * used in the same join scope: by an earlier unaliased reference to the same model, or by a user
    * alias. A join scope is a Join and its nested Join children down to their legs; plans below a
    * leg, such as subqueries, start their own scopes.
    */
  private[compiler] def repeatedModelScans(plan: LogicalPlan): List[ModelScan] =
    val repeated = List.newBuilder[ModelScan]

    def legsOf(r: LogicalPlan): List[LogicalPlan] =
      r match
        case j: Join =>
          legsOf(j.left) ++ legsOf(j.right)
        case other =>
          List(other)

    def visit(p: LogicalPlan): Unit =
      p match
        case j: Join =>
          val legs = legsOf(j)
          // Names taken by user aliases, then by the model references named so far
          var used =
            legs
              .collect { case a: AliasedRelation =>
                a.alias.leafName
              }
              .toSet
          legs.foreach {
            case m: ModelScan =>
              val name = m.name.name
              if used.contains(name) then
                repeated += m
              else
                used += name
            case _ =>
          }
          legs.foreach(visit)
        case other =>
          other.children.foreach(visit)

    visit(plan)
    repeated.result()

  end repeatedModelScans

  private def connectorOf(model: Symbol): Option[String] =
    // Force a pending lazy completion so that the tree is the typed definition
    model.symbolInfo
    model.tree match
      case md: ModelDef =>
        md.connector.map(_.fullName)
      case _ =>
        None

  /** The context that names in the body of a model are looked up in */
  private def bodyContextOf(model: Symbol)(using ctx: Context): Context =
    connectorOf(model)
      .flatMap(ctx.connectorCatalog)
      .filter(_.site == CatalogSite.Connector)
      .fold(ctx)(ctx.withPinnedCatalog)

  /** Whether the scan of a pinned model stays, see [[PinnedModels]] */
  private def keepsPinned(m: ModelScan, model: Symbol)(using ctx: Context): Boolean =
    ctx.pinnedModels match
      case PinnedModels.Inlined =>
        false
      case PinnedModels.Kept(inlined) =>
        m.connector.exists(c => !inlined.contains(c))
      case PinnedModels.OnlyOf(connector) =>
        connectorOf(model)
          .filter(_ != connector())
          .foreach(c => throw runsElsewhere(s"model ${m.name.name}", c, connector(), m))
        false

  /** The typed body of the referenced model, or None when the model can't be inlined */
  private def inlineModel(m: ModelScan, growth: QueryLimits.Growth)(using
      ctx: Context
  ): Option[Relation] =
    ctx.findModelOf(m) match
      case Some(sym) if keepsPinned(m, sym) =>
        None
      case Some(sym) =>
        ctx
          .persistedModelOf(m)
          .orElse(ctx.global.builtModelOf(m, sym, ctx.pinnedModels.target))
          .orElse {
            if growth.isTooLargeWithCopyOf(sym, sym.tree) then
              throw StatusCode
                .MODEL_EXPANSION_LIMIT_EXCEEDED
                .newException(
                  s"Model ${m
                      .name
                      .name} makes the query too large: models are repeated in it too many times",
                  SourceLocator.locationOf(m)
                )
            expandModelScan(m, sym, growth) match
              case same if same eq m =>
                // Not a model definition: leave the scan as is
                None
              case rel =>
                // Finally resolve types again. A parameter that stands for a model (from tbl) names
                // the model only now, so expand the models it reads
                val typed   = Typer.resolveRelation(rel)(using bodyContextOf(sym))
                var hasScan = false
                typed.traverse { case _: ModelScan =>
                  hasScan = true
                }
                val body =
                  if hasScan then
                    growth.withLateBody(m, sym, activeModels.size)(expandAllModels(typed, growth))
                  else
                    typed
                Some(
                  sym.tree match
                    case d: ModelDef if ModelBuildSpec.isMaterialized(d) =>
                      CsvTextCasts.ofMaterialized(CsvTextCasts.rewrite(body), d.name.name)
                    case _ if ctx.compilationUnit.isSQL =>
                      CsvTextCasts.rewrite(body)
                    case _ =>
                      body
                )
          }
      case None =>
        warn(s"unknown model: ${m.name}")
        None
    end match

  end inlineModel

  /**
    * The query of a model with the arguments of the scan, which reads the relations of `persisted`
    * in place of the models that have one. None when the model can't be inlined. Models pinned to a
    * connector are inlined too
    */
  def expandReading(scan: ModelScan, persisted: ModelScan => Option[Relation])(using
      ctx: Context
  ): Option[Relation] =
    QueryLimits.withinStack("expand models") {
      // The arguments may name vals
      substituteContextBindings(scan) match
        case s: ModelScan =>
          inlineModel(s, QueryLimits.growthByDefinitions)(using
            ctx.withPinnedModels(PinnedModels.Inlined).copy(persistedModelOf = persisted)
          )
        case _ =>
          None
    }

  /**
    * Evaluate the row count of a `limit` whose names are already bound: integer literals combined
    * with + - * / %. Throws INVALID_ARGUMENT for any other expression or a negative count
    */
  private def constantLimit(l: UnresolvedLimit)(using ctx: Context): LongLiteral =
    def fail(reason: String): Nothing =
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"limit requires a constant non-negative integer, but ${reason}",
          SourceLocator.locationOf(l)
        )

    def eval(e: Expression): Long =
      e match
        case n: LongLiteral =>
          n.value
        case p: ParenthesizedExpression =>
          eval(p.child)
        // A def parameter is substituted with the call's argument as written
        case a: FunctionArg =>
          eval(a.value)
        case t: TypedExpression =>
          eval(t.child)
        // A def declared as an integer casts its body
        case c: Cast
            if Set[DataType](DataType.IntType, DataType.LongType, DataType.ShortType).contains(
              c.castType
            ) =>
          eval(c.child)
        case u: ArithmeticUnaryExpr =>
          u.sign match
            case Sign.Negative =>
              -eval(u.child)
            case _ =>
              eval(u.child)
        case b: ArithmeticBinaryExpr =>
          val left  = eval(b.left)
          val right = eval(b.right)
          try
            b.exprType match
              case BinaryExprType.Add =>
                Math.addExact(left, right)
              case BinaryExprType.Subtract =>
                Math.subtractExact(left, right)
              case BinaryExprType.Multiply =>
                Math.multiplyExact(left, right)
              case BinaryExprType.Modulus | BinaryExprType.Divide if right == 0 =>
                fail(s"${b.pp} divides by zero")
              case BinaryExprType.Modulus =>
                left % right
              // Engines disagree on integer division, so only fold a division without remainder
              case BinaryExprType.Divide if left % right == 0 =>
                left / right
              case _ =>
                fail(s"${b.pp} is not an integer")
          catch
            case _: ArithmeticException =>
              fail(s"${b.pp} overflows a 64-bit integer")
        case i: Identifier =>
          fail(s"'${i.leafName}' is not a val, model argument, or def parameter bound to one")
        case other =>
          fail(s"got ${other.pp}")

    val n = eval(l.limit)
    if n < 0 then
      fail(s"got ${n}")
    LongLiteral(n, n.toString, l.limit.span)
  end constantLimit

  /**
    * The expression rewrite behind context binding: identifiers bound to val symbols (vals, model
    * arguments, loop variables) become their bound expressions, and backquote interpolations are
    * evaluated. Identifiers named in excludedNames are left as is
    */
  private def contextBindingRule(excludedNames: Set[String])(using
      ctx: Context
  ): PartialFunction[Expression, Expression] =
    case b: BackquoteInterpolatedIdentifier =>
      PreprocessLocalExpr.EvalBackquoteInterpolation.transformExpression(b, ctx)
    // Field access on a bound struct (e.g. a for-loop row p.<column>): the qualifier has already
    // been replaced by the struct, so read the field value
    case d @ DotRef(s: StructValue, name, _, _) =>
      s.fields.find(_.name == name.leafName).map(_.value).getOrElse(d)
    // Don't replace identifiers that are table references in qualified names
    case i: Identifier if !excludedNames.contains(i.leafName) =>
      ctx.scope.lookupSymbol(Name.termName(i.leafName)).map(_.symbolInfo) match
        case Some(b: ValSymbolInfo) =>
          // Replace to the bounded expression
          b.expr
        case _ =>
          i

  /** Whether a sort or grouping key is written as a bare integer or name */
  private def isPosition(key: Expression): Boolean =
    key match
      case _: LongLiteral | _: Identifier =>
        true
      case _ =>
        false

  @scala.annotation.tailrec
  private def isIntegerLiteral(e: Expression): Boolean =
    e match
      case _: LongLiteral =>
        true
      case p: ParenthesizedExpression =>
        isIntegerLiteral(p.child)
      case a: ArithmeticUnaryExpr =>
        isIntegerLiteral(a.child)
      case t: TypedExpression =>
        isIntegerLiteral(t.child)
      case _ =>
        false

  /**
    * Two rules to apply in order: the first gives the names that aren't references a node of their
    * own, and the second replaces the names bound in the context, other than excludedNames, by
    * their values
    */
  private def bindingRules(excludedNames: Set[String])(using
      ctx: Context
  ): (PartialFunction[Expression, Expression], PartialFunction[Expression, Expression]) =
    val names = StructFields.Names {
      case i if excludedNames.contains(i.leafName) =>
        None
      case i =>
        ctx
          .scope
          .lookupSymbol(Name.termName(i.leafName))
          .map(_.symbolInfo)
          .collect { case v: ValSymbolInfo =>
            v.expr
          }
    }
    val bind = contextBindingRule(excludedNames)
    names.rename -> {
      case e: Expression if !names.contains(e) && bind.isDefinedAt(e) =>
        bind(e)
    }

  /**
    * A model parameter can't be named like a column of the input it is read over: a name in the
    * body would be both. Over an input of unknown schema (`sql"..."`, a table missing from the
    * catalog) the name is the parameter
    */
  private def checkParameterColumns(r: Relation)(using ctx: Context): Unit =
    def isParameter(name: String): Boolean = ctx
      .scope
      .lookupSymbol(Name.termName(name))
      .map(_.symbolInfo)
      .exists {
        case v: ValSymbolInfo =>
          v.isModelArgument && !v.dataType.isInstanceOf[wvlet.lang.model.RelationType]
        case _ =>
          false
      }
    // An aggregate after group by reads the grouped rows' columns, not only the keys
    def columnsOf(c: Relation): Seq[String] =
      c match
        case g: GroupBy =>
          g.relationType.fields.map(_.name.name) ++ columnsOf(g.child)
        case _ =>
          c.relationType.fields.map(_.name.name)
    def check(plan: Relation): Unit = plan.traverse { case p: Relation =>
      val columns =
        p.children
          .collect { case c: Relation =>
            columnsOf(c)
          }
          .flatten
          .toSet
      def walk(e: Any, hidden: Set[String]): Unit =
        e match
          case i: Identifier =>
            val name = i.leafName
            if columns.contains(name) && !hidden.contains(name) && isParameter(name) then
              throw StatusCode
                .INVALID_ARGUMENT
                .newException(
                  s"Model parameter '${name}' is also the name of a column of its input. Rename the parameter, e.g. to '${name}_arg'",
                  SourceLocator.locationOf(i)
                )
          case d: DotRef =>
            walk(d.qualifier, hidden)
          case l: LambdaExpr =>
            walk(l.body, hidden ++ l.args.map(_.leafName))
          case _: Relation =>
          // traverse reaches the plans in expressions
          case e: Expression =>
            e.productIterator.foreach(walk(_, hidden))
          case o: Option[?] =>
            o.foreach(walk(_, hidden))
          case s: Iterable[?] =>
            s.foreach(walk(_, hidden))
          case _ =>
      if columns.nonEmpty then
        p.childExpressions.foreach(walk(_, Set.empty))
    }
    check(r)
  end checkParameterColumns

  /**
    * Replace identifiers bound to val symbols in the current context with their expressions, and
    * evaluate backquote interpolations
    */
  private def substituteContextBindings(r: Relation)(using ctx: Context): Relation =
    checkParameterColumns(r)
    // First, collect all table val identifiers that appear as qualifiers in DotRef expressions
    // These should not be replaced with their literal values
    val tableRefQualifiers = scala.collection.mutable.Set.empty[String]

    // A name would be replaced by the value of a val, which can't be a name, and what refers to it
    // would be the val
    def checkName(n: NameExpr): Unit =
      n match
        case i: Identifier if !tableRefQualifiers.contains(i.leafName) =>
          ctx
            .scope
            .lookupSymbol(Name.termName(i.leafName))
            .map(_.symbolInfo)
            .foreach {
              case v: ValSymbolInfo if !v.expr.isInstanceOf[NameExpr] =>
                throw StatusCode
                  .INVALID_ARGUMENT
                  .newException(
                    s"Column name '${i
                        .leafName}' is also the name of a val or a model parameter. Use another name for one of them",
                    SourceLocator.locationOf(n)
                  )
              case _ =>
            }
        case _ =>

    val givenNames = List.newBuilder[NameExpr]
    // As a traversal: this one also visits the expressions of nested subqueries
    r.transformUpExpressions {
      case s: SingleColumn =>
        givenNames += s.nameExpr
        s
      case g: UnresolvedGroupingKey =>
        givenNames += g.name
        g
      case a: Alias =>
        givenNames += a.nameExpr
        a
      case d: DotRef =>
        d.qualifier match
          case i: Identifier =>
            val nme       = Name.termName(i.leafName)
            val symbolOpt = ctx.scope.lookupSymbol(nme).orElse(lookupType(nme, ctx))
            symbolOpt.foreach { s =>
              s.symbolInfo match
                case v: ValSymbolInfo =>
                  // Check if this is a table val by checking the symbol's tree (ValDef) or type
                  val isTableVal =
                    s.tree match
                      case vd: ValDef if vd.dataType.isInstanceOf[DataType.SchemaType] =>
                        true
                      case _ =>
                        v.tpe.isInstanceOf[DataType.SchemaType]
                  if isTableVal then
                    tableRefQualifiers += i.leafName
                case _ =>
            }
          case _ =>
        d
    }

    r.traverse { case a: AliasedRelation =>
      givenNames += a.alias
    }
    givenNames.result().foreach(checkName)

    val (rename, bind) = bindingRules(tableRefQualifiers.toSet)
    // SQL reads an integer key as a position. In Wvlet, only a key written as a bare integer or val
    // is one
    val isSQL                                         = ctx.compilationUnit.isSQL
    def valueKey(key: Expression): Option[Expression] = Option
      .when(!isSQL && !isPosition(key))(key.transformUpExpression(bind))
      .filter(isIntegerLiteral)
      .map(k => Cast(k, DataType.LongType, false, k.span))
    val computedKey: PartialFunction[Expression, Expression] =
      case s: SortItem =>
        valueKey(s.sortKey).fold(s)(k => s.copy(sortKey = k))
      case g: UnresolvedGroupingKey if g.name.isEmpty =>
        valueKey(g.child).fold(g)(k => g.copy(child = k))
    val constantKey: PartialFunction[Expression, Expression] =
      case g: UnresolvedGroupingKey if !g.name.isEmpty && isIntegerLiteral(g.child) =>
        g.copy(child = Cast(g.child, DataType.LongType, false, g.child.span))
    val renamed = evaluatedTableVals(r)
      .transformUpExpressions(rename)
      .transformUpExpressions(computedKey)
    val bound = renamed.transformUpExpressions(bind)
    if QueryLimits.growthByVals.isTooLarge(renamed, bound) then
      throw valsTooLarge("The query is", r)
    bound.transformUpExpressions(constantKey).asInstanceOf[Relation]
  end substituteContextBindings

  /**
    * A read of a table val holds a copy of its rows, made when the query was typed. Replace the
    * rows by the evaluated ones
    */
  private def evaluatedTableVals(r: Relation)(using ctx: Context): Relation = r
    .transformUp { case v: Values =>
      v.schema match
        case s: DataType.SchemaType =>
          ctx.scope.lookupSymbol(Name.termName(s.typeName.name)).map(_.symbolInfo) match
            case Some(info: ValSymbolInfo) if info.isEvaluated && info.expr.span == v.span =>
              info.expr match
                case rows: ArrayConstructor =>
                  v.copy(rows = rows.values)
                case _ =>
                  v
            case _ =>
              v
        case _ =>
          v
    }
    .asInstanceOf[Relation]

  /**
    * The nearest context that isn't of a model's body: that of the query, where vals and for-loop
    * variables are bound, but no parameters of models
    */
  private def contextOutsideModels(using ctx: Context): Context = ctx
    .outersIterator
    .find(!_.owner.isModelDef)
    .getOrElse(ctx)

  /**
    * The models whose bodies are being expanded, in the order they were entered. Only
    * expandModelScan pushes model-owned contexts, so this reflects the current expansion stack
    */
  private def activeModels(using ctx: Context): List[Symbol] =
    ctx.outersIterator.map(_.owner).filter(_.isModelDef).toList.reverse

  /**
    * The value of each parameter of a model: the argument, or the default of the parameter. The
    * names in the arguments were bound where the model is read
    */
  private def argumentsOf(m: ModelScan, md: ModelDef)(using
      ctx: Context
  ): List[(TermName, Expression)] =
    def fail(message: String): Nothing =
      throw StatusCode.INVALID_ARGUMENT.newException(message, SourceLocator.locationOf(m))

    val modelName = m.name.name
    if m.modelArgs.size > md.params.size then
      fail(
        s"Model ${modelName} takes ${md.params.size} arguments, but ${m.modelArgs.size} were given"
      )
    val passed = m
      .modelArgs
      .zipWithIndex
      .map((arg, index) => arg.name.getOrElse(md.params(index).name).name -> arg.value)
    passed.foreach { (name, _) =>
      if !md.params.exists(_.name.name == name) then
        fail(s"Model ${modelName} has no parameter '${name}'")
      if passed.count(_._1 == name) > 1 then
        fail(s"The parameter '${name}' of model ${modelName} is given twice")
    }
    val arguments                            = passed.toMap
    def defaultOf(e: Expression): Expression =
      val (rename, bind) = bindingRules(Set.empty)(using contextOutsideModels)
      e.transformUpExpression(rename).transformUpExpression(bind)
    md.params
      .map { p =>
        p.name ->
          arguments
            .get(p.name.name)
            .orElse(p.defaultValue.map(defaultOf))
            .getOrElse(
              fail(s"Missing argument for parameter '${p.name.name}' of model ${modelName}")
            )
      }
  end argumentsOf

  /**
    * Inline the body of the model referenced by the given ModelScan, binding the model arguments in
    * a new child context
    */
  private def expandModelScan(m: ModelScan, sym: Symbol, growth: QueryLimits.Growth)(using
      ctx: Context
  ): Relation =
    val modelName = m.name.name
    val active    = activeModels
    growth
      .cycleTo(m, sym, active)
      .foreach { path =>
        throw StatusCode
          .RECURSIVE_MODEL_REFERENCE
          .newException(
            s"Recursive model reference detected: ${(path :+ modelName).mkString(" -> ")}",
            SourceLocator.locationOf(m)
          )
      }
    if active.size >= maxModelExpansionDepth then
      // A safety net distinct from RECURSIVE_MODEL_REFERENCE: the check above already catches
      // every cycle, so this only fires for a legitimately deep chain of distinct models
      throw StatusCode
        .MODEL_EXPANSION_LIMIT_EXCEEDED
        .newException(
          s"Model expansion for ${modelName} exceeded the maximum depth ${maxModelExpansionDepth}",
          SourceLocator.locationOf(m)
        )

    // Force a pending lazy completion so that sym.tree is the typed model definition, with
    // nested model references already resolved to concrete ModelScans
    sym.symbolInfo
    sym.tree match
      case md: ModelDef =>
        // The body reads its own parameters and what is bound around the models, but not the
        // parameters of the models that read it. The outer contexts stay, as the expansion stack
        val newCtx = bodyContextOf(sym)
          .newContext(sym)
          .copy(scope = contextOutsideModels.scope.newChildScope)
        argumentsOf(m, md).foreach { (argName, argValue) =>
          // Register function arguments to the model's context scope
          val argSym = Symbol(ctx.global.newSymbolId, argValue.span)
          argSym.symbolInfo = ValSymbolInfo(
            newCtx.owner,
            symbol = argSym,
            name = argName,
            tpe = argValue.dataType,
            expr = argValue,
            compilationUnit = ctx.compilationUnit,
            isModelArgument = true
          )
          newCtx.scope.add(argName, argSym)
        }

        // TODO: How to propagate comments in the model Query body?
        expandRelation(md.child.body, growth)(using newCtx)
      case other =>
        warn(s"Unknown model tree for ${m.name}: ${other}")
        m
    end match
  end expandModelScan

  private def lookupType(name: Name, ctx: Context): Option[Symbol] = ctx
    .scope
    .lookupSymbol(name)
    .orElse(ctx.global.symbolIndex.findFirstAnywhere(name).map(_.symbol))

end GenSQL
