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
package wvlet.lang.compiler.analyzer

import wvlet.lang.access.AccessNeeds
import wvlet.lang.access.AccessControl
import wvlet.lang.access.Grant
import wvlet.lang.access.Grantee
import wvlet.lang.access.Privilege
import wvlet.lang.access.SecurableObject
import wvlet.lang.api.Span
import wvlet.lang.api.StatusCode
import wvlet.lang.api.UrlRedaction
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.Catalog
import wvlet.lang.catalog.Catalog.TableName
import wvlet.lang.compiler.CatalogSite
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.Name
import wvlet.lang.compiler.Phase
import wvlet.lang.compiler.Symbol
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.compiler.remote.RemoteAccess
import wvlet.lang.model.DataType
import wvlet.lang.model.RelationType
import wvlet.lang.model.SyntaxTreeNode
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.*

import scala.collection.mutable

/**
  * Checks every (object, privilege) a statement touches against the principal's grants, after name
  * resolution and before code generation, so every backend gets the same check. It runs only when
  * an access policy is configured (see [[wvlet.lang.access.AccessControl.allowAll]]).
  *
  *   - Statements that run (queries, saves, DDL, commands) are checked strictly: the first denial
  *     fails the statement with PERMISSION_DENIED.
  *   - Definitions (models, flows, functions) are checked when a statement uses them, with the
  *     caller's grants: a model reference checks the model's body.
  *   - Tables the check allowed are recorded, and [[assertScansChecked]] verifies that every scan
  *     reaching a backend was among them.
  */
object AccessCheck extends Phase("access-check"):

  override protected def init(units: List[CompilationUnit], context: Context): Unit =
    val g = context.global
    if g.isAccessControlled then
      g.accessControl.refresh()
      g.clearCheckedTables()
      // Also the units compiled before, whose definitions this one may use
      g.updateRawSQLUses((g.getAllCompilationUnits ++ units).filterNot(_.isPreset))

  override def run(unit: CompilationUnit, context: Context): CompilationUnit =
    val g = context.global
    if unit.isPreset then
      unit
    else if !g.isAccessControlled then
      // Wvlet's grants live in the access policy; without one there is nothing to change or list
      unit
        .resolvedPlan
        .traverse { case _: PrivilegeCommand | _: ShowGrants =>
          throw AccessControl.noPolicyError
        }
      unit
    else
      given Context = context
      if !g.checksStagesOnly then
        val checker = Checker()
        checker.checkRawSQL(unit.unresolvedPlan)
        checker.checkStatements(unit.resolvedPlan)
      unit.resolvedPlan = rewriteGrants(unit.resolvedPlan)
      if !g.isAdmin then
        unit.resolvedPlan = rewriteShows(unit.resolvedPlan)
      unit

  end run

  /**
    * Check a statement that was typed again as it runs. Its tables have names that the check of the
    * script didn't see, as their database was unknown then. A no-op without a policy
    */
  def checkAtRun(statement: LogicalPlan)(using ctx: Context): Unit =
    if ctx.global.isAccessControlled then
      Checker().checkStatements(statement)

  /**
    * Check the names that a statement changes, once its interpolated ones are known. A no-op
    * without a policy
    */
  def checkNamesAtRun(statement: LogicalPlan)(using ctx: Context): Unit =
    if ctx.global.isAccessControlled then
      Checker().checkNames(statement)

  /**
    * The database that the in-process engine looks a name without one up in, after `use database`
    */
  private def engineDatabase(using ctx: Context): Option[String] =
    if ctx.catalog.dbType == DBType.Wvlet then
      ctx.catalog.currentDatabase
    else
      None

  /** The catalog of a database that a client imported on the in-process engine */
  private def databaseCatalog(name: String)(using ctx: Context): Option[Catalog] = ctx
    .connectorCatalog(name)
    .filter(_ => ctx.isEngineDatabase(name))
    .map(_.catalog)
    .orElse {
      if ctx.catalog.dbType == DBType.Wvlet then
        ctx.catalog.database(name)
      else
        None
    }

  // The catalog to look for the target of a write in. A hidden database is one that the compiler can't
  // look into, like one that doesn't exist, so that no error tells them apart
  private def visibleDatabase(name: String)(using ctx: Context): Option[Catalog] =
    if isVisibleCatalog(name) then
      databaseCatalog(name)
    else
      None

  private def isVisibleCatalog(name: String)(using ctx: Context): Boolean = ctx
    .global
    .accessControl
    .isVisible(ctx.global.principal, SecurableObject.catalog(name))

  private def isDatabase(name: String)(using ctx: Context): Boolean =
    databaseCatalog(name).isDefined

  /**
    * Whether `database.table` is in a database that the principal must not learn of. Not so with a
    * grant on the table, or one to create it, which work without a grant on the whole database
    */
  def isHiddenTable(database: String, table: String)(using ctx: Context): Boolean =
    val g                                                = ctx.global
    def has(obj: SecurableObject, p: Privilege): Boolean = g
      .accessControl
      .check(g.principal, obj, p)
    isDatabase(database) && visibleDatabase(database).isEmpty &&
    !has(SecurableObject.schema(database, "main"), Privilege.create) &&
    !Privilege.values.exists(has(SecurableObject.table(database, "main", table), _))

  /** Whether the engine takes `schema` for `information_schema` */
  def isInformationSchema(schema: String): Boolean = schema.toLowerCase == "information_schema"

  /**
    * The database, the schema, and the table that the in-process engine reads for a name without a
    * catalog, when they aren't the connector's own
    */
  private def inEngineDatabase(parts: List[String], bareSchema: String = "main")(using
      ctx: Context
  ): Option[(String, String, String)] =
    parts match
      case c :: t :: Nil if engineDatabase.isDefined && ctx.isActiveWvlet(c) =>
        // The connector's name leads to its own tables on any database
        Some((ctx.catalog.catalogName, ctx.connectorCatalog(c).get.defaultSchema, t))
      case d :: t :: Nil if isDatabase(d) =>
        Some((d, "main", t))
      case s :: t :: Nil =>
        engineDatabase.map((_, s, t))
      case t :: Nil =>
        engineDatabase.map((_, bareSchema, t))
      case _ =>
        None

  // The in-process engine has one `information_schema`, which lists the tables of all its databases
  // whatever database is written before it
  private def isSharedSchema(parts: List[String])(using ctx: Context): Boolean =
    parts match
      case c :: s :: _ :: Nil =>
        isInformationSchema(s) && isDatabase(c)
      case s :: _ :: Nil =>
        isInformationSchema(s) && engineDatabase.isDefined
      case _ =>
        false

  // The views of it that the engine has, which leave out what the principal may not see
  private val listingViews = Set("schemata", "tables", "columns")

  /** Whether grants limit what the principal may see */
  def isRestricted(using ctx: Context): Boolean =
    val g = ctx.global
    // Hand-built plans may run in Context.NoContext, which has no global context
    g != null && g.isAccessControlled && !g.isAdmin

  /**
    * Which tables of the in-process engine, by their names in its `information_schema`, its views
    * list for the principal: those that `show tables` lists, and in `columns` those that it may
    * read. None: all of them
    *
    * @param engineCatalog
    *   the catalog of the engine that runs the query, which may not be the active one, and the
    *   schema of its names without one. Nothing is listed for an engine that has none
    */
  def listedTables(view: String, engineCatalog: Option[(Catalog, String)])(using
      ctx: Context
  ): Option[String => Boolean] =
    val g = ctx.global
    if !isRestricted then
      None
    else
      val shown = mutable.Map.empty[(String, String), Set[String]]
      val owner = engineCatalog.map((c, _) => g.visibleCatalog(c))
      Some { name =>
        val (database, schema, table) =
          name.split("\\.", -1).toList match
            case t :: Nil =>
              (None, engineCatalog.fold("main")(_._2), t)
            case s :: t :: Nil =>
              (None, s, t)
            case d :: rest =>
              (Some(d), rest.init.mkString("."), rest.last)
        val catalog =
          database match
            case Some(d) =>
              owner.filter(_ => isVisibleCatalog(d)).flatMap(_.database(d))
            case None =>
              owner
        catalog.exists { c =>
          val obj = SecurableObject.table(database.getOrElse(c.catalogName), schema, table)
          !isStatementTable(table) &&
          shown
            .getOrElseUpdate(
              (c.catalogName, schema),
              if c.schemaExists(schema) then
                c.listTableNames(schema).map(_.toLowerCase).toSet
              else
                Set.empty
            )
            .contains(table.toLowerCase) &&
          (view.toLowerCase != "columns" || g.accessControl.check(g.principal, obj, Privilege.read))
        }
      }
    end if

  end listedTables

  /** The table a resolved scan reads, qualified with the context's catalog and schema */
  def qualify(name: TableName)(using ctx: Context): SecurableObject =
    val parts = name.qName
    parts match
      case _ if ctx.catalog.dbType == DBType.Wvlet && isSharedSchema(parts) =>
        SecurableObject.table(ctx.catalog.catalogName, "information_schema", name.name)
      case c :: s :: t :: Nil =>
        SecurableObject.table(c, s, t)
      case _ if inEngineDatabase(parts).isDefined =>
        val (d, s, t) = inEngineDatabase(parts).get
        SecurableObject.table(d, s, t)
      case s :: t :: Nil =>
        SecurableObject.table(ctx.catalog.catalogName, s, t)
      case _ =>
        SecurableObject.table(ctx.catalog.catalogName, ctx.connectionSchema, name.name)

  /**
    * Verify that every table scan in a relation about to run (after model expansion and the
    * federation split) was checked. A scan the check never saw is denied when the principal lacks
    * `read`, and is an internal error otherwise: the check missed a path. For admins, who pass
    * every check, a miss is only logged
    */
  def assertScansChecked(relation: Relation)(using ctx: Context): Unit =
    val g = ctx.global
    // Hand-built plans may expand in Context.NoContext, which has no global context
    if g != null && g.isAccessControlled then
      def verify(name: TableName, span: Span): Unit =
        if !g.isCheckedTable(name) then
          val obj = qualify(name)
          if !g.accessControl.check(g.principal, obj, Privilege.read) then
            g.accessAudit.decided(g.principal, obj, Privilege.read, false)
            throw denied(obj, Privilege.read, span)
          else if g.isAdmin then
            warn(s"The access check did not see the scan of ${obj}")
          else
            throw StatusCode
              .INTERNAL_ERROR
              .newException(
                s"The access check did not see the scan of ${obj}",
                ctx.sourceLocationAt(span)
              )
      def visit(n: SyntaxTreeNode, named: NamedQueries): Unit =
        n match
          case w: WithQuery =>
            named.visit(w)(visit)
          case s: TableScan =>
            verify(s.name, s.span)
          case r: TableRef if r.name.nameParts.size <= 3 =>
            if !named.has(r.name) then
              verify(tableNameOf(r.name), r.span)
          case _ =>
            RawSQLUse.foreachChild(n)(visit(_, named))
      visit(relation, NamedQueries())

  end assertScansChecked

  /**
    * Check a stage of a flow run before it runs, as the context's principal: `usage` on the
    * connection it runs in, and for raw SQL in the stage or in a definition it uses, its body
    * strictly (reads, `wait until` sensors, saves), then `run_job`. Names of the flow's stages read
    * its own run tables. A no-op without a policy
    *
    * @param routes
    *   The conditions of other stages that route their rows to this one, whose query applies them
    * @param targetExists
    *   Whether the table that a save of the stage names exists now on the engine that runs it. The
    *   catalogs that the flow was compiled with don't know: they may be empty, or older
    * @param hasSaved
    *   Whether the stage's save has committed in an earlier attempt, so that it won't run
    * @return
    *   the privileges that the stage needed, all of which the principal has
    */
  def checkStage(
      stage: StageDef,
      stageNames: Set[String],
      targetExists: String => Boolean,
      hasSaved: Boolean = false,
      routes: List[Expression] = Nil
  )(using ctx: Context): AccessNeeds =
    if ctx.global.isAccessControlled then
      val checker = Checker()
      checker.checkStage(stage, stageNames, targetExists, hasSaved, routes)
      checker.needs
    else
      AccessNeeds()

  /** Whether the plan has `sql"..."` that a user wrote, in a relation or an expression */
  def hasRawSQL(plan: LogicalPlan): Boolean = RawSQLUse.hasSQL(plan)

  /**
    * Check the target of a stage's save again right before the write, as a table that was new in
    * [[checkStage]] may exist by now. A no-op without a policy
    */
  def checkStageSave(stage: StageDef, save: Save, targetExists: String => Boolean)(using
      ctx: Context
  ): Unit =
    if ctx.global.isAccessControlled then
      Checker().checkStageSave(stage, save, targetExists)

  /**
    * Check an activation or notification target of a flow run, as the context's principal: a `file`
    * sink needs an admin, `webhook` sends what the run read, and any other target (a profile
    * connector or an installed sink) needs `usage` on the connection of its name. A no-op without a
    * policy
    */
  def checkSink(target: String, params: Map[String, String], span: Span)(using ctx: Context): Unit =
    if ctx.global.isAccessControlled then
      Checker().checkSink(target, params, span)

  /** Let the run read and write a table it created itself, such as a flow's run-scoped tables */
  def allowOwnTable(name: String)(using ctx: Context): Unit =
    if ctx.global.isAccessControlled then
      ctx
        .global
        .addCheckedTable(TableName.parse(DoubleQuotedIdentifier(name, Span.NoSpan).fullName))

  /** Starts the name of a table that holds another connector's rows while a statement runs */
  val StagedSourcePrefix = "__wv_src_"

  /** Starts the name of a table that reads a statement's part from its SQL connector */
  val RemotePartPrefix = "__wv_part_"

  /** Starts the names of a flow run's tables: its stages, their inputs, and its summary */
  val FlowTablePrefix = "__wv_flow_"

  /** Starts the name of a table that holds the result of a tool call */
  val CallResultPrefix = "__wv_call_"

  /** Starts the name of a copy of a pinned model's input on the model's connector */
  val PinnedCopyPrefix = "_wv_copy_"

  private val statementTablePrefixes = List(
    StagedSourcePrefix,
    RemotePartPrefix,
    FlowTablePrefix,
    CallResultPrefix,
    PinnedCopyPrefix
  )

  // The first names files that this process then reads for every reader of the table, the second
  // takes rows out of it, and the last replaces the mirrored tables of a store
  private val adminTools = Set("add_files", "remove_files", "rebuild_mirror")

  private def isAdminTool(name: String): Boolean = adminTools.contains(name.toLowerCase)

  private[analyzer] def isStatementTable(name: String): Boolean =
    val n = name.toLowerCase
    statementTablePrefixes.exists(n.startsWith)

  private def denied(obj: SecurableObject, privilege: Privilege, span: Span)(using
      ctx: Context
  ): Throwable = StatusCode
    .PERMISSION_DENIED
    .newException(
      s"${ctx.global.principal} has no ${privilege} privilege on ${obj}",
      ctx.sourceLocationAt(span)
    )

  /** The parts of a table reference, where a quoted part may have dots */
  private[analyzer] def tableNameOf(q: NameExpr): TableName =
    q.nameParts match
      case c :: s :: t :: Nil =>
        TableName(Some(c), Some(s), t)
      case s :: t :: Nil =>
        TableName(None, Some(s), t)
      case _ =>
        TableName.parse(q.fullName)

  /** The parts of a name. A name in one pair of quotes, `a.b`, is taken apart as the runner does */
  private def partsOf(q: NameExpr): List[String] =
    q.nameParts match
      case name :: Nil =>
        name.split("\\.").toList
      case parts =>
        parts

  /**
    * The table a write target names, and the catalog it is in. A first part naming a profile
    * connector or an imported database selects its catalog, as in table references. The `active`
    * wvlet engine takes the name of another wvlet connector for a schema, so it's checked as one
    */
  private def targetTable(
      q: NameExpr,
      active: Option[String] = None,
      bareSchema: Option[String] = None
  )(using ctx: Context): (Option[Catalog], SecurableObject) =
    // Where the connection looks up a name without a schema
    val defaultSchema                   = bareSchema.getOrElse(ctx.connectionSchema)
    val parts                           = partsOf(q)
    def inDefault(s: String, t: String) =
      (Some(ctx.catalog), SecurableObject.table(ctx.catalog.catalogName, s, t))
    parts match
      case _ if ctx.catalog.dbType == DBType.Wvlet && isSharedSchema(parts) =>
        inDefault("information_schema", parts.last)
      case first :: rest
          if rest.nonEmpty && ctx.connectorCatalog(first).isDefined &&
            !ctx.isOtherWvlet(first, active) =>
        val entry = ctx.connectorCatalog(first).get
        rest match
          case t :: Nil =>
            (
              Some(entry.catalog),
              SecurableObject.table(entry.catalog.catalogName, entry.defaultSchema, t)
            )
          case s :: t :: Nil =>
            (Some(entry.catalog), SecurableObject.table(entry.catalog.catalogName, s, t))
          case c :: s :: t :: Nil =>
            (entry.catalogFor(c), SecurableObject.table(c, s, t))
          case _ =>
            inDefault(defaultSchema, q.fullName)
      case c :: s :: t :: Nil =>
        val cat = Option
          .when(c.equalsIgnoreCase(ctx.catalog.catalogName))(ctx.catalog)
          .orElse(visibleDatabase(c))
        (cat, SecurableObject.table(c, s, t))
      case _ if inEngineDatabase(parts).isDefined =>
        val (d, s, t) = inEngineDatabase(parts, bareSchema.getOrElse("main")).get
        (visibleDatabase(d), SecurableObject.table(d, s, t))
      case s :: t :: Nil =>
        inDefault(s, t)
      case _ =>
        inDefault(defaultSchema, q.fullName)
    end match

  end targetTable

  private def schemaOf(q: NameExpr, active: Option[String] = None)(using
      ctx: Context
  ): SecurableObject =
    partsOf(q) match
      case c :: s :: Nil =>
        SecurableObject.schema(
          ctx
            .connectorCatalog(c)
            .filterNot(_ => ctx.isOtherWvlet(c, active))
            .map(_.catalog.catalogName)
            .getOrElse(c),
          s
        )
      case _ =>
        SecurableObject.schema(engineDatabase.getOrElse(ctx.catalog.catalogName), q.fullName)

  /**
    * The object a `grant`, `revoke`, or `show grants` names, qualified with the context's catalog
    * and schema like the names in queries
    */
  def securableObject(kind: String, name: NameExpr)(using ctx: Context): SecurableObject =
    val parts            = name.nameParts.size
    def invalid: Nothing =
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"Invalid ${kind} name: ${name.fullName}", ctx.sourceLocationAt(name.span))
    kind match
      case "catalog" if parts == 1 =>
        SecurableObject.catalog(name.fullName)
      case "schema" if parts <= 2 =>
        schemaOf(name)
      case "table" if parts <= 3 =>
        val chosen =
          if engineDatabase.isDefined then
            ctx.global.chosenSchema
          else
            Some(ctx.defaultSchema)
        partsOf(name) match
          // Named as with a database that doesn't exist
          case s :: t :: Nil if !ctx.global.isAdmin && isHiddenTable(s, t) =>
            SecurableObject.table(engineDatabase.getOrElse(ctx.catalog.catalogName), s, t)
          case _ =>
            targetTable(name, bareSchema = chosen)._2
      case "connection" if parts == 1 =>
        SecurableObject.connection(name.fullName)
      case "org" if parts == 1 =>
        SecurableObject.org(name.fullName)
      case "project" if parts == 1 =>
        SecurableObject.project(name.fullName)
      case "machine" if parts == 1 =>
        SecurableObject.machine(name.fullName)
      case "location" if parts == 1 =>
        SecurableObject.location(name.fullName)
      case _ =>
        invalid

  end securableObject

  /**
    * Whether the principal may read the file at `path`: a remote one with a grant on its location,
    * and any other one only as an admin
    */
  def mayReadPath(path: String)(using ctx: Context): Boolean =
    val g = ctx.global
    !g.isAccessControlled || g.isAdmin ||
    locationOf(path).exists(g.accessControl.check(g.principal, _, Privilege.read))

  private def locationOf(path: String): Option[SecurableObject] = RemoteAccess
    .locationOf(path)
    .map(l => SecurableObject.location(l.name))

  // Operations of `alter table ... execute` that only tidy up the table itself. The others may read
  // files or other tables, such as add_files and add_files_from_table
  private val maintenanceOperations = Set(
    "optimize",
    "optimize_manifests",
    "expire_snapshots",
    "remove_orphan_files",
    "drop_extended_stats",
    "rollback_to_snapshot"
  )

  // Scalar functions of the databases that take the name of an object, a file, or a query as text,
  // or tell the settings of the server. Wvlet can't check what they reach
  private val unchecked = Set(
    // Snowflake
    "get_ddl",
    "get_presigned_url",
    "get_stage_location",
    "build_scoped_file_url",
    "build_stage_file_url",
    "extract_semantic_categories",
    // DuckDB and PostgreSQL
    "getenv",
    "current_setting",
    "set_config",
    "nextval",
    "currval",
    "setval",
    // MySQL
    "load_file",
    // ClickHouse
    "file",
    "joinget",
    "joingetornull",
    // Hive
    "reflect",
    "reflect2",
    "java_method",
    "in_file"
  )

  private val uncheckedPrefixes = Seq(
    "system$",
    "pg_",
    "dblink",
    "lo_",
    "query_to_xml",
    "table_to_xml",
    "schema_to_xml",
    "database_to_xml",
    "cursor_to_xml",
    "dictget"
  )

  private def isUncheckedFunction(name: String): Boolean =
    val n = name.toLowerCase
    n != "pg_typeof" && (unchecked.contains(n) || uncheckedPrefixes.exists(n.startsWith))

  // Views that a database adds to every schema. They list the objects of all schemas, and
  // PostgreSQL's pg_stats even values of their rows
  private def isSystemView(name: String, dbType: DBType): Boolean =
    val prefixes =
      dbType match
        // A generic connector runs on DuckDB
        case DBType.DuckDB | DBType.Generic =>
          Seq("duckdb_", "sqlite_", "pragma_", "pg_")
        case DBType.SQLite =>
          Seq("sqlite_", "pragma_")
        case DBType.PostgreSQL =>
          Seq("pg_")
        case DBType.Redshift =>
          Seq("pg_", "stl_", "stv_", "svl_", "svv_", "svcs_", "sys_")
        case _ =>
          Nil
    prefixes.exists(name.toLowerCase.startsWith)

  private class Checker(using ctx: Context):
    private val g         = ctx.global
    private val principal = g.principal
    private val ac        = g.accessControl
    // Models being expanded on the current path, to stop at a recursive reference
    // The definitions, as two models may have one name
    private var modelPath = List.empty[Symbol]
    private var lenient   = false
    // The connector a model body is pinned to (`model m in <connector>`)
    private var pinnedConnection = Option.empty[String]
    // The schema that a `use` in the statements so far chose
    private var switchedSchema = Option.empty[String]
    // Whether a `use` in the statements so far may have switched to another database
    private var switchedDatabase = false
    // The connections that `use` in the statements so far may have switched to. Several when a block,
    // which may repeat or stop halfway, has a `use`
    private var switchedConnections = Set.empty[String]
    // The stages of the flow whose stage is being checked: their names read run tables
    private var flowStages = Set.empty[String]
    // The engine's answer to whether a save's target exists, for a stage that is about to run
    private var stageTargetExists = Option.empty[String => Boolean]
    private var hasSaved          = false

    def checkStage(
        stage: StageDef,
        stageNames: Set[String],
        targetExists: String => Boolean,
        hasSaved: Boolean,
        routes: List[Expression]
    ): Unit =
      flowStages = stageNames
      stageTargetExists = Some(targetExists)
      this.hasSaved = hasSaved
      stage
        .engine
        .foreach { e =>
          require(SecurableObject.connection(e.leafName), Privilege.usage, e.span)
          pinnedConnection = Some(e.leafName)
        }
      if (RawSQLUse.of(stage) ++ routes.map(RawSQLUse.ofExpression)).exists(g.reachesRawSQL) then
        requireConnection(None, stage.span)
      stage.body.foreach(visit)
      routes.foreach(visitChildren)
      requireRunJob(stage.span)

    def checkStageSave(stage: StageDef, save: Save, targetExists: String => Boolean): Unit =
      pinnedConnection = stage.engine.map(_.leafName)
      stageTargetExists = Some(targetExists)
      checkSave(save)

    def checkSink(target: String, params: Map[String, String], span: Span): Unit =
      target match
        case "webhook" =>
        case "file"    =>
          // Local or remote, the file is written with the server's own credentials
          requireAdmin(s"write ${params.getOrElse("path", "a file")}", span)
        case other =>
          // The target runs this tool, as `call <target>.<tool>(...)` does
          params.get("tool").filter(isAdminTool).foreach(t => requireAdmin(s"call ${t}", span))
          require(SecurableObject.connection(other), Privilege.usage, span)

    /** What the strict checks so far asked for */
    var needs: AccessNeeds = AccessNeeds()

    private def require(obj: SecurableObject, privilege: Privilege, span: Span): Boolean =
      val allowed = ac.check(principal, obj, privilege)
      if !lenient then
        g.accessAudit.decided(principal, obj, privilege, allowed)
        needs = needs.copy(privileges = needs.privileges + (obj -> privilege))
      if allowed then
        true
      else if lenient then
        false
      else
        throw denied(obj, privilege, span)

    // A hidden object, or one its connection doesn't serve, in a statement that runs: reported
    // as a denied `usage`, then not found
    private def hiddenStrictly(obj: SecurableObject, served: Boolean = true): Boolean =
      !lenient &&
        (!served || !ac.isVisible(principal, obj)) && {
          g.accessAudit.decided(principal, obj, Privilege.usage, false)
          true
        }

    private def requireAdmin(what: String, span: Span): Unit =
      if !lenient then
        needs = needs.copy(isAdmin = true)
      if !g.isAdmin && !lenient then
        throw StatusCode
          .PERMISSION_DENIED
          .newException(s"${principal} may not ${what}", ctx.sourceLocationAt(span))

    // Need `usage` on the connector, or else on the connections that the statement runs on
    private def requireConnection(connector: Option[String], span: Span): Unit = connector
      .map(Set(_))
      .getOrElse(activeConnections)
      .foreach(name => require(SecurableObject.connection(name), Privilege.usage, span))

    /**
      * Raw SQL reaches the connection without a check of what it reads, so a statement that has
      * some, or uses a definition that does, needs `usage` on the connection. A definition needs
      * nothing by itself, and a model is checked where it is scanned
      */
    def checkRawSQL(plan: LogicalPlan): Unit =
      RawSQLUse
        .statementsOf(plan)
        .foreach { s =>
          followUse(s)
          if RawSQLUse.of(s).exists(u => !u.isDefinition && g.reachesRawSQL(u)) then
            requireConnection(None, s.span)
        }
      switchedConnections = Set.empty
      switchedSchema = None

    // Statements after a `use` of a connector, or in one block with it, run on that connector
    private def followUse(statement: LogicalPlan): Unit =
      followUseSchema(statement)
      // The connector as the runner reads it, where a quoted `d2.main` is d2 and main
      def head(name: NameExpr): Option[String]   = name.fullName.split("\\.").headOption
      def target(p: LogicalPlan): Option[String] =
        p match
          case u: UseConnector =>
            head(u.connector)
          case u: UseSchema if !u.explicit =>
            head(u.schema).filter(n =>
              ctx.connectorCatalog(n).isDefined && !ctx.isEngineDatabase(n)
            )
          case _ =>
            None
      target(statement) match
        case Some(name) =>
          switchedConnections = Set(name)
        case None =>
          val nested = Set.newBuilder[String]
          statement.traverseChildren { case c: Command =>
            nested ++= target(c)
          }
          val names = nested.result()
          if names.nonEmpty then
            switchedConnections = activeConnections ++ names

    // The schema that a `use` in the same script chooses for the names after it
    private def followUseSchema(statement: LogicalPlan): Unit =
      def follow(p: LogicalPlan): Unit =
        p match
          case u: UseSchema =>
            QualifyTableNames
              .schemaChosenBy(u)
              .foreach { schema =>
                switchedSchema = Option.when(!schema.equalsIgnoreCase(ctx.defaultSchema))(schema)
              }
          case _ =>
      follow(statement)
      statement.traverseChildren { case c: Command =>
        follow(c)
      }

    // The engine looks a name without a database up in the current one, which the check follows. Not so
    // for a name after a switch in the same script, as the script was compiled before it, nor for the
    // engine of a stage that is on another database than the script. The name of a schema other than
    // main has its database written into it by QualifyTableNames, or is of a definition from before
    private def requireSettledDatabase(name: String, schema: Option[String], span: Span): Unit =
      if !lenient && !g.isAdmin then
        def refuse(reason: String): Nothing =
          throw StatusCode
            .PERMISSION_DENIED
            .newException(s"Can't check ${name} ${reason}", ctx.sourceLocationAt(span))
        if switchedDatabase then
          refuse(
            "after a switch to another database in the same script: write the database before it, " +
              "or run the use statement by itself first"
          )
        engineDatabase.foreach { db =>
          if schema.exists(_.toLowerCase != "main") then
            refuse(
              s"while database ${db} is in use: write the database before it, such as ${db}.main.t"
            )
        }
        if mayRunOnOtherDatabase then
          refuse("while another database is in use: write the connector and the schema before it")

    // A model or a stage pinned to an in-process engine that isn't the active one may run on another
    // of the profile's engines, whose current database isn't the one that the check follows
    private def mayRunOnOtherDatabase: Boolean = pinnedConnection.exists { p =>
      val engines = g
        .connectorCatalogs
        .toList
        .collect {
          case (name, e)
              if e.site == CatalogSite.Connector && !e.isHosted &&
                e.catalog.dbType == DBType.Wvlet =>
            name -> e.catalog
        }
      p != defaultConnection && engines.exists(_._1 == p) &&
      engines.exists(_._2.currentDatabase.isDefined)
    }

    // Whether a `use` makes other names of the script mean the tables of another database
    private def switchesDatabase(p: LogicalPlan): Boolean =
      def isOwn(name: String): Boolean =
        name.equalsIgnoreCase(ctx.catalog.catalogName) || ctx.isActiveWvlet(name)
      def isCurrent(name: String): Boolean =
        engineDatabase.fold(isOwn(name))(_.equalsIgnoreCase(name))
      p match
        case u: UseDatabase =>
          !isCurrent(u.name.leafName)
        case u: UseSchema
            if !u.explicit && u.schema.nameParts.size == 1 && ctx.catalog.dbType == DBType.Wvlet =>
          val name = u.schema.fullName
          if isDatabase(name) || isOwn(name) then
            !isCurrent(name)
          else
            // An unknown name may be a database by the time that the statement runs
            !Set("gpu", "cpu")(name.toLowerCase) && ctx.connectorCatalog(name).isEmpty &&
            !engineDatabase.flatMap(databaseCatalog).getOrElse(ctx.catalog).schemaExists(name)
        case _ =>
          false

    // The same for a table name without a schema after `use schema`
    private def requireSettledSchema(name: String, span: Span): Unit =
      name.split("\\.").toList match
        // The engine takes the name of another Wvlet connector for a schema
        case first :: _ :: Nil
            if ctx.connectorCatalog(first).exists(_.site == CatalogSite.Connector) &&
              !ctx.isOtherWvlet(first, pinnedConnection) =>
        // The same on every database of the engine
        case first :: _ :: Nil
            if pinnedConnection.isEmpty && ctx.catalog.dbType == DBType.Wvlet &&
              isInformationSchema(first) =>
        case first :: _ :: Nil =>
          requireSettledDatabase(name, Some(first), span)
        case _ :: Nil =>
          requireSettledDatabase(name, None, span)
        case _ =>
      if !lenient && !g.isAdmin && !name.contains('.') then
        switchedSchema.foreach { s =>
          throw StatusCode
            .PERMISSION_DENIED
            .newException(
              s"Can't check ${name} after use ${s} in the same script: write its schema, or run " +
                "the use statement by itself first",
              ctx.sourceLocationAt(span)
            )
        }

    end requireSettledSchema

    // The script is compiled before its `use` runs, so a table name after it was looked up on the
    // connection of before, and the SQL would read the table of that name on the new one
    private def requireSettledConnection(name: String, span: Span): Unit =
      if !lenient && !g.isAdmin && pinnedConnection.isEmpty then
        switchedConnections
          .find(_ != defaultConnection)
          .foreach { c =>
            throw StatusCode
              .PERMISSION_DENIED
              .newException(
                s"Can't check ${name} after a switch to ${c} in the same script: write " +
                  s"${c}.${name}, or run the use statement by itself first",
                ctx.sourceLocationAt(span)
              )
          }

    // A script may declare a table with the name of such a view, so only the catalog tells
    private def requireNoSystemView(
        obj: SecurableObject,
        catalog: Option[Catalog],
        dbType: DBType,
        connections: Set[String],
        span: Span
    ): Unit =
      obj match
        case SecurableObject.Table(_, schema, name)
            if isSystemView(name, dbType) && !catalog.exists(tableExists(_, schema, name)) =>
          connections.foreach(c => require(SecurableObject.connection(c), Privilege.usage, span))
        case _ =>

    // With another connector active, no grant here stands for the engine's own catalog
    private def requireOwnSharedSchema(parts: List[String], span: Span): Unit =
      if ctx.catalog.dbType != DBType.Wvlet && isSharedSchema(parts) then
        requireAdmin(s"read ${parts.mkString(".")}", span)

    /**
      * Allow a read of an `information_schema` view that the engine filters ([[listedTables]]),
      * without a grant. A hidden database before it is absent. A model or stage that another
      * connector runs needs a grant there, as that connector may not filter
      */
    private def readListing(name: TableName, span: Span): Boolean =
      val parts    = name.qName
      val isShared =
        parts match
          case s :: _ :: Nil =>
            isInformationSchema(s)
          case c :: s :: _ :: Nil =>
            isInformationSchema(s) && (isDatabase(c) || isOwnCatalogName(c))
          case _ =>
            false
      ctx.catalog.dbType == DBType.Wvlet && pinnedConnection.forall(_ == defaultConnection) &&
      !g.isAdmin && isShared && {
        val hidden = Option
          .when(parts.size == 3 && isDatabase(parts.head))(
            SecurableObject.table(parts.head, "information_schema", parts(2))
          )
          .filter(_ => !isVisibleCatalog(parts.head))
        hidden.foreach(readObject(_, name, span, Set.empty))
        val isListing = hidden.isEmpty && listingViews(parts.last.toLowerCase)
        if isListing then
          requireSettledSchema(name.fullName, span)
          requireSettledConnection(name.fullName, span)
          g.addCheckedTable(name)
        isListing
      }

    // The active engine's catalog by its name, or by the one that its `table_catalog` column has
    private def isOwnCatalogName(name: String): Boolean =
      val own = ctx.catalog.catalogName
      name.equalsIgnoreCase(own) && isVisibleCatalog(own) ||
      name.equalsIgnoreCase("memory") && ctx.connectorCatalog(name).isEmpty

    private def readTable(s: TableScan): Unit =
      if s.connectorName.isDefined || !readListing(s.name, s.span) then
        readCatalogTable(s)

    private def readCatalogTable(s: TableScan): Unit =
      requireOwnSharedSchema(s.name.qName, s.span)
      val obj         = qualify(s.name)
      val connections =
        (s.connectorName, obj) match
          case (Some(name), _) =>
            Set(name)
          case (None, SecurableObject.Table(c, _, _))
              if s.name.catalog.isDefined && isEngineCatalog(c) =>
            Set.empty
          case _ =>
            requireSettledSchema(s.name.fullName, s.span)
            requireSettledConnection(s.name.fullName, s.span)
            activeConnections
      val catalog = s
        .connectorName
        .flatMap(ctx.connectorCatalog)
        .map(_.catalog)
        .getOrElse(ctx.catalog)
      requireNoSystemView(obj, Some(catalog), catalog.dbType, connections, s.span)
      readObject(obj, s.name, s.span, connections)

    private def activeConnections: Set[String] =
      if pinnedConnection.isDefined then
        pinnedConnection.toSet
      else if switchedConnections.nonEmpty then
        switchedConnections
      else
        Set(defaultConnection)

    private def defaultConnection: String = g
      .defaultConnectionName
      .getOrElse(ctx.catalog.catalogName)

    // A database imported on the in-process engine, by its alias or its catalog name
    private def isEngineCatalog(name: String): Boolean =
      isDatabase(name) ||
        g.connectorCatalogs
          .exists { (alias, e) =>
            e.site == CatalogSite.Engine &&
            (alias.equalsIgnoreCase(name) || e.catalog.catalogName.equalsIgnoreCase(name))
          }

    // The connections a name may be sent to: its connector prefix, else the active connections.
    // None for databases imported on the engine, which no connection serves
    private def connectionsOf(q: NameExpr): Set[String] =
      partsOf(q) match
        case first :: rest if rest.nonEmpty && ctx.connectorCatalog(first).isDefined =>
          Set(first).filterNot(ctx.isEngineDatabase)
        case _ =>
          requireSettledConnection(q.fullName, q.span)
          activeConnections

    // Whether the connection serves the object's catalog; a catalog it doesn't serve is absent. So
    // is a table of another statement, whose rows a grant on the whole schema doesn't cover
    private def isServed(obj: SecurableObject, connections: Set[String]): Boolean =
      def isOthers =
        obj match
          case SecurableObject.Table(_, _, t) =>
            isStatementTable(t)
          case _ =>
            false
      g.isAdmin ||
      !isOthers &&
      connections.forall { conn =>
        obj match
          case SecurableObject.Catalog(c) =>
            g.serves(conn, c)
          case SecurableObject.Schema(c, _) =>
            g.serves(conn, c)
          case SecurableObject.Table(c, _, _) =>
            g.serves(conn, c)
          case _: SecurableObject.Connection | _: SecurableObject.Org | _: SecurableObject.Project |
              _: SecurableObject.Machine | _: SecurableObject.Location =>
            true
      }

    private def notFound(obj: SecurableObject, span: Span): Throwable =
      val code =
        obj match
          case _: SecurableObject.Catalog =>
            StatusCode.CATALOG_NOT_FOUND
          case _: SecurableObject.Schema =>
            StatusCode.SCHEMA_NOT_FOUND
          case _ =>
            StatusCode.TABLE_NOT_FOUND
      val kind = obj.kind.capitalize
      code.newException(s"${kind} ${obj.fullName} is not found", ctx.sourceLocationAt(span))

    private def requireServed(obj: SecurableObject, connections: Set[String], span: Span): Unit =
      if !lenient && !isServed(obj, connections) then
        g.accessAudit.decided(principal, obj, Privilege.usage, false)
        throw notFound(obj, span)

    // A quoted part with a dot, or more parts than a table has, may reach another object than the
    // one checked: the runner splits names at dots. Only a hosted catalog has nested namespaces. The
    // SQL drops double quotes around a part, so that it would name another object too
    private def requireClearName(q: NameExpr, maxParts: Int): Unit =
      val parts                     = partsOf(q)
      def isHosted(catalog: String) = ctx.connectorCatalog(catalog).exists(_.isHosted)
      val dotted                    = parts.zipWithIndex.filter(_._1.contains('.')).map(_._2)
      val isClear                   =
        parts.size <= maxParts && !parts.exists(NameExpr.isQuotedName) &&
          (dotted.isEmpty || dotted == List(1) && isHosted(parts.head))
      if !isClear then
        requireAdmin(s"use the name ${q.fullName}", q.span)

    // Whether the table exists, also under a name in other case: objects ignore the case
    private def tableExists(cat: Catalog, schema: String, table: String): Boolean =
      cat.findTable(schema, table).isDefined ||
        !g.isAdmin &&
        cat
          .listSchemaNames
          .filter(_.equalsIgnoreCase(schema))
          .exists(cat.listCurrentTableNames(_).exists(_.equalsIgnoreCase(table)))

    /** The table a name in a statement targets, which its connection must serve */
    private def targetOf(q: NameExpr): (Option[Catalog], SecurableObject) =
      requireClearName(q, 3)
      requireSettledSchema(q.fullName, q.span)
      val t = targetTable(q, pinnedConnection)
      requireServed(t._2, connectionsOf(q), q.span)
      t

    private def schemaTarget(q: NameExpr): SecurableObject =
      requireClearName(q, 2)
      if q.nameParts.size < 2 then
        requireSettledDatabase(q.fullName, None, q.span)
      val obj = schemaOf(q, pinnedConnection)
      requireServed(obj, connectionsOf(q), q.span)
      obj

    // Hidden objects are not found, so that names don't leak; visible ones need `read`
    private def readObject(
        obj: SecurableObject,
        name: TableName,
        span: Span,
        connections: Set[String]
    ): Unit =
      if !isServed(obj, connections) || !ac.isVisible(principal, obj) then
        if !lenient then
          g.accessAudit.decided(principal, obj, Privilege.usage, false)
          throw StatusCode
            .TABLE_NOT_FOUND
            .newException(s"Table ${name.fullName} is not found", ctx.sourceLocationAt(span))
      else if require(obj, Privilege.read, span) then
        g.addCheckedTable(name)

    // The database that a table's name is sent to
    private def engineOf(q: NameExpr): DBType =
      partsOf(q) match
        case first :: rest if rest.nonEmpty =>
          ctx.connectorCatalog(first).map(_.catalog.dbType).getOrElse(ctx.dbType)
        case _ =>
          ctx.dbType

    // DuckDB reads a file for a table that it doesn't know, also for `data`.`x.parquet` in parts
    private def isFileName(q: NameExpr): Boolean =
      val dbType = engineOf(q)
      (dbType == DBType.DuckDB || dbType == DBType.Wvlet) &&
      (q.fullName.exists("/\\*?".contains(_)) || DataFilePath.parse(q.fullName).isDefined)

    // A model's body has a checker of its own, so it doesn't see those around its use
    private var namedQueries = NamedQueries()

    private def readRef(r: TableRef): Unit =
      if flowStages.contains(r.name.fullName) then
        ()
      else if isFileName(r.name) then
        requireAdmin(s"read ${r.name.fullName}, which may be a file", r.span)
      else if namedQueries.has(r.name) then
        ()
      else if r.name.nameParts.size > 3 then
        requireAdmin(s"read ${r.name.fullName}", r.span)
      else
        requireClearName(r.name, 3)
        if !readListing(tableNameOf(r.name), r.span) then
          requireOwnSharedSchema(partsOf(r.name), r.span)
          requireSettledSchema(r.name.fullName, r.span)
          val (catalog, obj) = targetTable(r.name)
          val connections    = connectionsOf(r.name)
          requireNoSystemView(obj, catalog, engineOf(r.name), connections, r.span)
          readObject(obj, tableNameOf(r.name), r.span, connections)

    /** Check the statements of a unit: definitions leniently, the rest strictly */
    def checkStatements(plan: LogicalPlan): Unit =
      plan match
        case p: PackageDef =>
          p.statements.foreach(checkStatements)
        case _: ModelDef | _: FlowDef | _: TopLevelFunctionDef | _: TypeDef | _: Import |
            _: TypeAlias | _: PartialQueryDef | _: ExtendDef =>
          withLenient(visit(plan))
        case other =>
          followUse(other)
          // A block may repeat, so a `use` in it holds for all its names
          other.traverseChildren { case c: Command =>
            switchedDatabase ||= switchesDatabase(c)
          }
          // After the data checks, so hidden objects stay not found
          visit(other)
          switchedDatabase ||= switchesDatabase(other)
          if isJob(other) then
            requireRunJob(other.span)

    // Jobs use the server's compute; showing and describing objects, `use`, and grants don't
    private def isJob(plan: LogicalPlan): Boolean =
      plan match
        case q: Query =>
          isJob(q.body)
        case _: Show | _: ShowGrants | _: Describe | _: DescribeInput | _: DescribeOutput |
            _: ShowQuery | _: PrivilegeCommand | _: UseSchema | _: UseDatabase | _: UseConnector |
            _: UseDevice | _: Import | _: TypeAlias | _: ValDef | _: TopLevelFunctionDef |
            _: ModelDef | _: FlowDef | _: TypeDef | _: PartialQueryDef | _: ExtendDef =>
          false
        case _ =>
          true

    private def requireRunJob(span: Span): Unit =
      if !ac.canRunJobs(principal) then
        principal
          .org
          .foreach(o =>
            g.accessAudit.decided(principal, SecurableObject.org(o), Privilege.run_job, false)
          )
        val needs = principal
          .org
          .map(org => s"${Privilege.run_job} on org ${org}")
          .getOrElse("an org with run_job")
        throw StatusCode
          .PERMISSION_DENIED
          .newException(
            s"${principal} may not start jobs: it needs ${needs}",
            ctx.sourceLocationAt(span)
          )

    private def withLenient(body: => Unit): Unit = withMode(true)(body)

    private def strict(body: => Unit): Unit = withMode(false)(body)

    private def withMode(isLenient: Boolean)(body: => Unit): Unit =
      val prev = lenient
      lenient = isLenient
      try body
      finally lenient = prev

    private def visit(plan: LogicalPlan): Unit =
      plan match
        case w: WithQuery =>
          val outer = namedQueries
          try
            outer.visit(w) { (p, named) =>
              namedQueries = named
              visit(p)
            }
          finally namedQueries = outer
        case _ =>
          if checkNode(plan) then
            visitChildren(plan)

    // The plans under the node, in any of its fields and expressions
    private def visitChildren(n: SyntaxTreeNode): Unit =
      RawSQLUse.foreachChild(n) {
        case p: LogicalPlan =>
          visit(p)
        case e =>
          e match
            case FunctionApply(name: NameExpr, _, _, _, _, _)
                if isUncheckedFunction(name.leafName) =>
              requireConnection(None, e.span)
            case _ =>
          visitChildren(e)
      }

    private def isNamedAtRun(statement: LogicalPlan): Boolean =
      stageTargetExists.isEmpty && GenSQL.hasUnboundName(statement)

    // The other reads were checked with the script
    def checkNames(statement: LogicalPlan): Unit =
      statement match
        case s: Save if !s.isInstanceOf[Delete] && !s.isInstanceOf[UpdateColumns] =>
          checkSave(s)
        case other =>
          visit(other)

    // Check one node; returns whether to descend into its children
    private def checkNode(p: LogicalPlan): Boolean =
      p match
        // checkNamesAtRun checks the names, as their values may be known only then. A delete and an
        // update read the table they change
        case d @ (_: Delete | _: UpdateColumns) if isNamedAtRun(d) =>
          false
        case s @ (_: Update | _: DDL) if isNamedAtRun(s) =>
          true
        case s: Show if GenSQL.hasUnboundName(s) =>
          requireAdmin("show an object whose name has values in it", s.span)
          false
        case s: TableScan =>
          readTable(s)
          false
        case m: ModelScan =>
          checkModel(m)
          true
        case r: TableRef =>
          // A name the catalogs don't know is sent to the backend as written, so it is checked
          // like a table: hidden when its schema isn't visible, and read otherwise
          readRef(r)
          false
        case m: FlowMerge =>
          // A merge source that isn't a stage is read as a table at run time
          m.sources
            .foreach(src => readRef(TableRef(UnquotedIdentifier(src.fullName, src.span), src.span)))
          false
        case f: FileScan =>
          checkPath(f.path.unquotedValue, Privilege.read, f.span)
          false
        case f: FileRef =>
          checkPath(f.path.unquotedValue, Privilege.read, f.span)
          false
        case r: RawSQL =>
          requireConnection(r.connector, r.span)
          true
        case t: TableFunctionCall =>
          requireConnection(None, t.span)
          true
        case c: CallTool =>
          c.qualifier match
            case Some(_) if isAdminTool(c.toolName.fullName) =>
              requireAdmin(s"call ${c.toolName.fullName}", c.span)
            case Some(q) =>
              require(SecurableObject.connection(q.fullName), Privilege.usage, c.span)
            case None =>
              requireAdmin(s"call ${c.toolName.fullName}", c.span)
          true
        case d: Describe =>
          d.child match
            case s: TableScan =>
              readTable(s)
              false
            case _ =>
              true
        case s: Save =>
          checkSave(s)
          true
        case u: UpdateRows =>
          writeTarget(u.target, Privilege.write, u.span)
          true
        case t: Truncate =>
          writeTarget(t.target, Privilege.write, t.span)
          false
        case d: DDL =>
          checkDDL(d)
          true
        case c: Command =>
          checkCommand(c)
          true
        case s: Show =>
          checkShow(s)
          false
        case s: ShowGrants =>
          checkShowGrants(s)
          false
        case _: PrepareStatement | _: ExecuteStatement | _: DeallocateStatement =>
          true
        case _ =>
          true

    // The switch holds for the client alone, and the names after it are checked in the database
    private def checkUseDatabase(name: NameExpr, span: Span): Unit =
      val obj = SecurableObject.catalog(
        if ctx.isActiveWvlet(name.fullName) then
          ctx.catalog.catalogName
        else
          name.fullName
      )
      if hiddenStrictly(obj, isServed(obj, activeConnections)) then
        throw StatusCode
          .CATALOG_NOT_FOUND
          .newException(s"Catalog ${name.fullName} is not found", ctx.sourceLocationAt(span))

    // `show` of one table or schema answers from the backend's metadata, so a hidden one must be
    // reported as not found before the name gets there
    private def checkShow(s: Show): Unit =
      val namesDatabase =
        s.showType match
          case ShowType.catalogs | ShowType.databases =>
            true
          case ShowType.schemas =>
            s.inExpr.nonEmpty
          case _ =>
            s.inExpr.nameParts.size > 1 || visibleDatabase(s.inExpr.fullName).isDefined
      if !namesDatabase then
        requireSettledDatabase(s"show ${s.showType}", None, s.span)
      if s.inExpr.nonEmpty then
        s.showType match
          case ShowType.columns | ShowType.createTable | ShowType.createView | ShowType
                .createMaterializedView | ShowType.stats | ShowType.versions | ShowType.branches =>
            requireVisibleTable(s.inExpr, s.span)
          case ShowType.log =>
            require(targetOf(s.inExpr)._2, Privilege.read, s.span)
          case ShowType.createSchema =>
            if hiddenStrictly(schemaTarget(s.inExpr)) then
              throw StatusCode
                .SCHEMA_NOT_FOUND
                .newException(
                  s"Schema ${s.inExpr.fullName} is not found",
                  ctx.sourceLocationAt(s.span)
                )
          case _ =>
      s.showType match
        case ShowType.grants if s.inExpr.nonEmpty =>
          strict(require(securableObject("table", s.inExpr), Privilege.ownership, s.span))
        case ShowType.roleGrants | ShowType.currentRoles =>
          // The backend's own grants are not Wvlet's, and may name hidden objects
          requireAdmin(s"show ${s.showType}", s.span)
        case ShowType.subscriptions =>
          // Lists the tables each subscription follows, hidden ones too, as the DDL that makes them
          requireAdmin("show subscriptions", s.span)
        case _ =>

    end checkShow

    // Grants on an object are listed to its owners; grants to a grantee, to its members.
    // Strict even in definitions, since rewriteGrants lists them wherever they appear
    private def checkShowGrants(s: ShowGrants): Unit = strict {
      s.objectKind match
        case Some(kind) =>
          require(securableObject(kind, s.objectName), Privilege.ownership, s.span)
        case None =>
          s.grantee
            .filterNot(ac.granteesOf(principal).contains)
            .foreach(gr => requireAdmin(s"show grants to ${gr}", s.span))
    }

    private def requireVisibleTable(name: NameExpr, span: Span): Unit =
      if name.nameParts.size > 3 then
        requireAdmin(s"use ${name.fullName}", span)
      else if hiddenStrictly(targetOf(name)._2) then
        throw StatusCode
          .TABLE_NOT_FOUND
          .newException(s"Table ${name.fullName} is not found", ctx.sourceLocationAt(span))

    private def checkModel(m: ModelScan): Unit =
      val symbol = ctx.findModelOf(m)
      if !symbol.exists(modelPath.contains) then
        val definition = symbol.flatMap { sym =>
          // Force a pending lazy completion so that the tree is the typed definition
          sym.symbolInfo
          sym.tree match
            case md: ModelDef =>
              Some(md)
            case _ =>
              None
        }
        val pinned = m
          .connector
          .orElse(definition.flatMap(_.connector).map(_.fullName))
          .filter(ctx.connectorCatalog(_).isDefined)
        if g.hasModelWithRawSQL(m.name.name) then
          requireConnection(m.connector.orElse(pinned), m.span)
        definition.foreach { md =>
          val bodyCtx = pinned
            .flatMap(ctx.connectorCatalog)
            .map(ctx.withPinnedCatalog)
            .getOrElse(ctx)
          val checker = Checker(using bodyCtx).inherit(this, symbol, pinned)
          checker.visit(md.child)
          // The defaults that the scan uses are read where the model is
          md.params
            .zipWithIndex
            .foreach { (p, i) =>
              val isGiven =
                m.modelArgs.lift(i).exists(_.name.isEmpty) ||
                  m.modelArgs.exists(_.name.exists(_.name == p.name.name))
              if !isGiven then
                visitChildren(p)
            }
          needs = AccessNeeds(
            needs.privileges ++ checker.needs.privileges,
            needs.isAdmin || checker.needs.isAdmin
          )
        }
      end if

    end checkModel

    private def inherit(parent: Checker, model: Option[Symbol], pinned: Option[String]): Checker =
      lenient = parent.lenient
      modelPath = model.toList ++ parent.modelPath
      pinnedConnection = pinned.orElse(parent.pinnedConnection)
      switchedConnections = parent.switchedConnections
      switchedSchema = parent.switchedSchema
      switchedDatabase = parent.switchedDatabase
      this

    // A remote path outside of the locations needs an admin, like a local one. The refusal is the same
    // for a location that the user has no grant on, whose existence it would tell otherwise
    private def checkPath(path: String, privilege: Privilege, span: Span): Unit =
      def refused =
        if RemoteAccess.isRemote(path) then
          s"${privilege} ${UrlRedaction.redactUrl(
              path
            )}: it is in no location that you have a grant on"
        else
          s"${privilege} local file ${path}"
      locationOf(path) match
        case Some(location) if ac.isVisible(principal, location) =>
          require(location, privilege, span)
        case Some(location) =>
          hiddenStrictly(location)
          requireAdmin(refused, span)
        case None =>
          requireAdmin(refused, span)

    // A file or a table of a statement's own. In the folder of a shared database it could replace
    // the rows of tables that others grant
    private def checkWritePath(path: String, span: Span): Unit =
      checkPath(path, Privilege.write, span)
      if !lenient && RemoteAccess.isRemote(path) &&
        g.sharedDatabaseFolders.exists(f => RemoteAccess.isRemote(f) && RemoteAccess.isIn(f, path))
      then
        throw StatusCode
          .PERMISSION_DENIED
          .newException(
            s"${UrlRedaction.redactUrl(path)} is in the folder of a shared database",
            ctx.sourceLocationAt(span)
          )

    // Where a table or schema is stored, or the files it is made of. The database opens the path
    // with a credential that all of its users share. It may also compute a value, such as
    // concat('s3:', '//b/x'), so only an admin may give one that isn't written out
    private def checkProperties(properties: Seq[(NameExpr, Expression)]): Unit = properties
      .foreach { (key, value) =>
        val name                            = key.leafName.toLowerCase
        def checkValue(e: Expression): Unit =
          e match
            case l: StringLiteral =>
              if name.contains("location") || startsWithScheme(l.unquotedValue) then
                checkWritePath(l.unquotedValue, l.span)
            case _: NullLiteral | _: BooleanLiteral | _: LongLiteral | _: DoubleLiteral |
                _: DecimalLiteral | _: DurationLiteral =>
            case ArithmeticUnaryExpr(_, child, _) =>
              checkValue(child)
            case a: ArrayConstructor =>
              a.values.foreach(checkValue)
            case r: RowConstructor =>
              r.values.foreach(checkValue)
            case s: StructValue =>
              s.fields.foreach(f => checkValue(f.value))
            case m: MapValue =>
              m.entries
                .foreach { x =>
                  checkValue(x.key)
                  checkValue(x.value)
                }
            case _ =>
              requireAdmin(s"set ${name} to a value that isn't a literal", e.span)
        if name != "comment" then
          checkValue(value)
      }

    // Also with one slash, as in file:/data
    private def startsWithScheme(text: String): Boolean =
      val i = text.indexOf(":/")
      i > 0 && text.take(i).trim.forall(c => c.isLetterOrDigit || "+-.".contains(c))

    private def checkSave(save: Save): Unit =
      // The arguments of a flow run may be parts of the name
      val s =
        if stageTargetExists.isDefined then
          GenSQL.bindSaveTarget(save)
        else
          save
      s match
        case _ if hasSaved                                                =>
        case s if stageTargetExists.isDefined && GenSQL.hasUnboundName(s) =>
          requireAdmin("write a table whose name isn't known before the stage runs", s.span)
        case s: SaveTo =>
          checkProperties(s.saveOptions.map(o => o.key -> o.value))
          saveTarget(s.target, Privilege.write, s.span)
        case s: SaveSnapshot =>
          // Reads the current versions to compare with
          saveTarget(s.target, Privilege.write, s.span)
          saveTarget(s.target, Privilege.read, s.span)
        case a: AppendTo if a.keyColumns.nonEmpty =>
          saveTarget(a.target, Privilege.write, a.span)
          // when clauses read the table row
          if a.isMerge then
            writeTarget(a.target, Privilege.read, a.span)
        case a: AppendTo =>
          saveTarget(a.target, Privilege.append, a.span)
        case i: InsertInto =>
          saveTarget(i.target, Privilege.append, i.span)
        case i: Insert =>
          writeTarget(i.target, Privilege.append, i.span)
        case c: CreateTableAs =>
          checkProperties(c.properties)
          val replace = c.createMode == CreateMode.Replace
          saveTarget(
            c.target,
            if replace then
              Privilege.ownership
            else
              Privilege.write
            ,
            c.span
          )
        case c: CreateView =>
          saveTarget(
            c.target,
            if c.replace then
              Privilege.ownership
            else
              Privilege.write
            ,
            c.span
          )
        case other =>
          // delete, update, upsert, merge, insert overwrite
          writeTarget(other.target, Privilege.write, other.span)
      end match

    end checkSave

    // The location in the `table ... in` declaration of a target, if `q` doesn't name it already: a
    // SQL database is given this name
    private def boundTarget(q: QualifiedName): Option[QualifiedName] =
      // A name with its catalog is the location itself
      if g.isAdmin || q.nameParts.size > 2 || q.nameParts.exists(_.contains('.')) then
        None
      else
        TableBindings
          .declarationAtRun(q.fullName)
          .flatMap(_.boundName)
          .map(
            _.qName
              .map(NameExpr.fromString(_, q.span))
              .reduceLeft[NameExpr](DotRef(_, _, DataType.NoType, q.span))
          )
          .collect { case bound: QualifiedName =>
            bound
          }
          .filter(bound => targetTable(bound)._2 != targetTable(q, pinnedConnection)._2)

    // A save to an existing table needs `privilege` on it; to a new one, `create` on its schema
    private def saveTarget(target: TableOrFileName, privilege: Privilege, span: Span): Unit =
      target match
        case l: StringLiteral =>
          checkWritePath(l.unquotedValue, span)
        case q: QualifiedName if q.nameParts.size > 3 =>
          requireAdmin(s"write ${q.fullName}", span)
        case q: QualifiedName =>
          boundTarget(q).foreach(saveTarget(_, privilege, span))
          val (cat, obj) = targetOf(q)
          obj match
            case t @ SecurableObject.Table(c, s, name) =>
              val schema                                = SecurableObject.schema(c, s)
              def has(o: SecurableObject, p: Privilege) = ac.check(principal, o, p)
              // Without either privilege the save is denied anyway, so the engine isn't asked
              def existsNow = stageTargetExists.exists(exists =>
                (has(t, privilege) || has(schema, Privilege.create)) && exists(q.fullName)
              )
              // A table in a catalog the compiler can't look into may exist: check it as existing
              if cat.forall(tableExists(_, s, name)) || existsNow then
                require(t, privilege, span)
              else
                require(schema, Privilege.create, span)
                // Another stage may create it before the process of this one looks
                if !lenient && has(t, privilege) then
                  needs = needs.copy(privileges = needs.privileges + (t -> privilege))
            case _ =>

    private def writeTarget(target: TableOrFileName, privilege: Privilege, span: Span): Unit =
      target match
        case l: StringLiteral =>
          checkWritePath(l.unquotedValue, span)
        case q: QualifiedName if q.nameParts.size > 3 =>
          requireAdmin(s"write ${q.fullName}", span)
        case q: QualifiedName =>
          boundTarget(q).foreach(writeTarget(_, privilege, span))
          require(targetOf(q)._2, privilege, span)

    private def checkDDL(d: DDL): Unit =
      d match
        case c: CreateTable =>
          checkProperties(c.properties)
          c.tableElems
            .foreach {
              // The new table shows the columns of the other one
              case LikeTableDef(name: QualifiedName, _, span) =>
                readRef(TableRef(name, span))
              case _ =>
            }
          val (cat, t) = targetOf(c.table)
          t match
            case SecurableObject.Table(cn, s, name) =>
              if c.replace && cat.forall(tableExists(_, s, name)) then
                require(t, Privilege.ownership, c.span)
              else
                require(SecurableObject.schema(cn, s), Privilege.create, c.span)
            case _ =>
        case d: DropTable =>
          require(targetOf(d.table)._2, Privilege.ownership, d.span)
        case d: DropView =>
          require(targetOf(d.viewName)._2, Privilege.ownership, d.span)
        case a: AlterTable =>
          val table = targetOf(a.table)._2
          require(table, Privilege.ownership, a.span)
          a.operations
            .foreach {
              case r: RenameTableOp =>
                createAs(r.newName, a.table, table)
              case p: SetPropertiesOp =>
                checkProperties(p.properties)
              case e: ExecuteOp
                  if !maintenanceOperations.contains(e.command.leafName.toLowerCase) =>
                requireAdmin(s"execute ${e.command.fullName}", e.span)
              case _ =>
            }
        case r: RestoreTable =>
          val table = targetOf(r.table)._2
          require(table, Privilege.ownership, r.span)
          r.as.foreach(createAs(_, r.table, table))
        case c: CloneTable =>
          require(targetOf(c.source)._2, Privilege.read, c.span)
          targetOf(c.table)._2 match
            case SecurableObject.Table(cn, s, _) =>
              require(SecurableObject.schema(cn, s), Privilege.create, c.span)
            case _ =>
        case c: CreateSchema =>
          c.location.foreach(l => checkWritePath(l.unquotedValue, c.span))
          checkProperties(
            c.options.map(o => o.key -> o.value) ++
              c.properties.toSeq.flatten.map(p => p.key -> p.value)
          )
          val obj = schemaTarget(c.schema)
          obj match
            case SecurableObject.Schema(cn, _) =>
              require(SecurableObject.catalog(cn), Privilege.create, c.span)
            case _ =>
        case d: DropSchema =>
          require(schemaTarget(d.schema), Privilege.ownership, d.span)
        case u: UseBranch =>
          val database = engineDatabase.getOrElse(ctx.catalog.catalogName)
          require(SecurableObject.catalog(database), Privilege.usage, u.span)
        case c: CreateWorkspace =>
          targetOf(c.name)._2 match
            case SecurableObject.Table(cn, s, _) =>
              require(SecurableObject.schema(cn, s), Privilege.create, c.span)
            case _ =>
        case d: DropWorkspace =>
          require(targetOf(d.name)._2, Privilege.ownership, d.span)
        case p: PutWorkspaceFiles =>
          checkPath(p.source.unquotedValue, Privilege.read, p.span)
          require(targetOf(p.workspace)._2, Privilege.write, p.span)
        case r: RemoveWorkspaceFiles =>
          require(targetOf(r.workspace)._2, Privilege.write, r.span)
        case c: CreateDatabase if g.sharesDatabases && principal.org.isDefined =>
          // Its owner could make it name any file of the location, so both rights are needed there
          checkPath(c.path.unquotedValue, Privilege.read, c.span)
          checkPath(c.path.unquotedValue, Privilege.write, c.span)
          require(SecurableObject.org(principal.org.get), Privilege.create, c.span)
          c.options.foreach(o => requireAdmin(s"set ${o.key.fullName} of a database", c.span))
        case _: TableDef | _: AlterVariable =>
        case other                          =>
          // Databases, snapshots, and branches change a whole catalog or attach new ones
          requireAdmin(s"run ${other.nodeName}", other.span)

    private def schemaNotFound(u: UseSchema): Throwable = StatusCode
      .SCHEMA_NOT_FOUND
      .newException(s"Schema ${u.schema.fullName} is not found", ctx.sourceLocationAt(u.span))

    // The new name of `source`. A database keeps the parts of the source that the name leaves out,
    // while the Wvlet engine and Snowflake read the name like any other
    private def createAs(name: NameExpr, source: NameExpr, table: SecurableObject): Unit =
      requireClearName(name, 3)
      val keepsSchema = !Set(DBType.Wvlet, DBType.Snowflake)(engineOf(source))
      val target      =
        (partsOf(name), table) match
          case (t :: Nil, SecurableObject.Table(c, s, _)) if keepsSchema =>
            SecurableObject.table(c, s, t)
          case (s :: t :: Nil, SecurableObject.Table(c, _, _))
              if keepsSchema && ctx.connectorCatalog(s).isEmpty =>
            SecurableObject.table(c, s, t)
          case _ =>
            targetOf(name)._2
      requireServed(target, connectionsOf(source), name.span)
      target match
        case SecurableObject.Table(c, s, _) =>
          require(SecurableObject.schema(c, s), Privilege.create, name.span)
        case _ =>

    private def checkCommand(c: Command): Unit =
      c match
        case u: UseSchema
            if !u.explicit &&
              ctx
                .connectorCatalog(u.schema.fullName.split("\\.").head)
                .exists(_.site == CatalogSite.Connector) =>
          // `use <connector>[.<catalog>].<schema>` switches the connection, as `use connector`
          checkUseConnector(u.schema, u.span)
        case u: UseSchema
            if !u.explicit && (
              isDatabase(u.schema.fullName) ||
                engineDatabase.isDefined &&
                u.schema.fullName.equalsIgnoreCase(ctx.catalog.catalogName)
            ) =>
          // Not told from a schema that doesn't exist, which the user may take it for
          if hiddenStrictly(SecurableObject.catalog(u.schema.fullName)) then
            schemaTarget(u.schema)
            throw schemaNotFound(u)
          checkUseDatabase(u.schema, u.span)
        case u: UseSchema =>
          // Resolving a hidden schema fails as not found when the statement runs; this check
          // makes `use` of a visible schema without usage fail here too
          if hiddenStrictly(schemaTarget(u.schema)) then
            throw schemaNotFound(u)
        case u: UseDatabase =>
          checkUseDatabase(u.name, u.span)
        case u: UseConnector =>
          checkUseConnector(u.connector, u.span)
        case e: ExecuteExpr =>
          requireConnection(None, e.span)
        case p: PrivilegeCommand =>
          val obj = securableObject(p.objectKind, p.objectName)
          if p.isInstanceOf[GrantPrivileges] then
            p.privileges
              .foreach { priv =>
                try
                  Grant(priv, obj, p.grantee).validate()
                catch
                  case e: WvletLangException =>
                    throw StatusCode
                      .INVALID_ARGUMENT
                      .newException(e.getMessage, ctx.sourceLocationAt(p.span))
              }
          require(obj, Privilege.ownership, p.span)
          // A grant that is left of a location that is gone can still be revoked
          obj match
            case SecurableObject.Location(name)
                if p.isInstanceOf[GrantPrivileges] && !RemoteAccess.hasLocation(name) =>
              throw StatusCode
                .INVALID_ARGUMENT
                .newException(
                  s"Location ${name} is not found: the operator of the server names it in locations.jsonc",
                  ctx.sourceLocationAt(p.span)
                )
            case _ =>
        case _ =>

    // `use <connector>`, `use <connector>.<schema>`, or `use <connector>.<catalog>.<schema>`: the
    // catalog must be one the connection serves, and the catalog or schema visible
    private def checkUseConnector(name: NameExpr, span: Span): Unit =
      val parts = name.fullName.split("\\.").toList
      ctx
        .connectorCatalog(parts.head)
        .foreach { entry =>
          val connections = Set(parts.head).filter(_ => entry.site == CatalogSite.Connector)
          val obj         =
            parts match
              case _ :: c :: sc :: Nil =>
                SecurableObject.schema(c, sc)
              case _ :: sc :: Nil =>
                SecurableObject.schema(entry.catalog.catalogName, sc)
              case _ =>
                SecurableObject.catalog(entry.catalog.catalogName)
          if hiddenStrictly(obj, isServed(obj, connections)) then
            throw StatusCode
              .CATALOG_NOT_FOUND
              .newException(s"Connector ${name.fullName} is not found", ctx.sourceLocationAt(span))
        }

  end Checker

  /**
    * List what a non-admin may see for `show catalogs`, `show schemas`, and `show tables`, from the
    * access-filtered catalogs, so the listing hides the same objects on every backend
    */
  private def rewriteShows(plan: LogicalPlan)(using ctx: Context): LogicalPlan =
    var hasShow = false
    plan.traverse {
      case s: Show
          if s.showType == ShowType.tables || s.showType == ShowType.schemas ||
            s.showType == ShowType.catalogs || s.showType == ShowType.databases =>
        hasShow = true
    }
    if !hasShow then
      plan
    else
      plan.transformUp {
        case s: Show if s.showType == ShowType.tables =>
          listing(s, visibleTables(s).map(t => List(t)))
        case s: Show if s.showType == ShowType.schemas =>
          listing(s, visibleSchemas(s))
        case s: Show if s.showType == ShowType.catalogs || s.showType == ShowType.databases =>
          listing(s, visibleCatalogs.map(c => List(c)))
      }

  /**
    * Qualify the object of `grant` and `revoke`, and list `show grants` from the access policy, so
    * they run the same on every backend and never reach one
    */
  private def rewriteGrants(plan: LogicalPlan)(using ctx: Context): LogicalPlan =
    var hasGrants = false
    plan.traverse {
      case _: PrivilegeCommand | _: ShowGrants =>
        hasGrants = true
      case s: Show if s.showType == ShowType.grants =>
        hasGrants = true
    }
    if !hasGrants then
      plan
    else
      plan.transformUp {
        case p: GrantPrivileges =>
          p.copy(target = Some(securableObject(p.objectKind, p.objectName)))
        case p: RevokePrivileges =>
          p.copy(target = Some(securableObject(p.objectKind, p.objectName)))
        case s: ShowGrants =>
          grantRows(grantsOf(s.objectKind, s.objectName, s.grantee), s.span)
        case s: Show if s.showType == ShowType.grants =>
          val kind = Option.when(s.inExpr.nonEmpty)("table")
          grantRows(grantsOf(kind, s.inExpr, None), s.span)
      }

  private def grantsOf(kind: Option[String], name: NameExpr, grantee: Option[Grantee])(using
      ctx: Context
  ): Seq[Grant] =
    val g  = ctx.global
    val ac = g.accessControl
    (kind, grantee) match
      case (Some(k), _) =>
        ac.listGrants(Some(securableObject(k, name)))
      case (None, Some(gr)) =>
        ac.listGrantsTo(gr)
      case (None, None) if g.isAdmin =>
        ac.listGrants()
      case (None, None) =>
        val mine = ac.granteesOf(g.principal)
        ac.listGrants().filter(gr => mine.contains(gr.grantee))

  private def grantRows(grants: Seq[Grant], span: Span): Relation = stringRows(
    ShowGrants.schema,
    grants.map { gr =>
      List(
        gr.privilege.toString,
        gr.obj.kind,
        gr.obj.fullName,
        gr.grantee.kind,
        gr.grantee.granteeName
      )
    },
    span
  )

  private def catalogNamed(name: Option[String])(using ctx: Context): Option[Catalog] =
    name match
      case None =>
        Some(ctx.catalog)
      case Some(n) if n.equalsIgnoreCase(ctx.catalog.catalogName) =>
        Some(ctx.catalog)
      case Some(n) =>
        ctx
          .connectorCatalog(n)
          .map(_.catalog)
          .orElse(databaseCatalog(n))
          .orElse(ctx.catalog.builtInCatalog(n))

  private def visibleTables(s: Show)(using ctx: Context): Seq[String] =
    val (catalog, schema) =
      (
        if s.inExpr.nonEmpty then
          s.inExpr.nameParts
        else
          Nil
      ) match
        case Nil if engineDatabase.isDefined =>
          (engineDatabase.flatMap(databaseCatalog), ctx.global.chosenSchema.getOrElse("main"))
        case Nil =>
          (catalogNamed(None), ctx.defaultSchema)
        case c :: Nil if ctx.isActiveWvlet(c) =>
          (catalogNamed(None), ctx.connectorCatalog(c).get.defaultSchema)
        case db :: Nil if visibleDatabase(db).isDefined =>
          (databaseCatalog(db), "main")
        case sc :: Nil =>
          (engineDatabase.map(databaseCatalog).getOrElse(catalogNamed(None)), sc)
        case c :: sc :: _ =>
          (catalogNamed(Some(c)), sc)
    catalog
      .toSeq
      .flatMap(_.listTableNames(schema))
      .filter(t => ctx.global.isAdmin || !isStatementTable(t))
      .sorted

  private def visibleSchemas(s: Show)(using ctx: Context): Seq[List[String]] =
    val catalog =
      (
        if s.inExpr.nonEmpty then
          s.inExpr.nameParts
        else
          Nil
      ) match
        case Nil =>
          catalogNamed(None)
        case c :: _ =>
          catalogNamed(Some(c))
    catalog
      .toSeq
      .flatMap(c =>
        c.listSchemaNames
          .map { sc =>
            // The engine's catalog lists the schemas of the imported databases too
            sc.split("\\.", 2).toList match
              case db :: s :: Nil if isDatabase(db) =>
                List(db, s)
              case _ =>
                List(c.catalogName, sc)
          }
      )
      .sortBy(_.mkString("."))

  private def visibleCatalogs(using ctx: Context): Seq[String] =
    val g     = ctx.global
    val names =
      (ctx.catalog.catalogName +: g.connectorCatalogs.values.map(_.catalog.catalogName).toSeq)
        .concat(g.servedCatalogNames)
        .concat(ctx.catalog.builtInCatalogNames)
        .distinctBy(_.toLowerCase)
    names.filter(c => g.accessControl.isVisible(g.principal, SecurableObject.catalog(c))).sorted

  // A relation of the given string rows with the columns `show` returns, filtered by its pattern
  private[analyzer] def listing(s: Show, rows: Seq[List[String]]): Relation =
    val schema = s.relationType
    val kept   =
      s.likePattern match
        case Some(p: StringLiteral) =>
          val regex = likeToRegex(p.unquotedValue)
          rows.filter(r => regex.matches(r.last))
        case _ =>
          rows
    stringRows(schema, kept, s.span)

  // A relation of string rows; an empty one keeps the schema
  private def stringRows(schema: RelationType, rows: Seq[List[String]], span: Span): Relation =
    val values = rows.map { r =>
      ArrayConstructor(r.map(v => StringLiteral.fromString(v, span)), span)
    }
    if values.isEmpty then
      val nulls = ArrayConstructor(
        schema.fields.map(_ => StringLiteral.fromString("", span)).toList,
        span
      )
      Limit(Values(List(nulls), schema, span), LongLiteral(0, "0", span), span)
    else
      Values(values.toList, schema, span)

  private def likeToRegex(pattern: String): scala.util.matching.Regex =
    val sb = StringBuilder()
    pattern.foreach {
      case '%' =>
        sb.append(".*")
      case '_' =>
        sb.append('.')
      case c =>
        sb.append(java.util.regex.Pattern.quote(c.toString))
    }
    sb.toString.r

end AccessCheck
