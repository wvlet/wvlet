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

import wvlet.lang.api.Span
import wvlet.lang.compiler.CatalogSite
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.Phase
import wvlet.lang.model.DataType
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.*

/**
  * Writes the schema that `use schema` chose into the table names without one. The connection
  * doesn't know the chosen schema, so it would take such a name for a table of its own one. A name
  * that this phase leaves alone is checked by [[AccessCheck]] as the connection reads it.
  *
  * For a non-admin under an access policy, it also writes the database that `use database` chose,
  * so that the engine reads the table that was checked. The engine itself would look `s.t` up in
  * the connector's own schema `s` when the database has none, which may change after the check
  */
object QualifyTableNames extends Phase("qualify-table-names"):

  /** Whether the connection would look up a name without a schema in another one than chosen */
  def isNeeded(using ctx: Context): Boolean =
    checkedDatabase.isDefined ||
      ctx.global.chosenSchema.isDefined && (
        ctx.global.chosenCatalog.isDefined ||
          !ctx.defaultSchema.equalsIgnoreCase(ctx.connectionSchema)
      )

  // Whether to write the connector's catalog into a non-admin's `hidden.t` that is changed, so
  // that it means and fails the same as with a database that doesn't exist
  private def hidesDatabases(using ctx: Context): Boolean =
    ctx.global.isAccessControlled && !ctx.global.isAdmin && ctx.dbType == DBType.Wvlet &&
      ctx.catalog.currentDatabase.isEmpty

  /** The database to write into the names of a non-admin's statement, under an access policy */
  def checkedDatabase(using ctx: Context): Option[String] =
    if !ctx.global.isAccessControlled || ctx.global.isAdmin || ctx.dbType != DBType.Wvlet then
      None
    else
      ctx.catalog.currentDatabase

  /**
    * What a name without a schema gets: a schema, after its catalog if that has to be written too
    */
  def chosenQualifier(using ctx: Context): List[String] =
    checkedDatabase match
      case Some(db) =>
        List(db, ctx.global.chosenSchema.getOrElse("main"))
      case None =>
        ctx.global.chosenCatalog.toList :+ ctx.defaultSchema

  /** The schema that a `use` chooses. None for the shorthand of a device, connector, or database */
  def schemaChosenBy(u: UseSchema)(using ctx: Context): Option[String] =
    val parts    = u.schema.fullName.split("\\.").toList
    val isDevice = ctx.dbType == DBType.Wvlet && Set("gpu", "cpu")(u.schema.fullName.toLowerCase)
    if !u.explicit && (isDevice || ctx.connectorCatalog(parts.head).isDefined) then
      None
    else
      parts.lastOption

  override def run(unit: CompilationUnit, context: Context): CompilationUnit =
    given Context = context
    if !unit.isPreset && (isNeeded || hidesDatabases) then
      unit.resolvedPlan = qualify(unit.resolvedPlan, chosenQualifier)
    unit

  /** The same for the names of a statement that are known only as it runs */
  def atRun(statement: LogicalPlan)(using ctx: Context): LogicalPlan =
    if isNeeded || hidesDatabases then
      qualify(statement, chosenQualifier, onlyTargets = true)
    else
      statement

  // The show statements that name a table
  private val tableShows = Set(
    ShowType.createTable,
    ShowType.createView,
    ShowType.createMaterializedView,
    ShowType.stats,
    ShowType.columns,
    ShowType.versions,
    ShowType.log
  )

  private def qualify(plan: LogicalPlan, chosen: List[String], onlyTargets: Boolean = false)(using
      ctx: Context
  ): LogicalPlan =
    // A catalog, if chosen, and a schema. Empty when names without a schema stay as they are
    var qualifier =
      if isNeeded then
        chosen
      else
        Nil
    var hiding = hidesDatabases
    // The names that the enclosing query, flow, or definition gives its own relations and parameters
    var localNames = Set.empty[String]

    def withLocals[A](names: Iterable[String])(body: => A): A =
      val outer = localNames
      localNames = outer ++ names.map(_.toLowerCase)
      try body
      finally localNames = outer

    def isBare(name: String): Boolean = name.nonEmpty && !name.contains('.')

    val inDatabase = checkedDatabase.isDefined

    // The catalog and the schema of `schema.table`, when the connection has another catalog than the
    // chosen one
    def located(schema: String, table: String): Option[(String, String)] =
      if qualifier.size != 2 then
        None
      else if inDatabase && AccessCheck.isHiddenTable(schema, table) then
        Some((qualifier.head, schema))
      else
        ctx.connectorCatalog(schema) match
          case Some(e) if inDatabase && (e.isHosted || e.site == CatalogSite.Engine) =>
            Some((schema, e.defaultSchema))
          case Some(_) =>
            None
          case None if inDatabase && ctx.catalog.database(schema).isDefined =>
            Some((schema, "main"))
          case None if inDatabase && AccessCheck.isInformationSchema(schema) =>
            None
          case None =>
            Some((qualifier.head, schema))

    def dotted(parts: List[String], span: Span): NameExpr = parts
      .map(n => UnquotedIdentifier(n, span): NameExpr)
      .reduceLeft((a, b) => DotRef(a, b, DataType.UnknownType, span))

    // Reading a table of a hidden database already fails as with a missing one
    def changed(schema: String, table: String): Option[(String, String)] =
      if hiding && AccessCheck.isHiddenTable(schema, table) then
        Some((ctx.catalog.catalogName, schema))
      else
        located(schema, table)

    def named(
        q: NameExpr,
        locate: (String, String) => Option[(String, String)] = changed
    ): NameExpr =
      q match
        case _: BackquoteInterpolatedIdentifier =>
          q
        case i: Identifier if i.nonEmpty && isBare(i.fullName) && qualifier.isEmpty =>
          q
        case i: Identifier if i.nonEmpty && isBare(i.fullName) =>
          DotRef(dotted(qualifier, i.span), i, DataType.UnknownType, i.span)
        case d @ DotRef(s: Identifier, t: Identifier, _, _) =>
          locate(s.leafName, t.leafName).fold(q)((c, sc) =>
            d.copy(qualifier = dotted(List(c, sc), d.span))
          )
        // The runner splits a name in one pair of quotes, `s.t`, at its dot
        case i: Identifier if inDatabase || hiding =>
          i.fullName.split("\\.").toList match
            case s :: t :: Nil =>
              locate(s, t).fold(q)((c, sc) => dotted(List(c, sc, t), i.span))
            case _ =>
              q
        case _ =>
          q

    def target(t: TableOrFileName): TableOrFileName =
      t match
        case q: QualifiedName =>
          named(q) match
            case n: QualifiedName =>
              n
        case other =>
          other

    // DuckDB takes no schema in a new name, and keeps the one of the table
    def newName(n: NameExpr): NameExpr =
      if ctx.dbType == DBType.DuckDB then
        n
      else
        named(n)

    val rule: PartialFunction[LogicalPlan, LogicalPlan] = {
      case s: TableScan
          if qualifier.nonEmpty && s.name.catalog.isEmpty && s.name.schema.isEmpty &&
            isBare(s.name.name) =>
        s.copy(name =
          s.name.copy(catalog = qualifier.init.lastOption, schema = qualifier.lastOption)
        )
      case s: TableScan
          if s.name.catalog.isEmpty && s.name.schema.exists(located(_, s.name.name).isDefined) =>
        val (c, sc) = located(s.name.schema.get, s.name.name).get
        s.copy(name = s.name.copy(catalog = Some(c), schema = Some(sc)))
      case r: TableRef
          if !r.relationType.isResolved && !localNames.contains(r.name.fullName.toLowerCase) =>
        named(r.name, located) match
          case q: QualifiedName if q ne r.name =>
            r.copy(name = q)
          case _ =>
            r
      case s: SaveTo =>
        s.copy(target = target(s.target))
      case a: AppendTo =>
        a.copy(target = target(a.target))
      case u: SaveSnapshot =>
        u.copy(target = target(u.target))
      case u: Delete =>
        u.copy(target = target(u.target))
      case u: UpdateColumns =>
        u.copy(target = target(u.target))
      case u: Truncate =>
        u.copy(target = target(u.target))
      case u: CreateView =>
        u.copy(target = target(u.target))
      case u: CreateTableAs =>
        u.copy(target = target(u.target))
      case u: InsertInto =>
        u.copy(target = target(u.target))
      case u: InsertOverwrite =>
        u.copy(target = target(u.target))
      case u: UpdateRows =>
        u.copy(target = target(u.target))
      case u: Insert =>
        u.copy(target = target(u.target))
      case u: Upsert =>
        u.copy(target = target(u.target))
      case c: CloneTable =>
        c.copy(table = named(c.table), source = named(c.source))
      case r: RestoreTable =>
        r.copy(table = named(r.table), as = r.as.map(named(_)))
      case s: Show if tableShows.contains(s.showType) =>
        val isLog = s.showType == ShowType.log
        s.copy(inExpr =
          named(
            s.inExpr,
            if isLog then
              changed
            else
              located
          )
        )
      case w: CreateWorkspace if hiding =>
        w.copy(name = named(w.name))
      case w: DropWorkspace if hiding =>
        w.copy(name = named(w.name))
      case w: PutWorkspaceFiles if hiding =>
        w.copy(workspace = named(w.workspace))
      case w: RemoveWorkspaceFiles if hiding =>
        w.copy(workspace = named(w.workspace))
      case c: CreateTable =>
        c.copy(
          table = named(c.table),
          tableElems = c
            .tableElems
            .map {
              case l: LikeTableDef =>
                l.copy(tableName = named(l.tableName))
              case other =>
                other
            }
        )
      case m: FlowMerge =>
        m.copy(sources =
          m.sources
            .map(n =>
              if localNames.contains(n.fullName.toLowerCase) then
                n
              else
                named(n, located)
            )
        )
      case d: DropTable =>
        d.copy(table = named(d.table))
      case d: DropView =>
        d.copy(viewName = named(d.viewName))
      case a: AlterTable =>
        a.copy(
          table = named(a.table),
          operations = a
            .operations
            .map {
              case r: RenameTableOp =>
                r.copy(newName = newName(r.newName))
              case other =>
                other
            }
        )
    }

    def rewrite(p: LogicalPlan): LogicalPlan =
      p match
        // Its names are looked up on its own connector
        case m: ModelDef if m.connector.isDefined =>
          m
        case s: StageDef if s.engine.isDefined =>
          s
        case m: ModelDef =>
          withLocals(m.name.name :: m.params.map(_.name.name))(rewriteChildren(m))
        case d: PartialQueryDef =>
          withLocals(d.params.map(_.name.name))(rewriteChildren(d))
        case d: TopLevelFunctionDef =>
          withLocals(d.functionDef.args.map(_.name.name))(rewriteChildren(d))
        case f: FlowDef =>
          withLocals(f.params.map(_.name.name) ++ f.allStages.map(_.name.name))(rewriteChildren(f))
        case w: WithQuery =>
          rewriteWith(w)
        case _ =>
          rewriteChildren(p)

    def rewriteChildren(p: LogicalPlan): LogicalPlan = withMetadataOf(
      p,
      rule.applyOrElse(p, identity[LogicalPlan])
    ).mapChildrenOutermost(rewrite)

    // A query sees the ones before it, and itself only when recursive
    def rewriteWith(w: WithQuery): LogicalPlan =
      val aliases = w.queryDefs.map(_.alias.leafName)
      val defs    = w
        .queryDefs
        .zipWithIndex
        .map { (d, i) =>
          val visible =
            if w.isRecursive then
              aliases
            else
              aliases.take(i)
          withLocals(visible)(rewriteChildren(d)).asInstanceOf[AliasedRelation]
        }
      val body = withLocals(aliases)(rewrite(w.queryBody)).asInstanceOf[Relation]
      withMetadataOf(w, w.copy(queryDefs = defs, queryBody = body))

    val isChecked = ctx.global.isAccessControlled && !ctx.global.isAdmin

    // Follows the `use` statements of the script. AccessCheck refuses a non-admin the names that stay
    // without a schema after one
    def statement(s: LogicalPlan): LogicalPlan =
      s match
        case u: UseSchema =>
          hiding &&= !leavesConnector(u)
          qualifier =
            schemaChosenBy(u) match
              case _ if qualifier.isEmpty && !isNeeded =>
                Nil
              case Some(schema) if schema.equalsIgnoreCase(chosen.last) =>
                chosen
              case Some(schema) if !isChecked =>
                chosen.init :+ schema
              case None
                  if !u.explicit && ctx.connectorCatalog(u.schema.fullName).isEmpty &&
                    !u.schema.fullName.contains('.') =>
                // A device
                qualifier
              case _ =>
                Nil
          u
        case _: UseDatabase | _: UseConnector =>
          qualifier = Nil
          hiding &&= !leavesConnector(s)
          s
        case _ =>
          if isChecked && hasUse(s) then
            qualifier = Nil
            s.traverseChildren {
              case u if leavesConnector(u) =>
                hiding = false
            }
          if qualifier.isEmpty && !hiding then
            s
          else
            rewrite(s)

    plan match
      case d @ (_: Delete | _: UpdateColumns) if onlyTargets =>
        rewrite(d)
      case p if onlyTargets =>
        withMetadataOf(p, rule.applyOrElse(p, identity[LogicalPlan]))
      case p: PackageDef =>
        p.mapChildrenOutermost(statement)
      case other =>
        statement(other)

  end qualify

  private def withMetadataOf(original: LogicalPlan, copy: LogicalPlan): LogicalPlan =
    if !copy.eq(original) then
      copy.copyMetadataFrom(original)
    copy

  // AccessCheck refuses the names after such a statement
  private def leavesConnector(p: LogicalPlan)(using ctx: Context): Boolean =
    def isOwn(name: String) =
      name.equalsIgnoreCase(ctx.catalog.catalogName) || ctx.isActiveWvlet(name)
    p match
      case u: UseDatabase =>
        !isOwn(u.name.leafName)
      case u: UseConnector =>
        !isOwn(u.connector.fullName)
      case u: UseSchema =>
        !u.explicit && !isOwn(u.schema.fullName) && !ctx.catalog.schemaExists(u.schema.fullName)
      case _ =>
        false

  private def hasUse(s: LogicalPlan): Boolean =
    var found = false
    s.traverseChildren { case _: UseSchema | _: UseConnector | _: UseDatabase =>
      found = true
    }
    found

end QualifyTableNames
