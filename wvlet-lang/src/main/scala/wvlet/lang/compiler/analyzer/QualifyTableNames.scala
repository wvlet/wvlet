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
  * that this phase leaves alone is checked by [[AccessCheck]] as the connection reads it
  */
object QualifyTableNames extends Phase("qualify-table-names"):

  /** Whether the connection would look up a name without a schema in another one than chosen */
  def isNeeded(using ctx: Context): Boolean =
    ctx.global.chosenSchema.isDefined && (
      ctx.global.chosenCatalog.isDefined ||
        !ctx.defaultSchema.equalsIgnoreCase(ctx.connectionSchema)
    )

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
    if !unit.isPreset && isNeeded then
      unit.resolvedPlan = qualify(
        unit.resolvedPlan,
        context.global.chosenCatalog.toList :+ context.defaultSchema
      )
    unit

  /** The same for the names of a statement that are known only as it runs */
  def atRun(statement: LogicalPlan)(using ctx: Context): LogicalPlan =
    if isNeeded then
      qualify(statement, ctx.global.chosenCatalog.toList :+ ctx.defaultSchema, onlyTargets = true)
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
    // A catalog, if chosen, and a schema. Empty after a `use` whose names stay as they are
    var qualifier = chosen
    // The names that the enclosing query, flow, or definition gives its own relations and parameters
    var localNames = Set.empty[String]

    def withLocals[A](names: Iterable[String])(body: => A): A =
      val outer = localNames
      localNames = outer ++ names.map(_.toLowerCase)
      try body
      finally localNames = outer

    def isBare(name: String): Boolean = name.nonEmpty && !name.contains('.')

    // The connection has another catalog than the chosen one
    def needsCatalog(schema: String): Boolean =
      qualifier.size == 2 && ctx.connectorCatalog(schema).isEmpty

    def named(q: NameExpr): NameExpr =
      q match
        case _: BackquoteInterpolatedIdentifier =>
          q
        case i: Identifier if i.nonEmpty && isBare(i.fullName) =>
          val prefix = qualifier
            .map(n => UnquotedIdentifier(n, i.span): NameExpr)
            .reduceLeft((a, b) => DotRef(a, b, DataType.UnknownType, i.span))
          DotRef(prefix, i, DataType.UnknownType, i.span)
        case d @ DotRef(s: Identifier, _: Identifier, _, _) if needsCatalog(s.leafName) =>
          d.copy(qualifier =
            DotRef(UnquotedIdentifier(qualifier.head, d.span), s, DataType.UnknownType, d.span)
          )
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
      case s: TableScan if s.name.catalog.isEmpty && s.name.schema.isEmpty && isBare(s.name.name) =>
        s.copy(name =
          s.name.copy(catalog = qualifier.init.lastOption, schema = qualifier.lastOption)
        )
      case s: TableScan if s.name.catalog.isEmpty && s.name.schema.exists(needsCatalog) =>
        s.copy(name = s.name.copy(catalog = qualifier.headOption))
      case r: TableRef
          if !r.relationType.isResolved && !localNames.contains(r.name.fullName.toLowerCase) =>
        named(r.name) match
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
        r.copy(table = named(r.table), as = r.as.map(named))
      case s: Show if tableShows.contains(s.showType) =>
        s.copy(inExpr = named(s.inExpr))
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
                named(n)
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
          qualifier =
            schemaChosenBy(u) match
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
          s
        case _ =>
          if isChecked && hasUse(s) then
            qualifier = Nil
          if qualifier.isEmpty then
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

  private def hasUse(s: LogicalPlan): Boolean =
    var found = false
    s.traverseChildren { case _: UseSchema | _: UseConnector | _: UseDatabase =>
      found = true
    }
    found

end QualifyTableNames
