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
package wvlet.lang.runner

import wvlet.lang.catalog.Catalog.TableName
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.SourceIO
import wvlet.lang.compiler.Symbol
import wvlet.lang.compiler.WvletProject
import wvlet.lang.compiler.pipeline.BuildModel
import wvlet.lang.compiler.pipeline.Materialization
import wvlet.lang.compiler.pipeline.ModelBuildPlanner
import wvlet.lang.compiler.pipeline.ModelGraph
import wvlet.lang.model.plan.*
import wvlet.lang.runner.engine.WvletEngineSession
import wvlet.uni.log.LogSupport

import scala.collection.mutable
import scala.util.control.NonFatal

/**
  * Reads the tables that `wvlet build` wrote in place of the queries of their models, while one
  * statement runs. A model that isn't built, or whose definition changed since, runs from its query,
  * over the built tables of the models it reads
  *
  * @param engine
  *   The connector that the statement runs on, where the tables are
  * @param findTable
  *   Looks up a table of the engine
  */
private[runner] class BuiltModelReader(
    engine: ConnectorConfig,
    context: Context,
    findTable: TableName => Option[BuiltTable]
) extends LogSupport:
  import BuiltModelReader.*

  private case class Known(model: BuildModel, table: Option[BuiltTable], state: BuiltModelState)

  // The models of the project's files, with the file of each
  private lazy val definitions: List[(CompilationUnit, ModelDef)] = projectUnits.flatMap { u =>
    val models = List.newBuilder[ModelDef]
    u.resolvedPlan
      .traverse { case m: ModelDef =>
        models += m
      }
    models.result().map(u -> _)
  }

  private lazy val projectUnits: List[CompilationUnit] = context
    .global
    .getAllCompilationUnits
    .filterNot(u => u.isPreset || u.sourceFile.isInMemory || u.isFailed)

  private lazy val unitOf: Map[String, CompilationUnit] =
    definitions.map((u, m) => m.name.name -> u).toMap

  // The context that a build plans the models in, where they read each other's queries
  private lazy val planContext: Context = context
    .withCompilationUnit(definitions.head._1)
    .newContext(Symbol.NoSymbol)

  // None when the models can't be built, such as with an invalid config, which `wvlet build` tells
  private lazy val graph: Option[ModelGraph] =
    if definitions.isEmpty then
      None
    else
      try
        Some(
          ModelBuildPlanner.graph(
            definitions.map(_._2),
            inlineViews = engine.dbType == DBType.Wvlet
          )(using planContext)
        )
      catch
        case NonFatal(e) =>
          debug(s"Not reading built models: ${e.getMessage}")
          None

  // Functions, types, and values that any model may use. The running file is new by nature
  private lazy val sharedDefinitionsAt: Long =
    val files = projectUnits
      .filter(u => !(u.sourceFile eq context.compilationUnit.sourceFile) && definesShared(u))
      .map(_.sourceFile.lastUpdatedAt)
    val manifest = context
      .global
      .compilerOptions
      .sourceFolders
      .headOption
      .flatMap(WvletProject.rootOf)
      .map(root => SourceIO.lastUpdatedAt(WvletProject.manifestPathOf(root)))
    (files ++ manifest).maxOption.getOrElse(0L)

  private def definesShared(u: CompilationUnit): Boolean =
    u.resolvedPlan match
      case p: PackageDef =>
        p.statements
          .exists {
            case _: ModelDef | _: Query | _: FlowDef | _: Import =>
              false
            case _ =>
              true
          }
      case _ =>
        false

  private def definedAt(m: BuildModel, g: ModelGraph): Long = (m.model :: g.inlinedInto(m.model))
    .flatMap(d => unitOf.get(d.name.name))
    .map(_.sourceFile.lastUpdatedAt)
    .foldLeft(sharedDefinitionsAt)(_ max _)

  private val known = mutable.LinkedHashMap.empty[String, Known]
  // The models whose tables the statement read, and those that ran from a changed definition
  private val read = mutable.LinkedHashSet.empty[String]
  private val ran  = mutable.LinkedHashSet.empty[String]

  private def relationOf(m: BuildModel): TableName =
    val name   = TableName.parse(m.targetName)
    val schema = name.schema.orElse(engine.schema).orElse(Some("main"))
    // Without the catalog, a session that uses another database would look there
    val catalog = name
      .catalog
      .orElse(
        Option.when(WvletEngineSession.isInProcess(engine))(
          engine.catalog.getOrElse(WvletEngineSession.connectorType)
        )
      )
    TableName(catalog, schema, name.name)

  private def stateOf(m: BuildModel, g: ModelGraph): Known = known.getOrElseUpdate(
    m.name, {
      val table = findTable(relationOf(m))
      val state = BuiltModelState.of(
        m,
        table,
        definedAt(m, g),
        try
          Some(ModelBuildPlan.fingerprintOf(m, g)(using planContext))
        catch
          case NonFatal(e) =>
            debug(s"No fingerprint of ${m.name}: ${e.getMessage}")
            None
      )
      Known(m, table, state)
    }
  )

  private def isOnEngine(m: BuildModel): Boolean =
    m.spec.engine.forall(_ == engine.name) && m.spec.materialization != Materialization.View

  /** The built table to read for a reference to a model, None to run the model's query */
  def relationFor(scan: ModelScan, symbol: Symbol): Option[Relation] =
    val global = context.global
    val hook   = global.builtModelOf
    // Planning the models expands them as a build does
    global.builtModelOf = (_, _) => None
    try
      val name = scan.name.name
      for
        g <- graph
        m <- g.get(name)
        // A model that the statement's own text defines isn't the one that was built
        if isOnEngine(m) && unitOf.get(name).exists(_.sourceFile eq symbol.compilationUnit.sourceFile)
        relation <- relationFor(m, g, scan)
      yield relation
    finally
      global.builtModelOf = hook

  private def relationFor(m: BuildModel, g: ModelGraph, scan: ModelScan): Option[Relation] =
    val k = stateOf(m, g)
    k.table match
      case Some(t) if !k.state.isChanged =>
        read += m.name
        val tpe =
          if m.model.relationType.isResolved then
            m.model.relationType
          else
            t.schema
        Some(TableScan(relationOf(m), tpe, tpe.fields, scan.span))
      case _ =>
        if k.state.isChanged then
          ran += m.name
        None

  // The models upstream of a table that were edited after its build
  private def editedUpstreams(name: String, g: ModelGraph): List[String] =
    val seen                   = mutable.LinkedHashSet.empty[String]
    def visit(n: String): Unit = g
      .upstreams
      .getOrElse(n, Nil)
      .filter(seen.add)
      .foreach(visit)
    visit(name)
    seen.toList.flatMap(g.get).filter(m => isOnEngine(m) && stateOf(m, g).state.isChanged).map(_.name)

  /** One line on the built tables that the statement read, None when it involved none */
  def notice(nowMillis: Long): Option[String] =
    def ageOf(name: String): String = known(name)
      .table
      .flatMap(_.builtAtMillis)
      .map(t => s"built ${ago(nowMillis - t)}")
      .getOrElse("build time unknown")
    def plural(n: Int, s: String): String =
      if n == 1 then
        s
      else
        s"${s}s"
    val tables = read
      .toList
      .map { name =>
        val edited = graph.map(editedUpstreams(name, _)).getOrElse(Nil)
        val stale  =
          if edited.isEmpty then
            ""
          else
            s", before ${edited.mkString(", ")} changed"
        s"${name} (${ageOf(name)}${stale})"
      }
    val parts = List(
      Option.when(tables.nonEmpty)(
        s"Read built ${plural(tables.size, "table")} ${tables.mkString(", ")}"
      ),
      Option.when(ran.nonEmpty)(
        s"Ran ${ran.mkString(", ")} from the ${plural(ran.size, "definition")} changed since the build"
      )
    ).flatten
    Option.when(parts.nonEmpty)(parts.mkString(". "))

end BuiltModelReader

private[runner] object BuiltModelReader:
  /** A duration as a person tells it: `3 min ago` */
  def ago(millis: Long): String =
    val seconds = (millis / 1000).max(0L)
    if seconds < 60 then
      s"${seconds} s ago"
    else if seconds < 3600 then
      s"${seconds / 60} min ago"
    else if seconds < 48 * 3600 then
      s"${seconds / 3600} h ago"
    else
      s"${seconds / 86400} days ago"
