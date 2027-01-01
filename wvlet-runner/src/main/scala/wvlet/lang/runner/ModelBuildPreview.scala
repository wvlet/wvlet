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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.Catalog.TableName
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.PinnedModels
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.compiler.pipeline.BuildModel
import wvlet.lang.compiler.pipeline.BuiltDefinition
import wvlet.lang.compiler.pipeline.ModelBuildPlanner
import wvlet.lang.compiler.pipeline.ModelKeys
import wvlet.lang.compiler.pipeline.RefreshAction
import wvlet.lang.compiler.pipeline.SnapshotModel
import wvlet.lang.compiler.pipeline.SnapshotSQL
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.compiler.Name
import wvlet.lang.model.DataType
import wvlet.lang.model.DataType.NamedType
import wvlet.lang.api.Span
import wvlet.lang.model.expr.NameExpr
import wvlet.lang.model.expr.SingleQuoteString
import wvlet.lang.model.plan.AliasedRelation
import wvlet.lang.model.plan.RawSQL
import wvlet.lang.model.plan.Relation
import wvlet.lang.model.plan.TableRef
import wvlet.lang.model.plan.TableScan
import wvlet.lang.runner.connector.SqlConnectorProvider
import wvlet.lang.runner.engine.WvletEngineSession

import scala.collection.mutable
import scala.util.control.NonFatal

/** How the columns of a model's query differ from those of its built table */
case class ColumnChanges(
    added: List[NamedType],
    removed: List[NamedType],
    retyped: List[(NamedType, NamedType)],
    reordered: Boolean
):
  def isEmpty: Boolean = added.isEmpty && removed.isEmpty && retyped.isEmpty && !reordered

object ColumnChanges:
  /**
    * Names match as engines match them, without regard to case. `ordered` tells whether a build
    * gives the table the order of `after`
    */
  def between(
      before: List[NamedType],
      after: List[NamedType],
      ordered: Boolean = true
  ): ColumnChanges =
    def key(c: NamedType) = c.name.name.toLowerCase
    val old               = before.map(c => key(c) -> c).toMap
    val now               = after.map(c => key(c) -> c).toMap
    ColumnChanges(
      added = after.filterNot(c => old.contains(key(c))),
      removed = before.filterNot(c => now.contains(key(c))),
      retyped = after.flatMap(c => old.get(key(c)).filter(_.dataType != c.dataType).map(_ -> c)),
      reordered =
        ordered && before.map(key).filter(now.contains) != after.map(key).filter(old.contains)
    )

  /**
    * The text of a column's type. Unlike `typeDescription`, it tells any two types apart that a
    * build does: it has the time zone of a timestamp and the size of an array, also in a struct
    */
  def typeTextOf(t: DataType): String =
    t match
      case NamedType(name, fieldType) =>
        s"${name}:${typeTextOf(fieldType)}"
      case t: DataType.TimestampType =>
        t.toString
      case DataType.FixedSizeArrayType(elem, size) =>
        s"array(${typeTextOf(elem)},${size})"
      case t if t.typeParams.nonEmpty =>
        s"${t.typeName}(${t.typeParams.map(typeTextOf).mkString(",")})"
      case other =>
        other.typeDescription

end ColumnChanges

/**
  * What a build would do to a model
  *
  * @param selected
  *   Whether the build builds it. The other models are downstream of the selection
  * @param action
  *   The action of an incremental model
  * @param columns
  *   The column changes, None when the model isn't built yet or they can't be told
  * @param changedUpstreams
  *   The models it reads, directly or through others, that are known to change
  * @param errors
  *   Why its build fails: missing columns that its query reads, or columns that a snapshot's
  *   history can't take
  * @param failedUpstreams
  *   The models it reads that fail to build, so it isn't built
  * @param rows
  *   The row changes, when they were asked for and could be found
  * @param note
  *   Why its columns or rows can't be compared
  */
case class ModelPreview(
    model: BuildModel,
    selected: Boolean,
    state: BuiltModelState,
    action: Option[RefreshAction] = None,
    columns: Option[ColumnChanges] = None,
    changedUpstreams: List[String] = Nil,
    errors: List[String] = Nil,
    failedUpstreams: List[String] = Nil,
    rows: Option[RowChanges] = None,
    note: Option[String] = None
):
  def name: String = model.name

  /** Whether the model itself is known to differ from its last build */
  def isChanged: Boolean =
    state match
      case BuiltModelState.Unchanged | BuiltModelState.Unknown =>
        columns.exists(!_.isEmpty)
      case _ =>
        true

/**
  * The effect of a build on the models of a plan, compared with the tables of the last build. It
  * writes nothing
  */
case class ModelBuildPreview(models: List[ModelPreview], testErrors: List[ModelColumnError]):
  import ModelBuildPreview.*

  def get(name: String): Option[ModelPreview] = models.find(_.name == name)

  def toText: String =
    val lines = List.newBuilder[String]
    lines += "Compared with the last build:"
    models
      .filter(_.selected)
      .foreach { m =>
        val kind = m.model.spec.materialization.configName
        lines += s"  ${m.name} (${kind}): ${(statusOf(m) ++ upstreamsOf(m)).mkString(", ")}"
        lines ++= detailsOf(m).map(d => s"    ${d}")
      }
    val rest = models.filterNot(_.selected)
    if rest.nonEmpty then
      lines += "Downstream, but not selected (they stay as they are):"
      rest.foreach { m =>
        val reads =
          Option.when(m.changedUpstreams.nonEmpty)(s": reads ${m.changedUpstreams.mkString(", ")}")
        lines += s"  ${m.name}${reads.getOrElse("")}"
        lines ++= m.errors.map(e => s"    breaks on ${e}")
      }
    if testErrors.nonEmpty then
      lines += "Tests that fail:"
      lines ++= testErrors.map(e => s"  ${e.name}: ${columnMessageOf(e.error)}")
    if models.exists(m => m.selected && isUndecided(m) && m.rows.isEmpty) then
      lines +=
        "The same columns don't mean the same query: the definition that these tables were built with isn't known."
    lines.result().mkString("\n")

end ModelBuildPreview

object ModelBuildPreview:
  import ColumnChanges.typeTextOf

  private def isUndecided(m: ModelPreview): Boolean =
    m.state == BuiltModelState.Unknown && m.columns.exists(_.isEmpty)

  private def statusOf(m: ModelPreview): List[String] =
    m.state match
      case _ if m.errors.nonEmpty =>
        List("fails to build")
      case _ if m.failedUpstreams.nonEmpty =>
        List(s"can't be built, as ${m.failedUpstreams.mkString(", ")} fails")
      case BuiltModelState.NotBuilt =>
        List("not built yet")
      case BuiltModelState.DefinitionChanged =>
        List("definition changed")
      case BuiltModelState.Unchanged =>
        List("definition unchanged")
      case BuiltModelState.ColumnsChanged =>
        List("columns changed")
      case BuiltModelState.Unknown if m.columns.isDefined =>
        List("same columns")
      case BuiltModelState.Unknown =>
        List("can't be compared")

  private def upstreamsOf(m: ModelPreview): List[String] =
    if m.changedUpstreams.isEmpty || m.state == BuiltModelState.NotBuilt ||
      m.failedUpstreams.nonEmpty
    then
      Nil
    else
      List(s"downstream of ${m.changedUpstreams.mkString(", ")}")

  private def detailsOf(m: ModelPreview): List[String] =
    def column(c: NamedType) = s"${c.name.name}: ${typeTextOf(c.dataType)}"
    val columns              = m
      .columns
      .toList
      .flatMap { c =>
        c.added.map(a => s"+ ${column(a)}") ++ c.removed.map(r => s"- ${column(r)}") ++
          c.retyped
            .map((was, now) =>
              s"~ ${now.name.name}: ${typeTextOf(was.dataType)} -> ${typeTextOf(now.dataType)}"
            ) ++ Option.when(c.reordered)("~ the order of the columns")
      }
    val fails  = m.errors.nonEmpty || m.failedUpstreams.nonEmpty
    val action = m
      .action
      .filterNot(_ => fails || m.state == BuiltModelState.NotBuilt)
      .map(a => s"build: ${a.describe}")
    m.errors ++ columns ++ m.rows.toList.flatMap(rowsOf) ++ action ++ m.note

  private def rowsOf(r: RowChanges): List[String] =
    val by =
      if r.key.isEmpty then
        "as whole rows, as the model has no key"
      else
        s"by ${r.key.mkString(", ")}"
    val differences =
      if r.isEmpty && r.skipped.isEmpty then
        "no difference"
      else if r.isEmpty then
        "no difference in the compared columns"
      else
        List(
          Option.when(r.key.nonEmpty)(s"${r.changed} changed"),
          Some(s"${r.added} added"),
          Some(s"${r.removed} removed")
        ).flatten.mkString(", ")
    List(
      s"rows: ${r.before} -> ${r.after}: ${differences}",
      s"  compared ${by}; read ${r.reads.mkString(", ")}"
    ) ++ r.examples.map(e => s"  ${e}") ++
      Option.when(r.skipped.nonEmpty)(
        s"  not compared, as the type changed: ${r.skipped.mkString(", ")}"
      ) ++ r.volatileCall.map(c => s"  the query uses ${c}, so its rows can differ at every run")

  private def messageOf(e: Throwable): String = Option(e.getMessage)
    .getOrElse(e.getClass.getSimpleName)
    .linesIterator
    .nextOption()
    .getOrElse("")

  // The error without its code and the name of the model or test, which the line shows
  private def columnMessageOf(e: WvletLangException): String =
    val text = messageOf(e)
    val at   = text.indexOf("Column not found")
    val loc  = e.sourceLocation
    val from =
      if loc.position.isEmpty then
        ""
      else
        s" at ${loc.locationString}"
    s"${text.drop(at.max(0))}${from}"

  private val SnapshotColumns = Set(SnapshotModel.ValidFrom, SnapshotModel.ValidTo)

  // Why a snapshot's build can't add rows of the columns `after` to its history
  private def historyErrorOf(
      m: BuildModel,
      before: List[NamedType],
      after: List[NamedType],
      changes: ColumnChanges
  ): Option[String] = SnapshotSQL
    .columnMismatch(m.targetName, after.map(_.name.name), before.map(_.name.name))
    .orElse(
      changes
        .retyped
        .headOption
        .map((was, now) =>
          s"column ${now.name.name} is now ${typeTextOf(
              now.dataType
            )}, but the history has ${typeTextOf(was.dataType)}. Cast it in the model"
        )
    )

  /**
    * Preview a build of `plan` on `profile`. `actions` gives the actions of its incremental models
    * ([[ModelBuildPlan.dryRunActions]]). With `withRows`, also run the query of each built model
    * and compare its rows with the table's
    */
  def of(
      plan: ModelBuildPlan,
      profile: Profile,
      workEnv: WorkEnv,
      actions: Map[String, RefreshAction],
      withRows: Boolean = false
  ): ModelBuildPreview =
    val engines = PreviewEngines(profile, workEnv)
    try
      val graph       = plan.graph
      val definitions = plan.incrementalBuild(fullRefresh = false).definitions
      val errors      = plan
        .columnErrors
        .filterNot(_.isTest)
        .groupMap(_.name)(e => columnMessageOf(e.error))
        .map((k, v) => k -> v.distinct)
      val query    = PreviewQuery(plan, profile)
      val previews = mutable.LinkedHashMap.empty[String, ModelPreview]

      def upstreams(m: BuildModel)(p: ModelPreview => Boolean): List[String] =
        val found                     = mutable.LinkedHashSet.empty[String]
        val seen                      = mutable.Set.empty[String]
        def visit(name: String): Unit = graph
          .upstreams(name)
          .foreach { u =>
            if seen.add(u) then
              if previews.get(u).exists(p) then
                found += u
              visit(u)
          }
        visit(m.name)
        found.toList

      def changedUpstreams(m: BuildModel): List[String] =
        upstreams(m)(p => p.isChanged || p.errors.nonEmpty)

      def compared(m: BuildModel): ModelPreview =
        val base = ModelPreview(
          m,
          selected = true,
          BuiltModelState.Unknown,
          actions.get(m.name),
          changedUpstreams = changedUpstreams(m),
          errors = errors.getOrElse(m.name, Nil),
          failedUpstreams = upstreams(m)(_.errors.nonEmpty)
        )
        try
          val config = ModelBuildPlan.engineOf(profile, m)
          val engine = engines.of(config)
          engine.columnsOf(m.targetName) match
            case None =>
              base.copy(state = BuiltModelState.NotBuilt)
            case Some(before) =>
              val recorded = BuiltModelState.ofRecorded(
                definitions.get(m.targetName),
                engine.recordedDefinition(m.targetName)
              )
              // The table is there, so its state is known even when the query can't be planned
              val known = base.copy(state = recorded.getOrElse(BuiltModelState.Unknown))
              if base.errors.nonEmpty || base.failedUpstreams.nonEmpty then
                known
              else
                try
                  val (q, planned) = query.of(m)
                  val ctx      = planned.withPinnedModels(PinnedModels.OnlyOf(() => config.name))
                  val after    = engine.columnsOf(q)(using ctx)
                  val snapshot = m.spec.isSnapshot
                  val changes  = ColumnChanges.between(
                    if snapshot then
                      before.filterNot(c => SnapshotColumns.contains(c.name.name.toLowerCase))
                    else
                      before
                    ,
                    after,
                    engine.keepsColumnOrder && !snapshot
                  )
                  val compared = known.copy(
                    errors =
                      if snapshot then
                        historyErrorOf(m, before, after, changes).toList
                      else
                        Nil
                    ,
                    columns = Some(changes),
                    state = recorded.getOrElse(
                      if changes.isEmpty then
                        BuiltModelState.Unknown
                      else
                        BuiltModelState.ColumnsChanged
                    )
                  )
                  if !withRows then
                    compared
                  else if snapshot then
                    compared.copy(note = Some("rows: not compared, as its table is a history"))
                  else
                    rowsCompared(compared, engine, q, before, after)(using ctx)
                catch
                  case NonFatal(e) =>
                    known.copy(note = Some(s"can't tell its columns: ${messageOf(e)}"))
              end if
          end match
        catch
          case NonFatal(e) =>
            base.copy(note = Some(s"can't read the last build: ${messageOf(e)}"))
        end try
      end compared

      def rowsCompared(
          p: ModelPreview,
          engine: PreviewEngine,
          q: Relation,
          before: List[NamedType],
          after: List[NamedType]
      )(using Context): ModelPreview =
        def failed(why: String) = p.copy(note = Some(s"rows: can't be compared: ${why}"))
        try
          val target = p.model.targetName
          engine.withRowsOf(q) { (query, run) =>
            RowChanges.of(
              ComparisonSQL.tableOf(target),
              query,
              before,
              after,
              ModelKeys.keyOf(p.model.model),
              engine.castsToText
            )(run)
          } match
            case Right(changes) =>
              val (reads, volatileCall) = RowChanges.readsOf(q)
              p.copy(rows =
                Some(changes.copy(reads = (reads :+ target).distinct, volatileCall = volatileCall))
              )
            case Left(why) =>
              failed(why)
        catch
          case NonFatal(e) =>
            failed(messageOf(e))
      end rowsCompared

      plan.selected.foreach(m => previews(m.name) = compared(m))
      val selected = plan.selected.map(_.name).toSet
      plan
        .downstreamOfSelection
        .foreach { m =>
          val changed = changedUpstreams(m).filter(selected.contains)
          if changed.nonEmpty || errors.contains(m.name) then
            previews(m.name) = ModelPreview(
              m,
              selected = false,
              BuiltModelState.Unknown,
              changedUpstreams = changed,
              errors = errors.getOrElse(m.name, Nil)
            )
        }
      ModelBuildPreview(previews.values.toList, plan.columnErrors.filter(_.isTest))
    finally
      engines.close()

    end try

  end of

end ModelBuildPreview

/**
  * The queries whose rows a build of `plan` would leave in its models' tables, over the tables of
  * the last build and the sources
  */
private class PreviewQuery(plan: ModelBuildPlan, profile: Profile):

  /**
    * The query of `m` with the selected models it reads in place of their tables, which have the
    * rows of the last build. A snapshot is read as it is, since its history isn't its query's rows
    */
  def of(m: BuildModel): (Relation, Context) =
    // The columns of remote files are known only when they are read
    val typed = plan.withRemoteTypes(m.name).getOrElse(plan)
    val model = typed.graph.get(m.name).getOrElse(m)
    (bodyOf(model, typed), typed.context)

  private def bodyOf(m: BuildModel, typed: ModelBuildPlan): Relation =
    val graph    = typed.graph
    val selected = plan.selected.map(_.name).toSet
    val engine   = ModelBuildPlan.engineOf(profile, m).name

    def replacementOf(t: TableName): Option[BuildModel] = graph
      .modelAt(t)
      // A model that reads its own relation reads the rows of the last build
      .filter(n => n != m.name && selected.contains(n))
      .flatMap(graph.get)
      .filterNot(_.spec.isSnapshot)
      .map { u =>
        if ModelBuildPlan.engineOf(profile, u).name != engine then
          throw StatusCode
            .NOT_IMPLEMENTED
            .newException(s"it reads ${u.name}, which is built on another engine")
        u
      }

    def upstreamOf(r: Relation): Option[BuildModel] =
      r match
        case t: TableScan if t.pin.isEmpty && t.connectorName.isEmpty =>
          replacementOf(t.name)
        case t: TableRef if t.pin.isEmpty && t.name.fullName.split("\\.").length <= 3 =>
          replacementOf(TableName.parse(t.name.fullName))
        case _ =>
          None

    object Upstream:
      def unapply(r: Relation): Option[BuildModel] = upstreamOf(r)

    val body =
      if m.spec.isSnapshot then
        SnapshotModel.sourceOf(m.model.child)
      else
        m.model.child
    // Other than in subqueries
    def replace(q: Relation): Relation = q
      .transformOnce {
        case a @ AliasedRelation(Upstream(u), _, _, _) =>
          a.copy(child = bodyOf(u, typed))
        case r @ Upstream(u) =>
          val name =
            r match
              case t: TableRef =>
                t.name.leafName
              case _ =>
                u.name
          AliasedRelation(bodyOf(u, typed), NameExpr.fromString(name, r.span), None, r.span)
      }
      .asInstanceOf[Relation]

    replace(
      ModelBuildPlanner
        .readPersisted(body, graph)(using typed.context)
        .mapSubqueries(replace)
        .asInstanceOf[Relation]
    )

  end bodyOf

end PreviewQuery

/** Reads the built tables of an engine, and plans queries on it */
private trait PreviewEngine extends AutoCloseable:
  /** The columns of table or view `name`, or None when there is none */
  def columnsOf(name: String): Option[List[NamedType]]
  def columnsOf(q: Relation)(using Context): List[NamedType]

  /** The definition that the last build of table `name` recorded, if nothing else wrote it since */
  def recordedDefinition(name: String): Option[BuiltDefinition]

  /**
    * Calls `body` with what a `from` clause reads to get the rows of `q`, and with a function that
    * runs an SQL query and returns its values as text
    */
  def withRowsOf[A](q: Relation)(body: (String, PreviewEngine.Run) => A)(using Context): A

  /**
    * Whether values must be cast to text in SQL, as DuckDB's reader on Node.js and Native returns
    * only some types
    */
  def castsToText: Boolean = false

  /** Whether a rebuilt table has its columns in the query's order */
  def keepsColumnOrder: Boolean

private object PreviewEngine:
  type Run = String => Seq[IndexedSeq[Option[String]]]

private class PreviewEngines(profile: Profile, workEnv: WorkEnv) extends AutoCloseable:
  private val engines       = mutable.Map.empty[ConnectorConfig, PreviewEngine]
  private lazy val provider = SqlConnectorProvider(profile)
  private var usesProvider  = false

  def of(config: ConnectorConfig): PreviewEngine = engines.getOrElseUpdate(
    config,
    if WvletEngineSession.isInProcess(config) then
      InProcess(config)
    else if config.dbType == DBType.DuckDB || config.dbType == DBType.Trino then
      usesProvider = true
      Sql(config)
    else
      throw StatusCode
        .NOT_IMPLEMENTED
        .newException(s"the preview doesn't read tables of ${config.`type`}")
  )

  override def close(): Unit = CloseAll(
    (engines.values.toSeq ++ Option.when(usesProvider)(provider))*
  )

  private class InProcess(config: ConnectorConfig) extends PreviewEngine:
    private val session = WvletEngineSession(
      BuildSourceCatalog.withExistingStorage(config, workEnv.path),
      workEnv.path
    )

    override def columnsOf(name: String): Option[List[NamedType]] = session
      .tableSchema(name)
      .map(_.columnTypes)

    override def columnsOf(q: Relation)(using Context): List[NamedType] =
      session.schemaOf(q).columnTypes

    override def recordedDefinition(name: String): Option[BuiltDefinition] = session
      .recordedDefinition(name)

    override def withRowsOf[A](q: Relation)(body: (String, PreviewEngine.Run) => A)(using
        Context
    ): A =
      val name = "__wv_preview"
      session.withQueryAs(name, q) {
        body(
          name,
          sql =>
            session
              .execute(RawSQL(SingleQuoteString(sql, Span.NoSpan), Span.NoSpan), Int.MaxValue)
              .valueRows
              .map(_.map(v => Option(v).map(textOf)))
        )
      }

    private def textOf(v: Any): String =
      v match
        case s: Seq[?] =>
          s.map(textOf).mkString("[", ", ", "]")
        case m: Map[?, ?] =>
          m.map((k, x) => s"${textOf(k)}: ${textOf(x)}").mkString("{", ", ", "}")
        case other =>
          String.valueOf(other)

    // An L-Store table lists its columns by their ids, so new and retyped ones come last
    override def keepsColumnOrder: Boolean = false
    override def close(): Unit             = session.close()

  end InProcess

  private class Sql(config: ConnectorConfig) extends PreviewEngine:
    private def run(sql: String) =
      provider.getConnector(config).execute(sql)(using QueryProgressMonitor.noOp)

    // An unreachable engine is an error here, while its catalog would find no table
    private lazy val catalog =
      if !BuildSourceCatalog.hasNoTables(config) then
        run("select 1")
      BuildSourceCatalog.SqlTableCatalog(config, () => provider.getConnector(config))

    private def columnsOfSQL(sql: String): List[NamedType] =
      if config.dbType == DBType.DuckDB then
        // On Node.js and Native, the types of a result don't tell decimals, dates, and others apart
        run(s"describe ${sql}")
          .rows
          .map(_.values.map(_.getOrElse("")))
          .map(r => NamedType(Name.termName(r(0)), typeOf(r(1))))
          .toList
      else
        run(s"select * from (\n${sql}\n) as wv_columns limit 0").columns.toList

    private def typeOf(name: String): DataType =
      try
        DataType.parse(name.toLowerCase)
      catch
        case NonFatal(_) =>
          DataType.GenericType(Name.typeName(name.toLowerCase))

    override def castsToText: Boolean = config.dbType == DBType.DuckDB

    override def columnsOf(name: String): Option[List[NamedType]] =
      val schema = config
        .schema
        .getOrElse(
          if config.dbType == DBType.DuckDB then
            "main"
          else
            "default"
        )
      catalog
        .findTable(TableName.parse(name), schema)
        .map(_ => columnsOfSQL(s"select * from ${config.dbType.qualifiedName(name)}"))

    override def withRowsOf[A](
        q: Relation
    )(body: (String, PreviewEngine.Run) => A)(using Context): A = body(
      s"(\n${GenSQL.generateSQLFromRelation(q, addHeader = false).sql}\n)",
      sql => run(sql).rows.map(_.values.toIndexedSeq)
    )

    override def columnsOf(q: Relation)(using Context): List[NamedType] = columnsOfSQL(
      GenSQL.generateSQLFromRelation(q, addHeader = false).sql
    )

    // Only L-Store tables have properties
    override def recordedDefinition(name: String): Option[BuiltDefinition] = None
    override def keepsColumnOrder: Boolean                                 = true
    override def close(): Unit                                             = ()

  end Sql

end PreviewEngines
