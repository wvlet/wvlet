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
package wvlet.lang.compiler.pipeline

import wvlet.lang.api.Span
import wvlet.lang.api.Span.NoSpan
import wvlet.lang.api.StatusCode
import wvlet.lang.catalog.Catalog.TableName
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.Name
import wvlet.lang.compiler.analyzer.TableBindings
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.compiler.transform.FlowCheck
import wvlet.lang.model.DataType
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.*

import scala.collection.mutable

/** How `wvlet build` persists a model */
enum Materialization(val configName: String):
  /** Inlined into the queries that reference it (the default, and the behavior of plain models) */
  case Ephemeral extends Materialization("ephemeral")

  /** Persisted as a view (create-or-replace) */
  case View extends Materialization("view")

  /** Persisted as a table, replaced on every build */
  case Table extends Materialization("table")

  /**
    * Persisted as a table that a build refreshes only when its sources changed, recording its
    * refresh state in the table's properties
    */
  case Incremental extends Materialization("incremental")

  /**
    * Persisted as the history of the model's rows, one row per version ([[SnapshotModel]]). A build
    * adds to it and never replaces it
    */
  case Snapshot extends Materialization("snapshot")

object Materialization:
  def fromName(name: String): Option[Materialization] = values.find(_.configName == name)

/**
  * The validated `with { }` config of a model
  *
  * @param materialization
  *   How the model is persisted
  * @param schema
  *   Target schema (`schema:`), or None for the current schema of the profile
  * @param alias
  *   Target relation name (`alias:`), or None for the model name
  * @param engine
  *   Profile connector to build the model on (`engine:` or `model m in <connector>`), or None for
  *   the default engine
  * @param stageConfig
  *   Flow stage keys (retries, timeout, ...) passed through to the model's build stage
  * @param warnsOnTestFailure
  *   Whether a failed data test of the model is only a warning (`test_severity: 'warn'`)
  * @param snapshot
  *   How a `snapshot` model finds changed rows
  */
case class ModelBuildSpec(
    materialization: Materialization,
    schema: Option[String],
    alias: Option[String],
    engine: Option[String],
    stageConfig: List[ConfigItem],
    warnsOnTestFailure: Boolean = false,
    snapshot: SnapshotConfig = SnapshotConfig()
):
  def isMaterialized: Boolean = materialization != Materialization.Ephemeral

  def isIncremental: Boolean = materialization == Materialization.Incremental

  def isSnapshot: Boolean = materialization == Materialization.Snapshot
  def isView: Boolean     = materialization == Materialization.View

  /** The relation name the model is persisted to */
  def targetName(modelName: String): String =
    val name = alias.getOrElse(modelName)
    schema.map(s => s"${s}.${name}").getOrElse(name)

object ModelBuildSpec:
  private val materializationKeys = Set(
    "materialized",
    "schema",
    "alias",
    "engine",
    "test_severity"
  )

  /**
    * Flow stage keys a model passes through to its build stage. Activity-only keys (concurrency,
    * retry_uncertain, ...) are excluded, as a model build is a single SQL statement
    */
  private val stageKeys = Set("retries", "timeout", "retry_delay", "backoff", "max_retry_delay")

  val allowedKeys: Set[String] = materializationKeys ++ stageKeys ++ SnapshotConfig.keys

  /** Whether a build persists the model. Doesn't check the rest of its config, unlike [[of]] */
  def isMaterialized(m: ModelDef): Boolean = m
    .config
    .filter(_.key.unquotedValue == "materialized")
    .map(_.value)
    .exists {
      case s: StringLiteral =>
        s.unquotedValue != Materialization.Ephemeral.configName
      case n: NameExpr =>
        n.fullName != Materialization.Ephemeral.configName
      case _ =>
        true
    }

  private def invalid(msg: String, m: ModelDef, span: Span)(using ctx: Context) = StatusCode
    .INVALID_MODEL_CONFIG
    .newException(s"model ${m.name.name}: ${msg}", ctx.sourceLocationAt(span))

  /**
    * Validate the `with { }` config of a model. Unknown keys, values of the wrong type, unknown
    * materializations, and materialized models with parameters are compile errors
    */
  def of(m: ModelDef)(using ctx: Context): ModelBuildSpec =
    def nameValue(item: ConfigItem): String =
      item.value match
        case s: StringLiteral =>
          s.unquotedValue
        case n: NameExpr =>
          n.fullName
        case other =>
          throw invalid(s"${item.key.unquotedValue} must be a name or a string", m, other.span)

    def nameValues(item: ConfigItem): List[String] =
      item.value match
        case a: ArrayConstructor =>
          a.values.map(v => nameValue(item.copy(value = v)))
        case _ =>
          List(nameValue(item))

    var materialization: Materialization = Materialization.Ephemeral
    var snapshot                         = SnapshotConfig()
    var schema: Option[String]           = None
    var alias: Option[String]            = None
    var engine: Option[String]           = None
    var warnsOnTestFailure               = false
    val stageConfig                      = List.newBuilder[ConfigItem]
    m.config
      .foreach { item =>
        item.key.unquotedValue match
          case "materialized" =>
            val name = nameValue(item)
            materialization = Materialization
              .fromName(name)
              .getOrElse(
                throw invalid(
                  s"unknown materialization '${name}'. Use one of: ${Materialization
                      .values
                      .map(_.configName)
                      .mkString(", ")}",
                  m,
                  item.span
                )
              )
          case "schema" =>
            schema = Some(nameValue(item))
          case "alias" =>
            alias = Some(nameValue(item))
          case "engine" =>
            engine = Some(nameValue(item))
          case "test_severity" =>
            warnsOnTestFailure =
              nameValue(item) match
                case "warn" =>
                  true
                case "error" =>
                  false
                case other =>
                  throw invalid(
                    s"unknown test_severity '${other}'. Use 'error' or 'warn'",
                    m,
                    item.span
                  )
          case SnapshotConfig.UpdatedAt =>
            snapshot = snapshot.withUpdatedAt(nameValue(item))
          case SnapshotConfig.Compare =>
            snapshot = snapshot.withCompare(nameValues(item))
          case SnapshotConfig.DeletedRows =>
            snapshot = snapshot.withCloseDeleted(
              nameValue(item) match
                case "close" =>
                  true
                case "ignore" =>
                  false
                case other =>
                  throw invalid(
                    s"unknown deleted_rows '${other}'. Use 'close' or 'ignore'",
                    m,
                    item.span
                  )
            )
          case k if stageKeys.contains(k) =>
            FlowCheck.checkStageSetting(item)
            stageConfig += item
          case k =>
            throw invalid(
              s"unknown config key '${k}'. Allowed keys: ${allowedKeys
                  .toList
                  .sorted
                  .mkString(", ")}",
              m,
              item.span
            )
      }
    val pinned = m.connector.map(_.fullName)
    (engine, pinned) match
      case (Some(e), Some(p)) if e != p =>
        throw invalid(s"engine '${e}' conflicts with `in ${p}`. Keep one of them", m, m.span)
      case _ =>
    val spec = ModelBuildSpec(
      materialization,
      schema,
      alias,
      engine.orElse(pinned),
      stageConfig.result(),
      warnsOnTestFailure,
      snapshot
    )
    m.config
      .find(i => !spec.isSnapshot && SnapshotConfig.keys.contains(i.key.unquotedValue))
      .foreach(i =>
        throw invalid(s"${i.key.unquotedValue} applies only to materialized: 'snapshot'", m, i.span)
      )
    if snapshot.updatedAt.nonEmpty && snapshot.compare.nonEmpty then
      throw invalid("updated_at and compare are two ways to find changes. Keep one", m, m.span)
    if spec.isMaterialized && m.params.nonEmpty then
      throw invalid(
        s"a model with parameters cannot be materialized as ${materialization.configName}",
        m,
        m.span
      )
    if !spec.isMaterialized && (schema.nonEmpty || alias.nonEmpty || engine.nonEmpty) then
      throw invalid(
        "schema, alias, and engine apply only to materialized models. Add materialized: 'table', 'incremental', 'snapshot', or 'view'",
        m,
        m.span
      )
    spec

  end of

end ModelBuildSpec

/**
  * A model together with its validated build config
  *
  * @param targetName
  *   The relation the model is persisted to, after `table ... in <catalog>.<schema>` bindings, so
  *   writes, downstream reads, and build checks all use the same relation
  */
case class BuildModel(model: ModelDef, spec: ModelBuildSpec, targetName: String):
  def name: String = model.name.name

/**
  * The dependency graph of the materialized models in a project. An edge points from a model to the
  * materialized models it reads, directly or through ephemeral models. The graph algorithms live in
  * [[ModelOrder]]
  *
  * @param models
  *   Materialized models by name, in definition order
  * @param upstreams
  *   Materialized upstream models of each materialized model
  * @param ephemeral
  *   Ephemeral (inlined) models by name, traversed when reading through them
  * @param inlinedViews
  *   `view` models inlined like ephemeral ones, on an engine without views
  * @param modelAt
  *   The materialized model that a build writes to a relation
  * @param upstreamsOfInlined
  *   The materialized models that an ephemeral model reads
  * @param warnsOnTestFailure
  *   Whether a failed data test of a model is only a warning
  */
case class ModelGraph(
    models: List[BuildModel],
    upstreams: Map[String, List[String]],
    ephemeral: Map[String, ModelDef] = Map.empty,
    inlinedViews: List[String] = Nil,
    modelAt: TableName => Option[String] = _ => None,
    upstreamsOfInlined: String => List[String] = _ => Nil,
    warnsOnTestFailure: String => Boolean = _ => false
):
  private val byName: Map[String, BuildModel] = models.map(m => m.name -> m).toMap

  def get(name: String): Option[BuildModel] = byName.get(name)

  /** Whether the project defines the model, of any materialization */
  def defines(name: String): Boolean = byName.contains(name) || ephemeral.contains(name)

  private def names: List[String] = models.map(_.name)

  lazy val downstreams: Map[String, List[String]] = ModelOrder.downstreams(names, upstreams)

  /**
    * Resolve dbt-style selectors: `m` selects the model, `m+` adds its downstream models, `+m` adds
    * its upstream models, and `+m+` adds both. No selector selects every model
    */
  def select(selectors: List[String]): List[BuildModel] = ModelOrder
    .select(names, upstreams, selectors)
    .flatMap(byName.get)

  /** The models in build order: every model follows the models it reads */
  def buildOrder(selected: List[BuildModel]): List[BuildModel] =
    val selectedByName = selected.map(m => m.name -> m).toMap
    ModelOrder.buildOrder(selected.map(_.name), upstreams).map(selectedByName)

  /** The ephemeral models that a build inlines into `m`, directly or through one another */
  def inlinedInto(m: ModelDef): List[ModelDef] =
    val found                    = mutable.LinkedHashMap.empty[String, ModelDef]
    def visit(d: ModelDef): Unit = d
      .child
      .traverse { case s: ModelScan =>
        ephemeral
          .get(s.name.name)
          .filterNot(e => found.contains(e.name.name))
          .foreach { e =>
            found(e.name.name) = e
            visit(e)
          }
      }
    visit(m)
    found.values.toList

  /** A dependency cycle among the materialized models, if any, with its first model repeated */
  def findCycle: Option[List[String]] = ModelOrder.findCycle(names, upstreams)

end ModelGraph

/**
  * Plans `wvlet build`: collects the materialized models of a project, derives their dependency
  * graph from model references, and turns a selection into a flow with one stage per model, so
  * builds run on the flow executor (parallelism, retries, and recorded runs)
  */
object ModelBuildPlanner:
  /** Flow name build runs are recorded under */
  val BuildFlowName = "build"

  /**
    * Build the dependency graph of the given model definitions (typically all models of a project).
    * Ephemeral models are traversed, so a model reading an ephemeral model that reads a
    * materialized model depends on the materialized one. A dependency cycle among materialized
    * models, including a model reading itself, is an error. With `inlineViews` (an engine without
    * views), `view` models built on the default engine are inlined like ephemeral models: a view
    * stores no rows, so reading its query gives the same result
    */
  def graph(allModels: List[ModelDef], inlineViews: Boolean = false)(using
      ctx: Context
  ): ModelGraph =
    val defs                                   = allModels.map(m => m.name.name -> m).toMap
    val withSpec                               = allModels.map(m => m -> ModelBuildSpec.of(m))
    def inlined(spec: ModelBuildSpec): Boolean =
      inlineViews && spec.materialization == Materialization.View && spec.engine.isEmpty
    val inlinedSpecs = withSpec.filter((_, spec) => inlined(spec))
    val inlinedViews = inlinedSpecs.map(_._1.name.name)
    val materialized = withSpec.collect {
      case (m, spec) if spec.isMaterialized && !inlined(spec) =>
        BuildModel(m, spec, boundTarget(m, spec))
    }
    materialized
      .groupBy(_.name)
      .collect {
        case (name, ms) if ms.size > 1 =>
          throw StatusCode
            .INVALID_MODEL_CONFIG
            .newException(s"Materialized model ${name} is defined more than once")
      }
    val materializedNames = materialized.map(_.name).toSet

    // A model's persisted relation, keyed by (catalog, schema, table) with the defaults filled in.
    // Lowercased, as engines match unquoted names case-insensitively
    def relationKey(t: TableName): (String, String, String) = (
      t.catalog.getOrElse(ctx.catalog.catalogName).toLowerCase,
      t.schema.getOrElse(ctx.defaultSchema).toLowerCase,
      t.name.toLowerCase
    )
    // Models on different engines write different databases, so only one engine's writes collide
    materialized
      .groupBy(m => (m.spec.engine, relationKey(TableName.parse(m.targetName))))
      .values
      .filter(_.size > 1)
      .foreach { ms =>
        val names = ms.map(_.name).mkString(", ")
        val dup   = ms(1)
        throw StatusCode
          .INVALID_MODEL_CONFIG
          .newException(
            s"model ${dup.name}: models ${names} persist to the same relation ${dup
                .targetName}. Set a different schema or alias",
            ctx.sourceLocationAt(dup.model.span)
          )
      }
    val modelByTarget =
      materialized.map(m => relationKey(TableName.parse(m.targetName)) -> m.name).toMap
    def modelAt(t: TableName): Option[String] = modelByTarget.get(relationKey(t))
    // An inlined view has no relation to read, so a read by its relation name must name the model
    val inlinedByTarget =
      inlinedSpecs
        .map((m, spec) => relationKey(TableName.parse(boundTarget(m, spec))) -> m.name.name)
        .toMap
    def checkNotInlinedView(t: TableName, owner: String): Unit = inlinedByTarget
      .get(relationKey(t))
      .filter(_ != owner)
      .foreach { v =>
        throw StatusCode
          .INVALID_MODEL_CONFIG
          .newException(
            s"model ${owner} reads ${t
                .fullName}, the relation of view model ${v}, which the wvlet engine inlines because it has no views. Read it as `from ${v}`, or build views with -t duckdb or another connector"
          )
      }

    // A model reading its own relation by table name reads the last build's rows; not a cycle
    def referencedModels(owner: String, q: LogicalPlan): List[String] =
      val refs = List.newBuilder[String]
      q.traverse {
        case s: ModelScan =>
          refs += s.name.name
        // `from main.m` names a model by its persisted relation, not by the model's name
        case s: TableScan if s.pin.isEmpty && s.connectorName.isEmpty =>
          checkNotInlinedView(s.name, owner)
          modelAt(s.name).filter(_ != owner).foreach(refs += _)
        case r: TableRef if r.pin.isEmpty && r.name.fullName.split("\\.").length <= 3 =>
          checkNotInlinedView(TableName.parse(r.name.fullName), owner)
          modelAt(TableName.parse(r.name.fullName)).filter(_ != owner).foreach(refs += _)
      }
      refs.result().distinct

    def upstreamsOf(m: ModelDef): List[String] = ModelOrder.upstreamsOf(
      referencedModels(m.name.name, m.child),
      materializedNames.contains,
      n => defs.get(n).map(d => referencedModels(m.name.name, d.child))
    )

    val g = ModelGraph(
      materialized,
      materialized.map(m => m.name -> upstreamsOf(m.model)).toMap,
      defs.filterNot((name, _) => materializedNames.contains(name)),
      inlinedViews,
      modelAt = modelAt,
      upstreamsOfInlined = n => defs.get(n).map(upstreamsOf).getOrElse(Nil),
      warnsOnTestFailure =
        withSpec
          .collect {
            case (m, spec) if spec.warnsOnTestFailure =>
              m.name.name
          }
          .toSet
    )
    // Reject every cycle, whatever the selection: a model on a cycle cannot be built from scratch,
    // and building part of a cycle would read a stale relation of the rest
    g.findCycle
      .foreach { cycle =>
        throw StatusCode.RECURSIVE_MODEL_REFERENCE.newException(ModelOrder.cycleMessage(cycle))
      }
    g

  end graph

  /**
    * Rewrite a model body so references to materialized models read their persisted relations. The
    * scan keeps the model's static type: the persisted relation is never looked up in the live
    * catalog. Ephemeral models are inlined here (as SQL generation would do), so materialized
    * models they read are also replaced. A relation that replaces a model keeps the model's name,
    * so that its columns can be qualified by it (`stg_orders.customer_id`)
    */
  def readPersisted(q: Relation, graph: ModelGraph)(using Context): Relation =
    def loop(r: Relation, inlining: Set[String]): Relation = replace(
      r.mapSubqueries(replace(_, inlining)).asInstanceOf[Relation],
      inlining
    )

    // GenSQL binds the arguments and the defaults. A model that reads no materialized one is left to
    // it, and so is one pinned to another connector than its tables, which can't run
    def withArguments(s: ModelScan): Option[Relation] =
      val upstreams = graph.upstreamsOfInlined(s.name.name).flatMap(graph.get)
      if upstreams.nonEmpty &&
        s.connector.forall(c => upstreams.forall(_.spec.engine.forall(_ == c)))
      then
        GenSQL.expandReading(s, m => graph.get(m.name.name).map(persistedScan(_, m.span)))
      else
        None

    // Other than in subqueries
    def replace(r: Relation, inlining: Set[String]): Relation =
      val repeated = GenSQL.repeatedModelScans(r)

      def replaced(s: ModelScan): Option[Relation] =
        val name = s.name.name
        graph.get(name) match
          case Some(target) =>
            Some(persistedScan(target, s.span))
          case None if s.modelArgs.isEmpty && !inlining.contains(name) =>
            graph
              .ephemeral
              .get(name)
              .flatMap { md =>
                if md.params.isEmpty then
                  Some(loop(md.child.body, inlining + name))
                else
                  withArguments(s)
              }
          case None =>
            withArguments(s)

      def named(s: ModelScan, r: Relation): Relation =
        r match
          case t: TableScan if t.name.name == s.name.name =>
            t
          case _ if repeated.exists(_ eq s) =>
            r
          case _ =>
            AliasedRelation(r, NameExpr.fromString(s.name.name, s.span), None, s.span)

      r.transformOnce {
          case a @ AliasedRelation(s: ModelScan, _, _, _) =>
            // The user's alias takes the place of the model's name
            a.copy(child = replaced(s).getOrElse(s))
          case s: ModelScan =>
            replaced(s).map(named(s, _)).getOrElse(s)
        }
        .asInstanceOf[Relation]

    end replace
    loop(q, Set.empty)

  end readPersisted

  /** The rows that a build wrote for a model */
  def persistedScan(m: BuildModel, span: Span): TableScan =
    val tpe = m.model.relationType
    TableScan(TableName.parse(m.targetName), tpe, tpe.fields, span)

  private def targetExpr(name: String): QualifiedName =
    name.split("\\.").toList.map(n => UnquotedIdentifier(n, NoSpan)) match
      case head :: tail =>
        tail.foldLeft(head: QualifiedName)((q, n) => DotRef(q, n, DataType.UnknownType, NoSpan))
      case Nil =>
        throw StatusCode.INVALID_ARGUMENT.newException("empty target name")

  /**
    * The relation a model is persisted to. A `table` declaration bound to a location already pins
    * where writes land, so the model follows it, and a conflicting schema/alias is an error
    */
  private def boundTarget(m: ModelDef, spec: ModelBuildSpec)(using ctx: Context): String =
    if spec.schema.nonEmpty || spec.alias.nonEmpty then
      TableBindings
        .declaredBindingOf(m.name.name)
        .foreach { case (c, s) =>
          throw StatusCode
            .INVALID_MODEL_CONFIG
            .newException(
              s"model ${m
                  .name
                  .name}: schema/alias conflict with the table declaration bound to ${c}.${s}. Remove one of them",
              ctx.sourceLocationAt(m.span)
            )
        }
    val name = spec.targetName(m.name.name)
    TableBindings.declarationFor(name).flatMap(_.boundName).map(_.fullName).getOrElse(name)

  /**
    * The statement persisting a model: `save to <target>`, `save as view <target>`, or for a
    * snapshot, the update of its history
    */
  def saveStatement(m: BuildModel, graph: ModelGraph)(using Context): Save =
    val body   = readPersisted(m.model.child, graph)
    val target = targetExpr(m.targetName)
    m.spec.materialization match
      case Materialization.View =>
        CreateView(target, replace = true, body, m.model.span)
      case Materialization.Snapshot =>
        SaveSnapshot(
          SnapshotModel.sourceOf(body),
          target,
          m.name,
          ModelKeys.keyOf(m.model),
          m.spec.snapshot,
          m.model.span
        )
      case _ =>
        SaveTo(body, target, Nil, m.model.span)

  /**
    * Plan a build of the selected models as a flow: one stage per model, each depending on the
    * selected models it reads. Unselected upstream models are read from their persisted relations
    */
  def toFlow(graph: ModelGraph, selected: List[BuildModel])(using ctx: Context): FlowDef =
    val names  = selected.map(_.name).toSet
    val stages = graph
      .buildOrder(selected)
      .map { m =>
        StageDef(
          name = Name.termName(m.name),
          inputRefs = Nil,
          dependsOn = graph
            .upstreams(m.name)
            .filter(names.contains)
            .map(n => UnquotedIdentifier(n, NoSpan)),
          trigger = None,
          config = m.spec.stageConfig,
          body = Some(saveStatement(m, graph)),
          span = m.model.span,
          engine = m.spec.engine.map(e => UnquotedIdentifier(e, NoSpan))
        )
      }
    FlowDef(Name.termName(BuildFlowName), None, Nil, Nil, stages, NoSpan)

end ModelBuildPlanner
