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
import wvlet.lang.catalog.Catalog
import wvlet.lang.catalog.Catalog.TableName
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.CompileResult
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.SourceIO
import wvlet.lang.compiler.Symbol
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.WvletProject
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.compiler.pipeline.BuildModel
import wvlet.lang.compiler.pipeline.IncrementalBuild
import wvlet.lang.compiler.pipeline.IncrementalModel
import wvlet.lang.compiler.pipeline.IncrementalState
import wvlet.lang.compiler.pipeline.RefreshAction
import wvlet.lang.api.v1.flow.StageState
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.compiler.pipeline.ModelBuildPlanner
import wvlet.lang.compiler.pipeline.ModelBuildSpec
import wvlet.lang.compiler.pipeline.ModelKeys
import wvlet.lang.compiler.pipeline.ModelOrder
import wvlet.lang.compiler.pipeline.ModelGraph
import wvlet.lang.compiler.typer.ColumnNotFound
import wvlet.lang.model.plan.FlowDef
import wvlet.lang.model.plan.ModelDef
import wvlet.lang.runner.engine.WvletEngineSession

import scala.collection.mutable

/**
  * The models of a work folder, planned for `wvlet build`. Shared by the JVM build (which runs the
  * flow on the flow executor) and the sequential [[ModelBuilder]] of the npm and Native CLIs
  *
  * @param unit
  *   The compilation unit the build flow runs in
  * @param graph
  *   Dependency graph of the materialized models
  * @param selected
  *   Selected models in build order
  * @param flow
  *   The build flow: one stage per selected model
  * @param unitOf
  *   The compilation unit that defines each model
  * @param typesFiles
  *   Whether the in-process engine types the files that the models read
  */
case class ModelBuildPlan(
    unit: CompilationUnit,
    compileResult: CompileResult,
    graph: ModelGraph,
    selected: List[BuildModel],
    flow: FlowDef,
    unitOf: Map[String, CompilationUnit],
    typesFiles: Boolean
):
  def context: Context = compileResult.context.withCompilationUnit(unit).newContext(Symbol.NoSymbol)

  /**
    * A plan of the selected model `name` alone, with the types that the remote files it reads have
    * now. None when it reads none. Asked right before the model is built: planning sends no request
    */
  def withRemoteTypes(name: String): Option[ModelBuildPlan] =
    for
      unit <- unitOf.get(name)
      if typesFiles
      m           <- graph.get(name)
      (result, _) <- compileResult.withRemoteTypes(unit, m.model)
      if !result.hasFailures
    yield ModelBuildPlan.of(result, List(name), typesFiles)

  /** Materialized models the selection reads but does not build */
  def unselectedUpstreams: List[BuildModel] =
    val names = selected.map(_.name).toSet
    selected
      .flatMap(m => graph.upstreams(m.name))
      .distinct
      .filterNot(names.contains)
      .flatMap(graph.get)

  /** The SQL statements of each selected model, in build order */
  def sqlStatements: List[(BuildModel, List[String])] = sqlStatementsOf(selected)

  private def sqlStatementsOf(models: List[BuildModel]): List[(BuildModel, List[String])] =
    given ctx: Context = context
    models.map { m =>
      m -> GenSQL.generateSaveSQL(ModelBuildPlanner.saveStatement(m, graph), ctx)
    }

  /**
    * The selected `incremental` models, each with the fingerprint of its build statements, and
    * whether `--full-refresh` rebuilds them
    */
  def incrementalBuild(fullRefresh: Boolean): IncrementalBuild =
    given Context = context
    val models    = sqlStatementsOf(selected.filter(_.spec.isIncremental)).map {
      case (m, statements) =>
        val key = ModelKeys.keyOf(m.model)
        // A changed key changes how the table is applied: rebuild it
        val fingerprint = IncrementalState.fingerprintOf(
          statements ++ Option.when(key.nonEmpty)(s"key: ${key.mkString(", ")}")
        )
        val hasReaders = graph.downstreams(m.name).exists(graph.get(_).exists(_.spec.isIncremental))
        m.targetName -> IncrementalModel(m.name, m.targetName, fingerprint, key, hasReaders)
    }
    IncrementalBuild(models.toMap, fullRefresh)

  /**
    * The action a build would take for each selected `incremental` model, by model name, without
    * building: a model reads the change of an upstream model the build refreshes incrementally, and
    * counts one the build rebuilds as rebuilt
    */
  def dryRunActions(
      profile: Profile,
      workEnv: WorkEnv,
      fullRefresh: Boolean
  ): Map[String, RefreshAction] =
    val build     = incrementalBuild(fullRefresh)
    given Context = context
    if build.isEmpty then
      Map.empty
    else
      val sessions = mutable.Map.empty[ConnectorConfig, WvletEngineSession]
      val upstream = mutable.Map.empty[String, RefreshAction]
      try
        selected
          .flatMap { m =>
            val config  = ModelBuildPlan.engineOf(profile, m)
            val session =
              Option.when(WvletEngineSession.isInProcess(config))(
                sessions.getOrElseUpdate(config, WvletEngineSession(config, workEnv.path))
              )
            val action = build
              .modelOf(m.targetName)
              .map { model =>
                session match
                  case Some(s) =>
                    s.refreshOf(
                        ModelBuildPlanner.readPersisted(m.model.child, graph),
                        model,
                        build,
                        upstream.toMap
                      )
                      ._1
                  case None =>
                    RefreshAction.Full(s"no change feed on ${config.`type`}")
              }
            if !action.contains(RefreshAction.NoData) then
              session.foreach(s =>
                upstream(s.tableKey(m.targetName).toLowerCase) = action.getOrElse(
                  // A snapshot's table is changed, not replaced, once it exists
                  if m.spec.isSnapshot && s.hasTable(m.targetName) then
                    RefreshAction.Incremental(None)
                  else
                    RefreshAction.Full("rebuilt")
                )
              )
            action.map(m.name -> _)
          }
          .toMap
      finally sessions.values.foreach(_.close())
      end try
    end if

  end dryRunActions

  /**
    * The build result with the action of each incremental model that was built: the one its engine
    * session recorded, or a full rebuild on an engine without a change feed. `engineOf` gives the
    * connector a model was built on
    */
  def withRefreshActions(
      result: FlowExecutionResult,
      actions: Map[String, RefreshAction],
      engineOf: BuildModel => ConnectorConfig
  ): FlowExecutionResult =
    val incremental = selected.filter(_.spec.isIncremental).map(m => m.name -> m).toMap
    result.copy(stageResults =
      result
        .stageResults
        .map { r =>
          incremental.get(r.name).filter(_ => r.state == StageState.Success) match
            case Some(m) =>
              val action = actions.getOrElse(
                m.targetName,
                RefreshAction.Full(s"no change feed on ${engineOf(m).`type`}")
              )
              r.copy(action = Some(action.describe))
            case None =>
              r
        }
    )

  /**
    * A warning when selected snapshot models are kept where their history gets lost: the disposable
    * `target` folder of the build's default storage, or an in-memory DuckDB database
    */
  def snapshotStorageWarning(profile: Profile, workEnv: WorkEnv): Option[String] =
    val default                                    = SourceIO.absolutePath(workEnv.lstoreFolder)
    def atRisk(c: ConnectorConfig): Option[String] =
      c.`type`.toLowerCase match
        case "wvlet" if c.properties.get("lstoreSchemas").contains(default) =>
          Some(s"in ${default}, a folder that is safe to delete for every other model")
        case "duckdb" if !c.properties.contains("path") =>
          Some("in an in-memory database, which is gone when this command ends")
        case _ =>
          None
    val risks = selected
      .filter(_.spec.isSnapshot)
      .flatMap(m => atRisk(ModelBuildPlan.engineOf(profile, m)).map(_ -> m.name))
    Option.when(risks.nonEmpty)(
      risks
        .groupMap(_._1)(_._2)
        .map((where, models) =>
          s"The history of ${models.mkString(
              ", "
            )} is kept ${where}. A lost history can't be rebuilt"
        )
        .mkString("", ". ", ". Set lstore, lstoreSchemas, or a DuckDB path in a profile to keep it")
    )

  /**
    * Fail when the selection reads a materialized model that is neither selected nor built yet.
    * `isBuilt` tells whether a model's target relation is readable on its engine
    */
  def checkUpstreamsBuilt(isBuilt: BuildModel => Boolean): Unit =
    val missing = unselectedUpstreams.filterNot(isBuilt)
    if missing.nonEmpty then
      throw StatusCode
        .MODEL_NOT_FOUND
        .newException(
          s"Upstream models are not built yet: ${missing
              .map(_.name)
              .mkString(", ")}. Build them first, or add their upstream with +<model>"
        )

end ModelBuildPlan

object ModelBuildPlan:

  /** The connector of `profile` that model `m` is built on: its `engine:`, or the default engine */
  def engineOf(profile: Profile, m: BuildModel): ConnectorConfig = m
    .spec
    .engine
    .map { name =>
      profile
        .connectors
        .find(_.name == name)
        .getOrElse(
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(s"Connector '${name}' of model ${m.name} is not defined in the profile")
        )
    }
    .getOrElse(profile.defaultEngine)

  /**
    * Compile the work folder and plan a build of the selected models on `profile`, whose default
    * engine types the tables and files they read. A selected model that reads a column its source
    * doesn't have fails here, before anything runs
    */
  def planOn(
      profile: Profile,
      workFolder: String,
      workEnv: WorkEnv,
      selectors: List[String]
  ): ModelBuildPlan =
    val engine = profile.defaultEngine
    BuildSourceCatalog.withCatalogOf(profile, workEnv) { sources =>
      plan(
        workFolder,
        workEnv,
        selectors,
        engine.dbType,
        inProcess = WvletEngineSession.isInProcess(engine),
        binaryAsString = WvletEngineSession.readsBinaryAsString(engine),
        schemaFiles = profile.schemaFiles,
        sources = sources,
        defaultSchema = engine.schema
      )
    }

  /**
    * Compile the work folder and plan a build of the selected models. `sources` types the tables
    * that they read, and without it, the wvlet engine types the data files they read when it runs
    * `inProcess`, rather than on a remote server, with its `binaryAsString`
    */
  def plan(
      workFolder: String,
      workEnv: WorkEnv,
      selectors: List[String],
      dbType: DBType,
      inProcess: Boolean = true,
      binaryAsString: Boolean = false,
      schemaFiles: Seq[String] = Nil,
      sources: Option[Catalog] = None,
      defaultSchema: Option[String] = None
  ): ModelBuildPlan =
    // Compile for the profile's engine, so the generated DDL (e.g. create or replace) fits it
    val compiler = Compiler(
      CompilerOptions(
        sourceFolders = List(workFolder),
        workEnv = workEnv,
        schema = defaultSchema,
        dbType = dbType
      ).withSchemaFiles(schemaFiles)
    )
    val typesFiles = inProcess && dbType == DBType.Wvlet
    sources match
      case Some(catalog) =>
        // The units are parsed before the typer looks up the first table
        lazy val targets = targetsOf(compiler)
        compiler.setDefaultCatalog(
          BuildSourceCatalog(catalog, t => targets.contains(relationOf(t, compiler)))
        )
      case None if typesFiles =>
        WvletEngineSession.typeFilesWithEngine(compiler, workEnv.path, binaryAsString)
      case None =>
    val compileResult = compiler.compile()
    // Surface compile errors (e.g. an invalid model config) with their own status code
    compileResult.failureReport.toList match
      case Nil           =>
      case (_, e) :: Nil =>
        throw e
      case _ =>
        throw compileResult.failureException
    of(compileResult, selectors, typesFiles)

  end plan

  /** The catalog, schema, and name of a relation on the default engine, as engines match them */
  private def relationOf(t: TableName, compiler: Compiler): (String, String, String) = (
    t.catalog.getOrElse(compiler.getDefaultCatalog.catalogName).toLowerCase,
    t.schema.getOrElse(compiler.getDefaultSchema).toLowerCase,
    t.name.toLowerCase
  )

  /** The relations that the models of the parsed units persist to on the default engine */
  private def targetsOf(compiler: Compiler): Set[(String, String, String)] =
    val targets = Set.newBuilder[(String, String, String)]
    compiler
      .localCompilationUnits
      .foreach { unit =>
        given Context = compiler.contextOf(unit)
        unit
          .unresolvedPlan
          .traverse { case m: ModelDef =>
            try
              val spec = ModelBuildSpec.of(m)
              if spec.isMaterialized && spec.engine.isEmpty then
                targets += relationOf(TableName.parse(spec.targetName(m.name.name)), compiler)
            catch
              // Planning the graph reports an invalid config
              case _: WvletLangException =>
          }
      }
    targets.result()

  /**
    * Fail when a model to build, or one inlined into it, reads a column that its input doesn't
    * have. Models of another connector are skipped, as the default engine's catalog typed them
    */
  private def checkColumns(
      graph: ModelGraph,
      selected: List[BuildModel],
      unitOf: Map[String, CompilationUnit]
  )(using Context): Unit =
    val inlined = selected
      .filter(_.spec.engine.isEmpty)
      .map(_.model)
      .flatMap(m => m :: graph.inlinedInto(m))
      .distinctBy(_.name.name)
    inlined.foreach { m =>
      unitOf
        .get(m.name.name)
        .foreach { unit =>
          unit
            .typerErrors
            .collectFirst {
              case e: ColumnNotFound if m.span.start <= e.span.start && e.span.start < m.span.end =>
                val ctx = summon[Context].withCompilationUnit(unit)
                throw StatusCode
                  .COLUMN_NOT_FOUND
                  .newException(s"model ${m.name.name}: ${e.message}", e.sourceLocation(using ctx))
            }
        }
    }

  /** Plan a build of the selected models of a compiled work folder */
  private def of(
      compileResult: CompileResult,
      selectors: List[String],
      typesFiles: Boolean
  ): ModelBuildPlan =
    val options      = compileResult.compiler.compilerOptions
    val inlinesViews = options.dbType == DBType.Wvlet
    val models       = List.newBuilder[(CompilationUnit, ModelDef)]
    compileResult
      .units
      .foreach { unit =>
        unit
          .resolvedPlan
          .traverse { case m: ModelDef =>
            models += unit -> m
          }
      }
    val allModels  = models.result()
    val nestedHint =
      if allModels.exists(!_._1.isPreset) || options.sourceFolders.exists(WvletProject.isRoot) then
        ""
      else
        s" Models in nested folders such as models/staging are found when the project's root folder has a ${WvletProject
            .ManifestFileName} (its content can be {})."
    if allModels.isEmpty then
      throw StatusCode
        .MODEL_NOT_FOUND
        .newException(
          s"No model is defined in ${options.sourceFolders.mkString(", ")}.${nestedHint}"
        )
    val unit           = allModels.head._1
    given ctx: Context = compileResult.context.withCompilationUnit(unit).newContext(Symbol.NoSymbol)
    // The wvlet engine has no views, so its builds inline view models into their readers
    val graph = ModelBuildPlanner.graph(allModels.map(_._2), inlineViews = inlinesViews)
    if graph.models.isEmpty then
      val views =
        if graph.inlinedViews.isEmpty then
          ""
        else
          s" The wvlet engine has no views, so the view models ${graph
              .inlinedViews
              .mkString(
                ", "
              )} are inlined into the models that read them; build views with -t duckdb or another connector."
      throw StatusCode
        .MODEL_NOT_FOUND
        .newException(
          s"No materialized model is found. Add a config like `model m with { materialized: 'table' } = { ... }`.${views}${nestedHint}"
        )
    ModelOrder
      .parseSelectors(selectors)
      .find(s => graph.inlinedViews.contains(s.name))
      .foreach { s =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"${s.name} is a view model, which the wvlet engine inlines into the models that read it. Select those models, or build views with -t duckdb or another connector"
          )
      }
    val selected = graph.buildOrder(graph.select(selectors))
    val unitOf   = allModels.map((u, m) => m.name.name -> u).toMap
    checkColumns(graph, selected, unitOf)
    ModelBuildPlan(
      unit,
      compileResult,
      graph,
      selected,
      ModelBuildPlanner.toFlow(graph, selected),
      unitOf = unitOf,
      typesFiles = typesFiles
    )

  end of

  /**
    * The profile of a build (and of a JVM flow run): `-p`/`--profile`, with `-t` the built-in
    * profile of that engine (e.g. `-t duckdb`), and otherwise the in-process wvlet engine.
    * In-process `wvlet` connectors without storage persist their tables in the work folder's
    * L-Store databases, one per schema (`target/lstore/<schema>`)
    */
  def resolveProfile(
      workFolder: String,
      profile: Option[String],
      targetDBType: Option[String],
      catalog: Option[String],
      schema: Option[String]
  ): Profile =
    val resolved =
      targetDBType match
        case Some(target) =>
          if profile.isDefined then
            throw StatusCode
              .INVALID_ARGUMENT
              .newException("Specify either -t (--target) or --profile")
          Profile.defaultProfileFor(DBType.fromString(target)).withEngineOverrides(catalog, schema)
        case None =>
          Profile.getProfile(profile, catalog, schema, default = Profile.defaultWvletProfile)
    withBuildStorage(resolved, workFolder)

  /**
    * [[resolveProfile]] in a project: its root is the work folder, and `catalog` and `schema` win
    * over the `target` of its `wvlet.json`
    */
  def resolveProfile(
      project: WvletProject,
      profile: Option[String],
      targetDBType: Option[String],
      catalog: Option[String],
      schema: Option[String]
  ): Profile = resolveProfile(
    project.root,
    profile,
    targetDBType,
    catalog.orElse(project.targetCatalog),
    schema.orElse(project.targetSchema)
  )

  /**
    * Give the profile's in-process `wvlet` connectors that set no storage the work folder's L-Store
    * databases, one per schema (`lstoreSchemas: target/lstore`), the default storage of builds and
    * flow runs
    */
  def withBuildStorage(profile: Profile, workFolder: String): Profile = profile.withDefaultLStore(
    SourceIO.absolutePath(WorkEnv(workFolder).lstoreFolder)
  )

end ModelBuildPlan
