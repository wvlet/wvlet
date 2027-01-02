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
package wvlet.lang.compiler

import wvlet.lang.access.AccessAudit
import wvlet.lang.access.AccessControl
import wvlet.lang.access.Principal
import wvlet.lang.api.StatementSecrets
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.Catalog
import wvlet.lang.compiler.lsp.CompletionItem
import wvlet.lang.compiler.lsp.CompletionProvider
import wvlet.lang.compiler.analyzer.AccessCheck
import wvlet.lang.compiler.analyzer.QualifyTableNames
import wvlet.lang.compiler.analyzer.EmptyTypeResolver
import wvlet.lang.compiler.analyzer.EngineFunctionValidator
import wvlet.lang.compiler.analyzer.RemoveUnusedQueries
import wvlet.lang.compiler.analyzer.SQLValidator
import wvlet.lang.compiler.analyzer.SymbolLabeler
import wvlet.lang.compiler.parser.ParserPhase
import wvlet.lang.compiler.typer.Typer
import wvlet.lang.compiler.planner.ExecutionPlanner
import wvlet.lang.compiler.transform.ResolveVariables
import wvlet.lang.compiler.transform.HiveRewriteFunctions
import wvlet.lang.compiler.transform.HiveRewriteUnnest
import wvlet.lang.compiler.transform.PreprocessLocalExpr
import wvlet.lang.compiler.transform.FoldReachableSeeds
import wvlet.lang.compiler.transform.RewriteExpr
import wvlet.lang.compiler.transform.TrinoRewritePivot
import wvlet.lang.model.plan.FlowDef
import wvlet.lang.model.plan.LogicalPlan
import wvlet.lang.model.plan.ModelDef
import wvlet.lang.model.plan.Relation
import wvlet.uni.log.LogLevel
import wvlet.uni.log.LogSupport

import scala.collection.immutable.ListMap
import scala.util.control.NonFatal

object Compiler extends LogSupport:

  def default(sourcePath: String): Compiler = Compiler(
    CompilerOptions(
      sourceFolders = List(sourcePath),
      workEnv = WorkEnv(sourcePath, logLevel = LogLevel.INFO)
    )
  )

  /**
    * Create a compiler with parse-only phases for syntax checking
    */
  def parseOnly(options: CompilerOptions): Compiler = Compiler(options, parseOnlyPhases)

  /**
    * Phases for text-based analysis of the source code
    */
  def analysisPhases: List[Phase] = List(
    ParserPhase,        // Parse *.wv files and create untyped plans
    ResolveVariables(), // Replace var.<name> with the values of the project's variables
    PreprocessLocalExpr, // Preprocess local expressions (e.g., backquote strings and native expressions)
    SymbolLabeler, // Assign unique Symbol to each LogicalPlan and Expression nodes, a and assign a lazy DataType
    RemoveUnusedQueries(), // Exclude unused compilation units (e.g., out of scope queries) from the following phases
    Typer,                   // Assign a concrete DataType to each LogicalPlan and Expression nodes
    QualifyTableNames,       // Write the schema that use schema chose into names without one
    AccessCheck,             // Check the principal's grants on what each statement touches
    EngineFunctionValidator, // Reject calls the target engine does not bind (wvlet engine only)
    SQLValidator()           // Validate SQL-specific patterns and emit warnings
  )

  /**
    * Phases for transforming the logical plan trees
    */
  def transformPhases: List[Phase] = List(
    RewriteExpr,          // Rewrite expressions in the logical plan
    FoldReachableSeeds,   // Start reachable's walks only at the nodes a where on origin keeps
    TrinoRewritePivot,    // Rewrite pivot to group-by for engines not supporting pivot functions
    HiveRewriteFunctions, // Rewrite functions for Hive compatibility
    HiveRewriteUnnest     // Rewrite UNNEST to LATERAL VIEW for Hive
  )

  /**
    * Generate SQL, Scala, or other code from the logical plan
    * @return
    */
  def codeGenPhases: List[Phase] = List(ExecutionPlanner)

  def allPhases: List[List[Phase]] = List(analysisPhases, transformPhases, codeGenPhases)

  def parseOnlyPhases: List[List[Phase]] = List(
    List(ParserPhase, RemoveUnusedQueries(), EmptyTypeResolver)
  )

end Compiler

case class CompilerOptions(
    sourceFolders: List[String] = List("."),
    workEnv: WorkEnv,
    // Context database catalog
    catalog: Option[String] = None,
    // context database schema
    schema: Option[String] = None,
    // Database type (e.g., DuckDB, Trino)
    dbType: DBType = DBType.DuckDB,
    // When true, type mismatches found by the Typer fail the compilation instead of being
    // reported as warning-level diagnostics
    failOnTypeErrors: Boolean = false,
    // Whether the host can run the query on another engine, so that errors can suggest one
    hasOtherEngines: Boolean = true,
    // Whether compiling may read the footers of the remote files that the context unit reaches
    typeRemoteFiles: Boolean = false,
    // Files in the source folders that define a connector's tables, which aren't queries
    schemaFiles: Seq[String] = Nil,
    // Whether to compile the units that have only queries when a query has a `test`
    compileTestQueries: Boolean = false,
    // Whether to compile the units that have only queries too, and to keep the typing errors in the
    // units instead of failing at the first one
    checksAllUnits: Boolean = false,
    // The folder whose wvlet.json declares the variables. The first source folder by default
    projectFolder: Option[String] = None,
    // The values that replace the defaults of the project's variables, as text
    variableValues: Map[String, String] = Map.empty,
    // Whether to log type errors and duplicate definitions, which the result holds anyway
    logDiagnostics: Boolean = true
):
  def withDBType(dbType: DBType): CompilerOptions = copy(dbType = dbType)

  /** Set to false in a host that has only the wvlet engine, e.g. an editor */
  def withOtherEngines(hasOtherEngines: Boolean): CompilerOptions = copy(hasOtherEngines =
    hasOtherEngines
  )

  /** Set to true only in a host that runs every unit it compiles: compiling then sends requests */
  def withTypeRemoteFiles(typeRemoteFiles: Boolean): CompilerOptions = copy(typeRemoteFiles =
    typeRemoteFiles
  )

  /** Don't compile these files, from `Profile.schemaFiles` */
  def withSchemaFiles(schemaFiles: Seq[String]): CompilerOptions = copy(schemaFiles = schemaFiles)

  /** Read the variables of the project in `folder`, for a host without source folders */
  def withProjectFolder(folder: String): CompilerOptions = copy(projectFolder = Some(folder))
  def noProjectFolder(): CompilerOptions                 = copy(projectFolder = None)

  /** Replace the defaults of the project's variables, from [[ProjectVariables.parseOverrides]] */
  def withVariableValues(values: Map[String, String]): CompilerOptions = copy(variableValues =
    values
  )

  /** Set to true in a host that runs the data tests of a project, not only its definitions */
  def withCompileTestQueries(compileTestQueries: Boolean): CompilerOptions = copy(
    compileTestQueries = compileTestQueries
  )

  /** Set to true to check a project, whose units then hold their errors and must not run */
  def withChecksAllUnits(checksAllUnits: Boolean): CompilerOptions = copy(checksAllUnits =
    checksAllUnits
  )

  def withFailOnTypeErrors(failOnTypeErrors: Boolean): CompilerOptions = copy(failOnTypeErrors =
    failOnTypeErrors
  )

  /** Set to false to compile again a project whose diagnostics the user has seen */
  def withLogDiagnostics(logDiagnostics: Boolean): CompilerOptions = copy(logDiagnostics =
    logDiagnostics
  )

end CompilerOptions

class Compiler(
    val compilerOptions: CompilerOptions,
    val phases: List[List[Phase]] = Compiler.allPhases
) extends LogSupport:

  private lazy val globalContext = newGlobalContext

  // A cache for skipping parsing the same file multiple times
  private val compilationUnitCache = CompilationUnitCache()

  // Standard-library units are built per compiler: compilation units carry mutable state
  // (symbols, resolved trees) tied to this compiler's global context, so sharing them between
  // concurrently running compilers (e.g. per-session compilers on the server) is not safe
  private lazy val presetLibraries: List[CompilationUnit] = CompilationUnit.stdLib

  // Parses a file of the standard library when a name in it is looked up
  private lazy val stdLibLoader: StdLibLoader =
    val loader = StdLibLoader(presetLibraries, globalContext.getRootContext)
    globalContext.symbolIndex.loadPresetsWith(loader.loadDefinitionsOf)
    loader

  /** Compile the whole standard library with the first query, for tests to compare with */
  private[lang] def loadWholeStdLib(): Unit = stdLibLoader.loadAll()

  // Compilation units in the given source folders (except preset-libraries)
  def localCompilationUnits: List[CompilationUnit] =
    val all = compilationUnitCache.unitsIn(compilerOptions.sourceFolders)(releaseUnit)
    if schemaFilePaths.isEmpty then
      all
    else
      // Resolve a path only when the name matches, as this runs for each query
      all.filterNot { u =>
        val f = u.sourceFile.file
        schemaFileNames(f.name) && schemaFilePaths(SourceIO.absolutePath(f.path))
      }

  private lazy val schemaFilePaths: Set[String] =
    compilerOptions.schemaFiles.map(SourceIO.absolutePath).toSet

  private lazy val schemaFileNames: Set[String] = schemaFilePaths.map(SourceIO.fileName)

  def compilationUnitsInSourcePaths = presetLibraries ++ localCompilationUnits

  /** The secrets of the files and of the statements that the session keeps */
  def secretsOfTexts: List[StatementSecrets.Values] = globalContext.secretsOfTexts

  def setDefaultCatalog(catalog: Catalog): Unit = globalContext.defaultCatalog = catalog

  /**
    * Run statements as `principal` under `accessControl`: objects it lacks `usage` on are not
    * found, and statements touching objects it lacks a privilege on fail with PERMISSION_DENIED.
    * Only for a process that runs nothing but flow stages, `checksStagesOnly` leaves the check to
    * each stage as it runs
    */
  def setAccessControl(
      principal: Principal,
      accessControl: AccessControl,
      accessAudit: AccessAudit = AccessAudit.none,
      checksStagesOnly: Boolean = false
  ): Unit = globalContext.setAccessControl(principal, accessControl, accessAudit, checksStagesOnly)

  /** Who the statements run as ([[setAccessControl]]) */
  def principal: Principal = globalContext.principal

  /** The policy that the statements run under ([[setAccessControl]]) */
  def accessControl: AccessControl = globalContext.accessControl

  /** The connection raw SQL reaches, named in access checks for `usage` on a connection */
  def setDefaultConnectionName(name: String): Unit =
    globalContext.defaultConnectionName = Some(name)

  /** The catalogs each Snowflake or Trino connection serves, from `Profile.servedCatalogs` */
  def setServedCatalogs(catalogs: Map[String, Set[String]]): Unit = globalContext.setServedCatalogs(
    catalogs
  )

  def setDefaultSchema(schema: String): Unit = globalContext.defaultSchema = schema

  /** Choose the schema of names without one, and the catalog, as `use` does */
  def useSchema(schema: String, catalog: Option[String] = None): Unit =
    globalContext.useSchema(schema)
    globalContext.chosenCatalog = catalog

  /** The schema where the connection looks up a name without a schema, if not the default one */
  def setConnectionSchema(schema: String): Unit = globalContext.connectionSchema = Some(schema)

  /**
    * Release a transient compilation unit (e.g. an in-memory LSP document snapshot) from this
    * compiler's global state, so repeated single-document compiles on a long-lived compiler do not
    * accumulate stale symbols that shadow workspace files
    */
  def releaseUnit(unit: CompilationUnit): Unit = globalContext.releaseUnit(unit)

  // The units that failed once a statement of the session replaced a definition they use
  private var brokenByStatements = Set.empty[CompilationUnit]

  /**
    * Compile a statement of the session this compiler serves. Its definitions replace those of the
    * statements before it, or none when it fails to compile, by an exception or in the result
    */
  def compileStatement(unit: CompilationUnit): CompileResult =
    unit.sessionOrder = Some(globalContext.nextStatementOrder())
    val mappings = globalContext.typeClassMappings.toMap
    forgetEditedFiles()
    // Parsed first, for the names it defines. The compilation reports the error of a failed parsing
    ParserPhase.runOn(List(unit), globalContext.getRootContext)
    val files = localCompilationUnits
    val users = earlierUsersOf(unit, files)
    // The models that use a name are typed with its definition, so type them again. Their errors are
    // for the statements that read them, but a file that failed before still fails each statement
    val typed = users.filter(u => !u.isFailed || brokenByStatements.contains(u))
    def compileWithUsers(statement: Option[CompilationUnit]): CompileResult =
      users.foreach(_.typeAgain())
      val statements = users.filter(_.sessionOrder.isDefined) ++ statement
      val result     = compileInternal(presetLibraries ++ files ++ statements, statement)
      brokenByStatements =
        brokenByStatements.filter(files.contains) -- typed ++ typed.filter(_.isFailed)
      result.copy(units = result.units.filterNot(brokenByStatements.contains))

    var isCompiled = false
    try
      val result = compileWithUsers(Some(unit))
      isCompiled = !result.hasFailures
      result
    finally
      if !isCompiled then
        releaseUnit(unit)
        globalContext.typeClassMappings ++= mappings
        if users.nonEmpty then
          compileWithUsers(None)

  end compileStatement

  // An edited file has errors of its own
  private def forgetEditedFiles(): Unit =
    brokenByStatements = brokenByStatements.filterNot(_.needsRecompile)

  // The type classes of the definitions that copies of a statement replaced
  private var mappingsBeforeCopies: Option[Map[(String, String), TypeClassMapping]] = None

  /**
    * Compile `copy`, the text of `unit` for another engine. It sees the definitions that `unit`
    * saw, and replaces none of them. The caller ends its use with [[releaseCopies]], also when it
    * failed
    */
  def compileCopyOf(unit: CompilationUnit, copy: CompilationUnit): CompileResult =
    copy.sessionOrder = unit.sessionOrder
    if mappingsBeforeCopies.isEmpty then
      mappingsBeforeCopies = Some(globalContext.typeClassMappings.toMap)
    forgetEditedFiles()
    val result = compileSingleUnit(copy)
    result.copy(units = result.units.filterNot(brokenByStatements.contains))

  /**
    * Complete the text of the statement that is being written in the session this compiler serves,
    * leaving the definitions of the session as they are
    */
  def completeStatement(text: String, offset: Int): List[CompletionItem] =
    forgetEditedFiles()
    // Files that were edited replace their type classes, which the restoration below must not undo
    if localCompilationUnits.exists(u => u.needsRecompile || u.unresolvedPlan.isEmpty) then
      try
        compileSourcePaths(contextFile = None)
      catch
        case NonFatal(e) =>
          debug(e)
    val mappings = globalContext.typeClassMappings.toMap
    try CompletionProvider.complete(text, offset, this)
    finally globalContext.typeClassMappings ++= mappings

  /** Release the copies of a statement that ran */
  def releaseCopies(copies: List[CompilationUnit]): Unit =
    copies.foreach(releaseUnit)
    mappingsBeforeCopies.foreach(globalContext.typeClassMappings ++= _)
    mappingsBeforeCopies = None

  /**
    * Release a statement of the session that ran, or keep it for the names it defines and release
    * those it replaces
    */
  def releaseStatement(unit: CompilationUnit): Unit =
    if unit.leavesNames then
      releaseReplacedStatements()
    else
      releaseUnit(unit)

  /**
    * The files compiled before and the earlier statements with models that use a name that `unit`
    * defines, also through others
    */
  private def earlierUsersOf(
      unit: CompilationUnit,
      files: List[CompilationUnit]
  ): List[CompilationUnit] =
    val statements = globalContext
      .getAllCompilationUnits
      .filter(u => u.sessionOrder.isDefined && (u ne unit) && u.leavesNames)
      .sortBy(_.sessionOrder)
    val earlier = files.filter(_.unresolvedPlan.nonEmpty) ++ statements
    if earlier.isEmpty then
      Nil
    else
      val users = UnitNames.usersOf(unit, earlier)
      // A statement with named results only keeps the definitions it was made with
      earlier.filter(u => users.contains(u) && (u.sessionOrder.isEmpty || u.definesBodies))

  /**
    * Release the statements of the session whose definitions have all been replaced by later ones.
    * A query that reads a named result has its plan, whose errors and secrets refer to the text, so
    * a statement stays while one that could read it is held
    */
  private def releaseReplacedStatements(): Unit =
    val (statements, files) = globalContext
      .getAllCompilationUnits
      .filterNot(_.isPreset)
      .partition(_.sessionOrder.isDefined)
    // The newest first, as the release of a statement ends its use of older ones
    statements
      .sortBy(-_.sessionOrder.get)
      .foldLeft(List.empty[CompilationUnit]) { (held, unit) =>
        val names = unit.replaceableNames
        // A file is typed again with each new definition, but a statement may have read it before
        def reads(u: CompilationUnit, name: Name): Boolean =
          u.readRelations.contains(name) || {
            val readers = files.filter(_.readRelations.contains(name))
            readers.nonEmpty && UnitNames.reachedFrom(u, files).exists(readers.contains)
          }
        def isReplaced(name: Name): Boolean = globalContext
          .symbolIndex
          .nextDefinitionOf(unit, name)
          .exists { next =>
            !held.exists { u =>
              u.sessionOrder.exists(_ <= next.sessionOrder.get) && reads(u, name)
            }
          }
        if names.nonEmpty && names.forall(isReplaced) then
          releaseUnit(unit)
          held
        else
          unit :: held
      }

  end releaseReplacedStatements

  /** Of `units`, those that may use what `definition` defines, themselves or through others */
  def usersOf(definition: CompilationUnit, units: List[CompilationUnit]): Set[CompilationUnit] =
    UnitNames.usersOf(definition, units)

  /** The number of compilation units this compiler holds, the standard library's included */
  def heldUnitCount: Int = globalContext.getAllContexts.size

  /**
    * Register a catalog under a connector name so queries can reference `<name>.<table>`. Engines
    * spanning multiple catalogs pass a catalogProvider so 4-part
    * `<name>.<catalog>.<schema>.<table>` references resolve against catalogs other than the
    * configured one
    */
  def addConnectorCatalog(
      name: String,
      catalog: Catalog,
      defaultSchema: String,
      catalogProvider: Option[String => Catalog] = None,
      isDefault: Boolean = false
  ): Unit =
    globalContext.connectorCatalogs(name) = ConnectorCatalogEntry(
      catalog,
      defaultSchema,
      catalogProvider,
      isDefault = isDefault
    )

  /**
    * Register a catalog whose tables the in-process wvlet engine reads, whatever engine is active
    */
  def addHostedCatalog(name: String, catalog: Catalog, defaultSchema: String): Unit = globalContext
    .addHostedCatalog(name, catalog, defaultSchema)

  /** The state that the units of this compiler share */
  private[lang] def global: GlobalContext = globalContext

  /** The context of a unit that this compiler holds */
  private[lang] def contextOf(unit: CompilationUnit): Context = globalContext.getContextOf(unit)

  def getDefaultCatalog: Catalog = globalContext.defaultCatalog
  def getDefaultSchema: String   = globalContext.defaultSchema

  private def newGlobalContext: GlobalContext =
    val global      = GlobalContext(compilerOptions)
    val rootContext = global.getContextOf(unit = CompilationUnit.empty, scope = Scope.newScope(0))
    // Need to initialize the global context before running the analysis phases
    global.init(using rootContext)
    global

  /**
    * @param sourceFolder
    *   A folder containing src and data folders
    * @return
    */
  def compile(): CompileResult = compileSourcePaths(None)

  /**
    * Compile all files in the source paths
    * @param contextFile
    * @return
    */
  def compileSourcePaths(contextFile: Option[String]): CompileResult =
    val contextUnit: Option[CompilationUnit] = contextFile.flatMap(f =>
      compilationUnitsInSourcePaths.find(_.sourceFile.fileName == f)
    )

    compileInternal(compilationUnitsInSourcePaths, contextUnit = contextUnit)

  /**
    * Compile only a single file without reading any other files. This method is useful for
    * incremental compilation or running test suites
    * @param contextUnit
    * @return
    */
  def compileSingleUnit(contextUnit: CompilationUnit): CompileResult =
    val units: List[CompilationUnit] = compilationUnitsInSourcePaths :+ contextUnit
    compileInternal(units, contextUnit = Some(contextUnit))

  def compileMultipleUnits(
      units: List[CompilationUnit],
      contextUnit: CompilationUnit
  ): CompileResult =
    val lst = compilationUnitsInSourcePaths ++ units :+ contextUnit
    compileInternal(lst, Some(contextUnit))

  def compileInternal(
      givenUnits: List[CompilationUnit],
      contextUnit: Option[CompilationUnit]
  ): CompileResult =
    globalContext.setContextUnit(contextUnit)
    val units =
      if compilerOptions.typeRemoteFiles then
        earlierUnitsWithRemoteFiles(givenUnits) ++ givenUnits
      else
        givenUnits
    val rootContext = globalContext.getRootContext

    debug(s"Compiling ${units.size} units")
    trace(
      s"CompilationUnits:\n${units
          .map { unit =>
            s"${
                if unit.needsRecompile then
                  "*"
                else
                  " "
              }${unit.sourceFile.fileName}"
          }
          .mkString("\n")}"
    )

    // reload if necessary
    var refinedUnits = units.map { unit =>
      if unit.needsRecompile || unit.isTypedWithRemoteFiles ||
        unit.compiledVariables.exists(_ != globalContext.projectVariables)
      then
        trace(s"Reloading ${unit.sourceFile.fileName} for recompilation")
        unit.reload()
      else
        unit
    }
    // Register a context for every unit up front, which also indexes the known symbols of
    // units labeled in a previous compilation run (e.g., preset standard library units shared
    // between compilers), independently of which phases run on them. Units whose known symbols
    // changed since their registration snapshot (or were reset by a reload) are re-synced
    refinedUnits.foreach { unit =>
      globalContext.getContextOf(unit)
      // The loader indexes the standard library, perhaps in another thread right now
      if !unit.isPreset then
        globalContext.symbolIndex.refresh(unit)
    }
    // The loader adds the files of the standard library that the units use
    val usesStdLib    = refinedUnits.exists(_.isPreset)
    def withoutStdLib = refinedUnits.filterNot(_.isPreset)
    if usesStdLib then
      stdLibLoader.startCompile(contextUnit)
    for
      phaseGroup <- phases
      phase      <- phaseGroup
    do
      debug(s"Running phase ${phase.name}")
      if usesStdLib then
        refinedUnits = stdLibLoader.startPhase(phase) ++ withoutStdLib
      refinedUnits = phase.runOn(refinedUnits, rootContext)
    if usesStdLib then
      refinedUnits = stdLibLoader.endCompile() ++ withoutStdLib

    // Include failed compilation units to the report
    val reportingUnits = refinedUnits.filter(!_.isFailed) ++ units.filter(_.isFailed)
    val result         = CompileResult(reportingUnits, this, rootContext, contextUnit)
    result.reportErrorsInContextUnit
    result

  end compileInternal

  /**
    * The units of earlier statements, which are in no source folder, whose definitions read remote
    * files: a statement that uses one needs the files' current columns
    */
  private def earlierUnitsWithRemoteFiles(units: List[CompilationUnit]): List[CompilationUnit] =
    val known   = units.toSet
    val earlier = globalContext
      .getAllCompilationUnits
      .filter { u =>
        !u.isPreset && !known.contains(u) && u.sourceFile.isInMemory && u.hasDefinitions &&
        (!u.isFailed || u.isTypedWithRemoteFiles)
      }
    if earlier.isEmpty then
      Nil
    else
      val remote = UnitNames.readingRemoteFiles(earlier ++ units.filterNot(_.isPreset))
      earlier.filter(remote.contains)

end Compiler

case class CompileResult(
    units: List[CompilationUnit],
    compiler: Compiler,
    context: Context,
    contextUnit: Option[CompilationUnit]
) extends LogSupport:
  def typedPlans: List[LogicalPlan] = units.map(_.resolvedPlan).filter(_.nonEmpty)

  def hasFailures: Boolean                               = units.exists(_.isFailed)
  def failureReport: ListMap[CompilationUnit, Throwable] =
    val l = ListMap.newBuilder[CompilationUnit, Throwable]
    units.filter(_.isFailed).foreach(unit => l += unit -> unit.lastError.get)
    l.result()

  def failureException: WvletLangException =
    val msg = failureReport
      .map: (unit, e) =>
        e.getMessage
      .mkString("\n")
    StatusCode.COMPILATION_FAILURE.newException(msg)

  def reportErrorsInContextUnit: Unit = contextUnit.foreach { unit =>
    if unit.isFailed then
      throw unit.lastError.get
  }

  def reportAllErrors: Unit =
    if hasFailures then
      throw failureException

  /**
    * Compile `unit` again, from the text it was compiled from, with the types that the remote files
    * it can reach have now, for a host that compiled without them and is about to run `definition`
    * of the unit, or one stage of that flow. None when what it runs reaches no remote file, or the
    * unit doesn't compile with the types
    */
  def withRemoteTypes(
      unit: CompilationUnit,
      definition: ModelDef | FlowDef | Relation,
      stage: Option[String] = None,
      compileWith: CompileWith = CompileWith.default
  ): Option[(CompileResult, CompilationUnit)] =
    // Also the units without definitions, which `from 'query.wv'` reads
    val others = context.global.getAllCompilationUnits.filterNot(u => u.isPreset || (u eq unit))
    if !UnitNames.reachesRemoteFile(unit, definition, stage, others) then
      None
    else
      // A compiler and units of its own: other parts of the units may be running
      val fresh = Compiler(
        compiler
          .compilerOptions
          .copy(
            sourceFolders = Nil,
            projectFolder = compiler
              .compilerOptions
              .projectFolder
              .orElse(compiler.compilerOptions.sourceFolders.headOption)
          )
          .withTypeRemoteFiles(true)
          .withCompileTestQueries(false)
      )
      fresh.setDefaultCatalog(compiler.getDefaultCatalog)
      fresh.setAccessControl(
        context.global.principal,
        context.global.accessControl,
        checksStagesOnly = context.global.checksStagesOnly
      )
      def copyOf(u: CompilationUnit): CompilationUnit =
        val text = u.sourceFile.getContentAsString
        val copy = CompilationUnit(SourceFile(LoadedFile(u.sourceFile.file, text)))
        copy.sessionOrder = u.sessionOrder
        copy.sourceFile.hideParametersOf(u.sourceFile)
        copy
      val typed = copyOf(unit)
      try
        val result = compileWith(fresh, () => fresh.compileMultipleUnits(others.map(copyOf), typed))
        Some(result -> typed)
      catch
        case e: WvletLangException if e.statusCode != StatusCode.QUERY_CANCELLED =>
          debug(s"Can't type the remote files of ${unit.sourceFile.fileName}: ${e.getMessage}")
          None
    end if

  end withRemoteTypes

  /**
    * Extract compilation results for a specific file name
    * @param fileName
    * @return
    */
  def inFile(fileName: String): Option[CompilationUnit] =
    units.filter(_.sourceFile.fileName == fileName).headOption

end CompileResult
