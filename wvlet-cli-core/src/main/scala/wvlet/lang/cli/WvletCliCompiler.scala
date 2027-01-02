package wvlet.lang.cli

import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.FolderCheck
import wvlet.lang.compiler.Symbol
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.engine.catalog.S3Settings
import wvlet.lang.runner.ModelBuildPlan
import wvlet.lang.runner.engine.WvletEngineSession
import wvlet.uni.log.LogSupport

/**
  * Compiler frontend of the npm and Native `wvlet`. It compiles with the dialect, catalog, and
  * schema of the profile's default engine, without connecting to it: the JVM CLI's `WvletCompiler`
  * also reads table schemas through the JVM connectors. This shared core works on JVM, Node.js, and
  * Native.
  *
  * @param profile
  *   the resolved profile. The single-argument constructor uses the one `opt` selects, with DuckDB
  *   SQL when neither `-t` nor `-p` is given
  */
class WvletCliCompiler(opt: WvletCliCompileOption, profile: Profile) extends LogSupport:

  def this(opt: WvletCliCompileOption) = this(opt, opt.resolveProfile(Profile.defaultDuckDBProfile))

  private def engine = profile.defaultEngine

  private def createCompiler(
      checksFolder: Boolean = false,
      engineSession: Option[WvletEngineSession] = None
  ): Compiler =
    val options = CompilerOptions(
      sourceFolders = List(opt.workFolder),
      workEnv = WorkEnv(opt.workFolder),
      catalog = engine.catalog,
      schema = engine.schema,
      dbType = engine.dbType,
      failOnTypeErrors = opt.strict,
      schemaFiles = profile.schemaFiles,
      variableValues = opt.variableValues
    )
    val compiler =
      if checksFolder then
        Compiler(
          options
            .copy(sourceFolders = Nil, logDiagnostics = false)
            .withProjectFolder(opt.workFolder)
            .withFailOnTypeErrors(true)
            .withChecksAllUnits(true),
          List(Compiler.analysisPhases)
        )
      else
        Compiler(options)
    engineSession match
      case Some(session) =>
        ModelBuildPlan.setSourceCatalog(compiler, session.catalog)
        session.registerHostedCatalogs(compiler)
      case None if WvletEngineSession.isInProcess(engine) =>
        WvletEngineSession.typeFilesWithEngine(
          compiler,
          opt.workFolder,
          WvletEngineSession.readsBinaryAsString(engine),
          S3Settings.of(engine)
        )
        // Their tables are on a server, which a check of a folder doesn't ask
        if !checksFolder then
          WvletEngineSession.registerHostedCatalogs(compiler, engine)
      case None =>
    compiler

  end createCompiler

  private def compileInternal(inputUnit: CompilationUnit): Context =
    val compiler      = createCompiler()
    val compileResult = compiler.compileSingleUnit(inputUnit)
    compileResult.reportAllErrors
    compileResult
      .context
      .withCompilationUnit(inputUnit)
      // Disable debug path as we can't run tests in plain SQL
      .withDebugRun(false)
      .newContext(Symbol.NoSymbol)

  def generateSQL: String =
    val inputUnit = opt.inputUnit
    val ctx       = compileInternal(inputUnit)
    GenSQL.generateSQL(inputUnit)(using ctx)

  /**
    * Compile for execution: unlike [[generateSQL]], the debug path stays enabled so `test` and
    * `debug` statements are planned and evaluated by the runner. The source tables of
    * `engineSession`, the session that runs the query, type the query and the models it reads, as
    * they do in a build.
    */
  def compileForRun(engineSession: Option[WvletEngineSession]): (CompilationUnit, Context) =
    val inputUnit     = opt.inputUnit
    val compiler      = createCompiler(engineSession = engineSession)
    val compileResult = compiler.compileSingleUnit(inputUnit)
    compileResult.reportAllErrors
    val ctx = compileResult
      .context
      .withCompilationUnit(inputUnit)
      .withDebugRun(true)
      .newContext(Symbol.NoSymbol)
    (inputUnit, ctx)

  /**
    * Check every `.wv` file of the working folder and below. It reads only files, and connects to
    * none of the profile's connectors
    */
  def checkFolder: FolderCheck = FolderCheck.check(
    opt.workFolder,
    profile.schemaFiles,
    () => createCompiler(checksFolder = true)
  )

end WvletCliCompiler
