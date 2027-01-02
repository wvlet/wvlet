package wvlet.lang.cli

import wvlet.lang.compiler.udf.UdfPolicy
import wvlet.lang.BuildInfo
import wvlet.lang.api.StatusCode
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.QueryTimeout
import wvlet.lang.compiler.ProjectVariables
import wvlet.lang.compiler.SourceIO
import wvlet.lang.compiler.Symbol
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.WvletProject
import wvlet.lang.compiler.codegen.CodeFormatterConfig
import wvlet.lang.compiler.codegen.WvletGenerator
import wvlet.lang.runner.ModelBuildPlan
import wvlet.lang.skill.SkillEnv
import wvlet.uni.cli.launcher.argument
import wvlet.uni.cli.launcher.option
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IO
import wvlet.uni.log.LogLevel
import wvlet.uni.log.LogSupport
import wvlet.uni.log.Logger

/**
  * Global options of every `wvlet` distribution (npm, Native, and the JVM CLI) and of the `wv` REPL
  * launcher. Constructing it applies the log levels; `--version` prints the version and ends the
  * command with [[StatusCode.EXIT_SUCCESSFULLY]].
  */
case class WvletCliGlobalOption(
    @option(prefix = "--version", description = "Display the version")
    displayVersion: Boolean = false,
    @option(prefix = "--debug", description = "Enable debug log")
    debugMode: Boolean = false,
    @option(prefix = "-l,--loglevel", description = "Log level (trace, debug, info, warn, error)")
    logLevelName: Option[String] = None,
    @option(prefix = "-L", description = "Log level for a class pattern (pattern=level)")
    logLevelPatterns: List[String] = List.empty
) extends LogSupport:

  /** The log level of query runs: `--debug` wins over `-l` */
  def logLevel: LogLevel =
    if debugMode then
      LogLevel.DEBUG
    else
      logLevelName.map(LogLevel(_)).getOrElse(LogLevel.INFO)

  /**
    * The log level of commands whose logs would print among their output: on Node.js, logs go to
    * the console instead of a log file, so only `-l` or `--debug` shows more than warnings there
    */
  def consoleLogLevel: LogLevel =
    if debugMode || logLevelName.isDefined || !FileSystem.isNode then
      logLevel
    else
      LogLevel.WARN

  def withDisplayVersion(display: Boolean): WvletCliGlobalOption = copy(displayVersion = display)
  def withDebugMode(debug: Boolean): WvletCliGlobalOption        = copy(debugMode = debug)
  def withLogLevelName(level: String): WvletCliGlobalOption      = copy(logLevelName = Some(level))
  def noLogLevelName(): WvletCliGlobalOption                     = copy(logLevelName = None)
  def withLogLevelPatterns(patterns: List[String]): WvletCliGlobalOption = copy(logLevelPatterns =
    patterns
  )

  def versionString = s"wvlet version: ${BuildInfo.version} (Built at: ${BuildInfo.builtAtString})"

  Logger("wvlet.lang.runner").setLogLevel(logLevel)

  if displayVersion then
    println(versionString)
    throw StatusCode.EXIT_SUCCESSFULLY.newException("exit successfully")

  logLevelPatterns.foreach { p =>
    p.split("=") match
      case Array(pattern, level) =>
        debug(s"Set the log level for ${pattern} to ${level}")
        Logger.setLogLevel(pattern, LogLevel(level))
      case _ =>
        error(s"Invalid log level pattern: ${p}")
  }

end WvletCliGlobalOption

/**
  * Options of script functions (`def f(...): T = native '<path>'`), for the commands that run
  * queries. Scripts run only from folders given with `--allow-udf-dir`
  */
case class WvletUdfOption(
    @option(
      prefix = "--allow-udf-dir",
      description = "Run script functions (= native '<path>') found in this folder (repeatable)"
    )
    allowUdfDirs: List[String] = List.empty,
    @option(
      prefix = "--udf-env",
      description = "Pass this environment variable to script functions (repeatable)"
    )
    udfEnv: List[String] = List.empty,
    @option(
      prefix = "--udf-launcher",
      description = "Run script functions under this command, e.g. an OS sandbox (split at spaces)"
    )
    udfLauncher: Option[String] = None
):
  def withAllowUdfDirs(dirs: List[String]): WvletUdfOption = copy(allowUdfDirs = dirs)
  def withUdfEnv(names: List[String]): WvletUdfOption      = copy(udfEnv = names)
  def withUdfLauncher(command: String): WvletUdfOption     = copy(udfLauncher = Some(command))
  def noUdfLauncher(): WvletUdfOption                      = copy(udfLauncher = None)

  /** These options as command-line arguments */
  def args: List[String] =
    allowUdfDirs.flatMap(List("--allow-udf-dir", _)) ++ udfEnv.flatMap(List("--udf-env", _)) ++
      udfLauncher.toList.flatMap(List("--udf-launcher", _))

  /** The process's policy of user-defined functions with these options */
  def policy: UdfPolicy = UdfPolicy
    .default
    .withAllowedDirs(allowUdfDirs)
    .withEnv(udfEnv)
    .withLauncher(udfLauncher.toSeq.flatMap(_.trim.split("\\s+")).filter(_.nonEmpty))

  /** Set the process's policy of user-defined functions, when any of these options is given */
  def configure(): Unit =
    if allowUdfDirs.nonEmpty || udfEnv.nonEmpty || udfLauncher.isDefined then
      UdfPolicy.configureProcess(policy)

end WvletUdfOption

/**
  * Input and profile options shared by `compile` and `run`.
  */
case class WvletCliCompileOption(
    @option(prefix = "-w", description = "Working folder (default: the current one)")
    workFolder: String = ".",
    @option(prefix = "-f,--file", description = "Read the query from this .wv or .sql file")
    file: Option[String] = None,
    @argument(description = "The query, in Wvlet")
    query: Option[String] = None,
    @option(
      prefix = "-t,--target",
      description =
        "Target engine: wvlet (in-process engine, the default for run), duckdb (the default for compile), trino, ..."
    )
    targetDBType: Option[String] = None,
    @option(
      prefix = "-p,--profile",
      description = "Profile name from profiles.json in WVLET_HOME (default: ~/.wvlet)"
    )
    profile: Option[String] = None,
    @option(prefix = "--catalog", description = "Context database catalog to use")
    catalog: Option[String] = None,
    @option(prefix = "--schema", description = "Context database schema to use")
    schema: Option[String] = None,
    @option(
      prefix = "--strict",
      description = "Fail compilation on typing errors and missing columns"
    )
    strict: Boolean = false,
    @option(
      prefix = "--var",
      description = "Set a variable of wvlet.json for this command: name=value. Can be repeated"
    )
    variables: List[String] = Nil
):
  def withWorkFolder(folder: String): WvletCliCompileOption   = copy(workFolder = folder)
  def withFile(file: String): WvletCliCompileOption           = copy(file = Some(file))
  def noFile(): WvletCliCompileOption                         = copy(file = None)
  def withQuery(query: String): WvletCliCompileOption         = copy(query = Some(query))
  def noQuery(): WvletCliCompileOption                        = copy(query = None)
  def withTargetDBType(dbType: String): WvletCliCompileOption = copy(targetDBType = Some(dbType))
  def noTargetDBType(): WvletCliCompileOption                 = copy(targetDBType = None)
  def withProfile(profile: String): WvletCliCompileOption     = copy(profile = Some(profile))
  def noProfile(): WvletCliCompileOption                      = copy(profile = None)
  def withCatalog(catalog: String): WvletCliCompileOption     = copy(catalog = Some(catalog))
  def noCatalog(): WvletCliCompileOption                      = copy(catalog = None)
  def withSchema(schema: String): WvletCliCompileOption       = copy(schema = Some(schema))
  def noSchema(): WvletCliCompileOption                       = copy(schema = None)
  def withStrict(strict: Boolean): WvletCliCompileOption      = copy(strict = strict)
  def withVariables(variables: List[String]): WvletCliCompileOption = copy(variables = variables)

  /** `--var` by variable name */
  def variableValues: Map[String, String] = ProjectVariables.parseOverrides(variables)

  /**
    * The profile to compile and run with:
    *   - `-p` loads a profile from ~/.wvlet/profiles.json, and `-t` alone uses the built-in profile
    *     of that engine. Without either, `default` applies
    *   - `-t` with `-p` replaces the type of the profile's default engine and keeps its other
    *     settings (e.g., the host of a remote wvlet server)
    *   - `--catalog` and `--schema` override the default engine's
    */
  def resolveProfile(default: => Profile): Profile =
    val base =
      (profile, targetDBType) match
        case (Some(_), Some(target)) =>
          Profile
            .getProfile(profile, default = default)
            .updateDefaultEngine(_.withType(DBType.ofTarget(target).toString.toLowerCase))
        case (None, Some(target)) =>
          Profile.defaultProfileFor(DBType.ofTarget(target))
        case _ =>
          Profile.getProfile(profile, default = default)
    base.withEngineOverrides(catalog, schema)

  /** The path of the query file. A relative one is in the work folder */
  private[cli] def filePath: Option[String] = file.map(QueryInput.pathIn(workFolder, _))

  /** The query to compile: the file, or the query argument */
  def inputUnit: CompilationUnit =
    (filePath, query) match
      case (Some(path), None) =>
        QueryInput.checkFile(path)
        CompilationUnit.fromFile(path)
      case (None, Some(q)) =>
        CompilationUnit.fromWvletString(q)
      case _ =>
        throw QueryInput.notOneQuery

end WvletCliCompileOption

/** What the commands that take a query from `-f` or an argument share */
private object QueryInput:
  /** The path of a file given with `-f`. A relative one is in the work folder */
  def pathIn(workFolder: String, file: String): String =
    if SourceIO.isAbsolutePath(file) then
      file
    else
      s"${workFolder}/${file}".stripPrefix("./")

  def checkFile(path: String): Unit =
    // Not isFile, which is false for a pipe such as /dev/stdin
    if !FileSystem.exists(path) || FileSystem.isDirectory(path) then
      throw StatusCode.FILE_NOT_FOUND.newException(s"No such file: ${path}")

  def notOneQuery: Throwable = StatusCode
    .INVALID_ARGUMENT
    .newException("Specify either --file or a query argument")

/**
  * Options of `convert`, which reads nothing but the SQL: no other file of the folder, and no
  * catalog
  */
case class WvletCliConvertOption(
    @option(prefix = "-w", description = "Folder of a relative --file (default: the current one)")
    workFolder: String = ".",
    @option(prefix = "-f,--file", description = "Read the SQL from this file")
    file: Option[String] = None,
    @argument(description = "The query, in SQL")
    query: Option[String] = None,
    @option(
      prefix = "-t,--target",
      description = "Engine that the SQL is written for: duckdb (default), trino, snowflake, ..."
    )
    targetDBType: Option[String] = None,
    @option(
      prefix = "-p,--profile",
      description = "Take the engine of this profile in profiles.json (without -t)"
    )
    profile: Option[String] = None
):
  def withWorkFolder(folder: String): WvletCliConvertOption   = copy(workFolder = folder)
  def withFile(file: String): WvletCliConvertOption           = copy(file = Some(file))
  def noFile(): WvletCliConvertOption                         = copy(file = None)
  def withQuery(query: String): WvletCliConvertOption         = copy(query = Some(query))
  def noQuery(): WvletCliConvertOption                        = copy(query = None)
  def withTargetDBType(dbType: String): WvletCliConvertOption = copy(targetDBType = Some(dbType))
  def noTargetDBType(): WvletCliConvertOption                 = copy(targetDBType = None)
  def withProfile(profile: String): WvletCliConvertOption     = copy(profile = Some(profile))
  def noProfile(): WvletCliConvertOption                      = copy(profile = None)

  private def sqlUnit: CompilationUnit =
    (file.map(QueryInput.pathIn(workFolder, _)), query) match
      case (Some(path), None) =>
        QueryInput.checkFile(path)
        if path.endsWith(".wv") then
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(s"${path} is already in Wvlet: convert rewrites SQL as Wvlet")
        val unit = CompilationUnit.fromFile(path)
        // A pipe has no extension
        if unit.isSQL then
          unit
        else
          CompilationUnit.fromSqlString(unit.sourceFile.getContentAsString)
      case (None, Some(sql)) =>
        CompilationUnit.fromSqlString(sql)
      case _ =>
        throw QueryInput.notOneQuery

  /** The SQL, rewritten as a Wvlet query */
  def toWvlet: String =
    val dbType =
      WvletCliCompileOption(targetDBType = targetDBType, profile = profile)
        .resolveProfile(Profile.defaultDuckDBProfile)
        .defaultEngine
        .dbType
    val unit     = sqlUnit
    val compiler = Compiler.parseOnly(
      CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(workFolder), dbType = dbType)
    )
    val result = compiler.compileSingleUnit(unit)
    result.reportAllErrors
    val ctx = result.context.withCompilationUnit(unit).newContext(Symbol.NoSymbol)
    WvletGenerator(CodeFormatterConfig(sqlDBType = ctx.dbType))(using ctx).print(unit.resolvedPlan)

end WvletCliConvertOption

/**
  * Output and connection options of `run`. Credentials (passwords, server tokens) come from the
  * profile only, with `${ENV}` interpolation, and never from these flags.
  */
case class WvletCliRunOption(
    @option(prefix = "--format", description = "Output format: box (default), csv")
    format: String = "box",
    @option(
      prefix = "--host",
      description = "Host of the Trino coordinator, or of a wvlet server with -t wvlet"
    )
    host: Option[String] = None,
    @option(
      prefix = "--port",
      description =
        "Port of --host (default: 443; without HTTPS, 8080 for Trino and 9090 for a wvlet server)"
    )
    port: Option[Int] = None,
    @option(prefix = "--user", description = "User name for Trino")
    user: Option[String] = None,
    @option(
      prefix = "--https",
      description = "Use HTTPS to reach --host (default, except for a wvlet server on this machine)"
    )
    useHttps: Boolean = false,
    @option(prefix = "--no-https", description = "Use HTTP to reach --host")
    noHttps: Boolean = false,
    @option(
      prefix = "--timeout",
      description = "Stop the query after this time, e.g. 500ms, 30s, 5m, or 1h"
    )
    timeout: Option[String] = None,
    @option(
      prefix = "-q,--queue",
      description = "Queue of the wvlet server to wait in, when the server's rules allow it"
    )
    queue: Option[String] = None,
    @option(
      prefix = "--client-tag",
      description = "A tag that the queue rules of the wvlet server can match"
    )
    clientTag: Option[String] = None,
    @option(
      prefix = "--inline",
      description =
        "Run every model from its definition instead of reading the tables of wvlet build"
    )
    inlinesModels: Boolean = false
):
  def withFormat(format: String): WvletCliRunOption      = copy(format = format)
  def withHost(host: String): WvletCliRunOption          = copy(host = Some(host))
  def noHost(): WvletCliRunOption                        = copy(host = None)
  def withPort(port: Int): WvletCliRunOption             = copy(port = Some(port))
  def noPort(): WvletCliRunOption                        = copy(port = None)
  def withUser(user: String): WvletCliRunOption          = copy(user = Some(user))
  def noUser(): WvletCliRunOption                        = copy(user = None)
  def withUseHttps(useHttps: Boolean): WvletCliRunOption = copy(useHttps = useHttps)
  def withNoHttps(noHttps: Boolean): WvletCliRunOption   = copy(noHttps = noHttps)
  def withQueue(queue: String): WvletCliRunOption        = copy(queue = Some(queue))
  def noQueue(): WvletCliRunOption                       = copy(queue = None)
  def withClientTag(tag: String): WvletCliRunOption      = copy(clientTag = Some(tag))
  def noClientTag(): WvletCliRunOption                   = copy(clientTag = None)
  def withInlinesModels(b: Boolean): WvletCliRunOption   = copy(inlinesModels = b)
  def withTimeout(timeout: String): WvletCliRunOption    = copy(timeout = Some(timeout))
  def noTimeout(): WvletCliRunOption                     = copy(timeout = None)

  /** `--timeout` in milliseconds */
  def timeoutMillis: Option[Long] = timeout.map(QueryTimeout.parseMillis)

  /**
    * Apply the connection flags to the profile's default engine. The profile's `useHttps` applies
    * unless `--https` or `--no-https` is given.
    */
  def applyTo(profile: Profile): Profile =
    if useHttps && noHttps then
      throw StatusCode.INVALID_ARGUMENT.newException("Use either --https or --no-https, not both")
    if host.isEmpty && port.isEmpty && user.isEmpty && !useHttps && !noHttps then
      profile
    else
      profile.updateDefaultEngine { engine =>
        engine.copy(
          host = host.orElse(engine.host),
          port = port.orElse(engine.port),
          user = user.orElse(engine.user),
          useHttps =
            if useHttps then
              Some(true)
            else if noHttps then
              Some(false)
            else
              engine.useHttps
        )
      }

end WvletCliRunOption

/**
  * Options of the REPL (`wv` and `wvlet repl`)
  */
case class WvletREPLOption(
    @option(prefix = "-p,--profile", description = "Profile to use")
    profile: Option[String] = None,
    @option(
      prefix = "-t,--target",
      description = "Engine to use without a profile (wvlet (default), duckdb, ...)"
    )
    targetDBType: Option[String] = None,
    @option(prefix = "-c", description = "Run a command and exit")
    commands: List[String] = Nil,
    @option(prefix = "-f,--file", description = "Run commands in a file and exit")
    inputFile: Option[String] = None,
    @option(prefix = "-w", description = "Working folder (default: the current one)")
    workFolder: String = ".",
    @option(prefix = "--catalog", description = "Context database catalog to use")
    catalog: Option[String] = None,
    @option(prefix = "--schema", description = "Context database schema to use")
    schema: Option[String] = None,
    @option(
      prefix = "--timeout",
      description = "Stop each query after this time, e.g. 500ms, 30s, 5m, or 1h"
    )
    timeout: Option[String] = None,
    @option(
      prefix = "--inline",
      description =
        "Run every model from its definition instead of reading the tables of wvlet build"
    )
    inlinesModels: Boolean = false
):
  def withProfile(profile: String): WvletREPLOption         = copy(profile = Some(profile))
  def noProfile(): WvletREPLOption                          = copy(profile = None)
  def withTargetDBType(dbType: String): WvletREPLOption     = copy(targetDBType = Some(dbType))
  def noTargetDBType(): WvletREPLOption                     = copy(targetDBType = None)
  def withCommands(commands: List[String]): WvletREPLOption = copy(commands = commands)
  def withInputFile(file: String): WvletREPLOption          = copy(inputFile = Some(file))
  def noInputFile(): WvletREPLOption                        = copy(inputFile = None)
  def withWorkFolder(folder: String): WvletREPLOption       = copy(workFolder = folder)
  def withCatalog(catalog: String): WvletREPLOption         = copy(catalog = Some(catalog))
  def noCatalog(): WvletREPLOption                          = copy(catalog = None)
  def withSchema(schema: String): WvletREPLOption           = copy(schema = Some(schema))
  def noSchema(): WvletREPLOption                           = copy(schema = None)
  def withTimeout(timeout: String): WvletREPLOption         = copy(timeout = Some(timeout))
  def noTimeout(): WvletREPLOption                          = copy(timeout = None)
  def withInlinesModels(b: Boolean): WvletREPLOption        = copy(inlinesModels = b)

  /** `--timeout` in milliseconds */
  def timeoutMillis: Option[Long] = timeout.map(QueryTimeout.parseMillis)

  /**
    * The profile the REPL runs with: `-t` alone picks the engine's default profile, and without
    * either `-t` or `-p`, the REPL runs on the in-process wvlet engine
    */
  def resolveProfile: Profile =
    targetDBType match
      case Some(target) =>
        if profile.isDefined then
          throw StatusCode
            .INVALID_ARGUMENT
            .newException("Specify either -t (--target) or --profile")
        Profile.defaultProfileFor(DBType.ofTarget(target)).withEngineOverrides(catalog, schema)
      case None =>
        Profile.getProfile(profile, catalog, schema, Profile.defaultWvletProfile)

  /** [[resolveProfile]] with the tables that `wvlet build` wrote for the project of `-w` */
  def resolveProjectProfile: Profile = ModelBuildPlan.withBuiltTables(
    resolveProfile,
    workFolder,
    catalog,
    schema
  )

  /** Commands given with `-c`, then the content of the `-f` file */
  def inputScripts: List[String] =
    val file = inputFile.map { f =>
      val path = IO.path(workFolder, f)
      if !IO.exists(path) then
        throw StatusCode.FILE_NOT_FOUND.newException(s"File not found: ${path.path}")
      IO.readString(path)
    }
    commands ++ file

end WvletREPLOption

/**
  * Options of `wvlet build`, the same on every distribution. `--run-store` applies to the JVM CLI
  * only, which records build runs like flow runs
  */
case class WvletBuildOption(
    @option(prefix = "-w", description = "Working folder containing .wv files")
    workFolder: String = ".",
    @option(
      prefix = "-s,--select",
      description = "Models to build (comma-separated): m, m+ (with downstream), +m (with upstream)"
    )
    select: Option[String] = None,
    @option(
      prefix = "--dry-run",
      description =
        "Build nothing, and print which models change from the last build, how their columns differ, and what breaks"
    )
    dryRun: Boolean = false,
    @option(prefix = "--sql", description = "With --dry-run, also print the SQL of each model")
    showSQL: Boolean = false,
    @option(
      prefix = "--rows",
      description =
        "With --dry-run, also run each built model's query and compare its rows with the table's"
    )
    compareRows: Boolean = false,
    @option(
      prefix = "--full-refresh",
      description = "Rebuild incremental models fully, even when their sources are unchanged"
    )
    fullRefresh: Boolean = false,
    @option(prefix = "--skip-tests", description = "Build without running the models' data tests")
    skipTests: Boolean = false,
    @option(prefix = "-p,--profile", description = "Profile to use")
    profile: Option[String] = None,
    @option(
      prefix = "-t,--target",
      description = "Engine to use without a profile (wvlet (default), duckdb, ...)"
    )
    targetDBType: Option[String] = None,
    @option(prefix = "--catalog", description = "Context database catalog to use")
    catalog: Option[String] = None,
    @option(prefix = "--schema", description = "Context database schema to use")
    schema: Option[String] = None,
    @option(
      prefix = "--run-store",
      description =
        "JVM CLI only: run store type: file (default), sqlite, postgres (connection via WVLET_FLOW_STORE_PG_* env), or lstore (location via WVLET_FLOW_STORE_URL env)"
    )
    runStore: Option[String] = None,
    @option(
      prefix = "--var",
      description = "Set a variable of wvlet.json for this command: name=value. Can be repeated"
    )
    variables: List[String] = Nil
):
  def withWorkFolder(folder: String): WvletBuildOption         = copy(workFolder = folder)
  def withSelect(select: String): WvletBuildOption             = copy(select = Some(select))
  def noSelect(): WvletBuildOption                             = copy(select = None)
  def withDryRun(dryRun: Boolean): WvletBuildOption            = copy(dryRun = dryRun)
  def withCompareRows(compare: Boolean): WvletBuildOption      = copy(compareRows = compare)
  def withShowSQL(show: Boolean): WvletBuildOption             = copy(showSQL = show)
  def withFullRefresh(fullRefresh: Boolean): WvletBuildOption  = copy(fullRefresh = fullRefresh)
  def withSkipTests(skip: Boolean): WvletBuildOption           = copy(skipTests = skip)
  def withProfile(profile: String): WvletBuildOption           = copy(profile = Some(profile))
  def noProfile(): WvletBuildOption                            = copy(profile = None)
  def withTargetDBType(dbType: String): WvletBuildOption       = copy(targetDBType = Some(dbType))
  def noTargetDBType(): WvletBuildOption                       = copy(targetDBType = None)
  def withCatalog(catalog: String): WvletBuildOption           = copy(catalog = Some(catalog))
  def noCatalog(): WvletBuildOption                            = copy(catalog = None)
  def withSchema(schema: String): WvletBuildOption             = copy(schema = Some(schema))
  def noSchema(): WvletBuildOption                             = copy(schema = None)
  def withRunStore(storeType: String): WvletBuildOption        = copy(runStore = Some(storeType))
  def noRunStore(): WvletBuildOption                           = copy(runStore = None)
  def withVariables(variables: List[String]): WvletBuildOption = copy(variables = variables)

  /** `--var` by variable name */
  def variableValues: Map[String, String] = ProjectVariables.parseOverrides(variables)

  /** The project of `-w`: with the default `.`, the nearest `wvlet.json` folder upward */
  lazy val project: WvletProject = WvletProject.discover(workFolder)

  /** The project's root, the work folder of the build */
  def root: String = project.root

  /**
    * The profile of the build: `-p`, `-t`, or the in-process wvlet engine, whose tables persist in
    * the work folder's L-Store databases `target/lstore/<schema>`. `--catalog` and `--schema` win
    * over the `target` of `wvlet.json`
    */
  def resolveProfile: Profile = ModelBuildPlan.resolveProfile(
    project,
    profile,
    targetDBType,
    catalog,
    schema
  )

  /** The options that `wvlet run` takes too, as arguments for a command on the same engine */
  def sharedArgs: List[String] =
    def arg(prefix: String, value: Option[String]) = value.toList.flatMap(List(prefix, _))
    arg("-w", Option.when(workFolder != ".")(workFolder)) ++ arg("-p", profile) ++
      arg("-t", targetDBType) ++ arg("--catalog", catalog) ++ arg("--schema", schema) ++
      variables.flatMap(List("--var", _))

  /** The selectors of `-s` (comma-split by the model graph) */
  def selectors: List[String] = select.toList

end WvletBuildOption

/**
  * The wvlet server of `wvlet server deploy`, `project`, `job`, `queue`, and `login`: see
  * [[ServerChoice]]. A profile's connector gives the host, port, and `token`, as `wvlet run -t
  * wvlet` reads them. Without a token, the saved `wvlet server login` of that server is used.
  * Tokens never come from flags
  */
case class WvletProjectServerOption(
    @option(prefix = "-w", description = "Project folder (default: the nearest wvlet.json upward)")
    workFolder: String = ".",
    @option(
      prefix = "--server",
      description =
        "URL of the wvlet server (default: that of -p, WVLET_SERVER_URL, the server of your last wvlet server login, or http://localhost:9090)"
    )
    server: Option[String] = None,
    @option(
      prefix = "-p,--profile",
      description = "Profile whose wvlet-server connector to use, when --server is not given"
    )
    profile: Option[String] = None
):
  def withWorkFolder(folder: String): WvletProjectServerOption = copy(workFolder = folder)
  def withServer(url: String): WvletProjectServerOption        = copy(server = Some(url))
  def noServer(): WvletProjectServerOption                     = copy(server = None)
  def withProfile(profile: String): WvletProjectServerOption   = copy(profile = Some(profile))
  def noProfile(): WvletProjectServerOption                    = copy(profile = None)

  /** The project of `-w`: with the default `.`, the nearest `wvlet.json` folder upward */
  lazy val project: WvletProject = WvletProject.discover(workFolder)

  // Printed when the command line doesn't name the URL, since it may not be the one you think of
  private lazy val choice: ServerChoice =
    val c = ServerChoice.choose(server, profile, SkillEnv.get, ServerLogin.lastServer)
    if server.isEmpty then
      Console.err.println(c.describe)
    c

  /** The server's URL and bearer token */
  def endpoint: (String, Option[String]) =
    (choice.url, choice.token.orElse(ServerLogin.savedToken(choice.url)))

  /** Like [[endpoint]], for a command that may run longer than the token of a saved sign-in */
  def lastingEndpoint: (String, () => Option[String]) =
    val c = choice
    (c.url, c.token.map(t => () => Some(t)).getOrElse(ServerLogin.tokenSource(c.url)))

  /** The server's URL */
  def baseUri: String = choice.url

  /** Run `body`, which calls the server. When nothing answers, the error says how to go on */
  def reach[A](body: => A): A = choice.reach(body)

  /** The project to act on: `explicit` (`--project`), else the `name` of `wvlet.json` */
  def projectName(explicit: Option[String]): String = explicit
    .orElse(project.name)
    .getOrElse(
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"No project name: add a ${WvletProject
              .ManifestFileName} with a name, or pass --project <name>"
        )
    )

end WvletProjectServerOption

/** What `wvlet server deploy` records with the revision */
case class WvletDeployOption(
    @option(
      prefix = "--commit",
      description =
        "Git commit to record (default: GITHUB_SHA, CI_COMMIT_SHA, or git rev-parse HEAD)"
    )
    commit: Option[String] = None,
    @option(
      prefix = "--deployer",
      description = "Deployer to record (default: GITHUB_ACTOR, GITLAB_USER_LOGIN, or USER)"
    )
    deployer: Option[String] = None,
    @option(prefix = "-m,--message", description = "A note to keep with the revision")
    message: Option[String] = None,
    @option(prefix = "--no-activate", description = "Store the revision without making it active")
    noActivate: Boolean = false
):
  def withCommit(commit: String): WvletDeployOption     = copy(commit = Some(commit))
  def noCommit(): WvletDeployOption                     = copy(commit = None)
  def withDeployer(deployer: String): WvletDeployOption = copy(deployer = Some(deployer))
  def noDeployer(): WvletDeployOption                   = copy(deployer = None)
  def withMessage(message: String): WvletDeployOption   = copy(message = Some(message))
  def noMessage(): WvletDeployOption                    = copy(message = None)
  def withNoActivate(b: Boolean): WvletDeployOption     = copy(noActivate = b)
