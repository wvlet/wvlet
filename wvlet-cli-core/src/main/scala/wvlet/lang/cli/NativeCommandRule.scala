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
package wvlet.lang.cli

import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.VariableValue
import wvlet.lang.compiler.WvletHome
import wvlet.lang.compiler.WvletProject
import wvlet.lang.compiler.parser.ParserPhase
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.model.expr.Expression
import wvlet.lang.model.expr.NameExpr
import wvlet.lang.model.expr.NativeExpression
import wvlet.lang.model.expr.StringLiteral
import wvlet.lang.model.expr.StringPart
import wvlet.lang.model.plan.*
import wvlet.lang.runner.ModelBuildPlan
import wvlet.lang.runner.engine.WvletEngineSession
import wvlet.uni.cli.launcher.Launcher
import wvlet.uni.cli.launcher.argument
import wvlet.uni.cli.launcher.command
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IO
import wvlet.uni.io.ListOptions

import scala.util.boundary
import scala.util.control.NonFatal

/**
  * Which commands of the JVM package run on its bundled native binary: `build`, `run`, and `init`,
  * when the native CLI is known to give what the JVM CLI gives. It only reads, so the launcher asks
  * it before either one starts to work. Anything not listed here as checked runs on the JVM. See
  * design/platforms.md
  */
object NativeCommandRule:
  /** The commands that can run natively. `Launchers.scala` of the sbt build lists them too */
  val commands: Set[String] = Set("build", "run", "init")

  /**
    * The most bytes of tables and files for a native command. Past it the JVM can be faster, since
    * it builds models in parallel, and it spills to disk
    */
  val MaxDataBytes: Long = 256L << 20

  /** Why the JVM CLI has to run this command line, or None when the native CLI can */
  def reasonForJvm(args: Array[String], env: Map[String, String] = sys.env): Option[String] =
    reasonForJvm(args, env, MaxDataBytes)

  private[cli] def reasonForJvm(
      args: Array[String],
      env: Map[String, String],
      maxDataBytes: Long
  ): Option[String] =
    if !args.headOption.exists(commands.contains) then
      Some("only build, run, and init run natively")
    else if args.exists(_.startsWith("-D")) then
      Some("-D sets a property of the JVM")
    else
      try
        val check = NativeCommandCheck.Run(env, maxDataBytes)
        NativeCommandCheck.current = Some(check)
        Launcher.of[NativeCommandCheck].execute(args)
        // Help and version run no command
        check.result.getOrElse(Some("the command line runs no command"))
      catch
        // The JVM CLI reports it
        case NonFatal(e) =>
          Some(s"the command line or the project has an error: ${e.getMessage}")
      finally
        NativeCommandCheck.current = None

  /** Why the project's connections need the JVM */
  private[cli] def reasonOf(profile: Profile): Option[String] =
    profile
      .connectors
      .flatMap { c =>
        if !WvletEngineSession.isInProcess(c) then
          Some(s"the profile connects to ${c.`type`}")
        else
          c.properties
            .collectFirst {
              case (key, _) if !checkedProperties.contains(key) =>
                s"connector ${c.name} sets ${key}"
              case (key, value) if isRemote(value.toString) =>
                s"${key} of connector ${c.name} is remote"
            }
      }
      .headOption

  private val checkedProperties = Set(
    "lstore",
    "lstoreSchemas",
    "lstoreSchemasReadOnly",
    "binaryAsString"
  )

  private def isRemote(text: String): Boolean = text.contains("://")

  /**
    * Why the source files of `folder`, and the `query` that runs over them, need the JVM. The flows
    * of the folder don't matter: they don't run
    */
  private[cli] def reasonOfSources(
      folder: String,
      profile: Profile,
      maxDataBytes: Long,
      variables: Map[String, String] = Map.empty,
      query: Option[CompilationUnit] = None
  ): Option[String] =
    val units = CompilationUnit.fromWorkFolder(folder)
    query
      .flatMap(reasonOf(_, isQuery = true))
      .orElse(
        units
          .iterator
          .flatMap(u => reasonOf(u, isQuery = false).map(r => s"${u.sourceFile.fileName}: ${r}"))
          .nextOption()
      )
      .orElse(reasonOfVariables(folder, variables))
      .orElse {
        val files = (units ++ query).flatMap(filesOf(_, folder)).distinct
        val sizes = tableBytes(profile) ++ files.iterator.flatMap(bytesUnder(_, _))
        // Stops at the limit
        Option.when(sizes.scanLeft(0L)(_ + _).exists(_ > maxDataBytes))(
          s"the tables and files are larger than ${maxDataBytes >> 20} MB"
        )
      }

  // A variable's value replaces its name when the query is compiled
  private def reasonOfVariables(folder: String, overrides: Map[String, String]): Option[String] =
    val project = WvletProject
      .rootOf(folder)
      .map(WvletProject.manifestPathOf)
      .filter(IO.isFile(_))
      .map(path => WvletProject.parseManifest(IO.readString(path), path).variables.values.map(_._2))
      .getOrElse(Nil)
    val texts = project.collect { case VariableValue.Text(v) =>
      v
    }
    (texts ++ overrides.values).iterator.flatMap(reasonOfText).nextOption()

  /** Why a file needs the JVM: `isQuery` when `wvlet run` runs its statements */
  private[cli] def reasonOf(unit: CompilationUnit, isQuery: Boolean): Option[String] =
    val statements =
      ParserPhase.parseOnly(unit) match
        case p: PackageDef =>
          p.statements
        case other =>
          List(other)
    statements
      .iterator
      .filter(s => isQuery || !s.isInstanceOf[FlowDef])
      .flatMap(s => reasonOfStatement(s, isQuery))
      .nextOption()

  private def reasonOfStatement(statement: LogicalPlan, isQuery: Boolean): Option[String] =
    statement match
      case m: ModelDef if m.connector.isDefined =>
        Some(s"model ${m.name} names a connector")
      case m: ModelDef if m.config.exists(c => jvmModelConfig.contains(c.key.leafName)) =>
        Some(s"model ${m.name} sets ${jvmModelConfig.mkString(" or ")}")
      case _: Relation | _: ModelDef | _: ValDef | _: TypeDef | _: TypeAlias |
          _: TopLevelFunctionDef | _: PartialQueryDef =>
        reasonOfNodes(statement)
      // Statements beside the models of a project don't run
      case _ if !isQuery =>
        reasonOfNodes(statement)
      case other =>
        Some(s"${other.nodeName} statements run on the JVM")

  // The flow executor stops a slow model and copies tables between engines
  private val jvmModelConfig = Set("engine", "timeout")

  private def reasonOfNodes(statement: LogicalPlan): Option[String] = boundary:
    visit(statement) {
      // A query that saves its rows, such as `save to`, is a relation too
      case p: (Update | FlowOp | RawSQL | CallTool | RunFlow) =>
        boundary.break(Some(s"${p.nodeName} runs on the JVM"))
      case e: Expression =>
        reasonOf(e).foreach(r => boundary.break(Some(r)))
      case _ =>
    }
    None

  /**
    * Every plan node and expression under `node`. By their fields, since some nodes, such as
    * [[ModelDef]], don't have all of them as children
    */
  private def visit(node: Any)(f: Any => Unit): Unit =
    node match
      case n: (LogicalPlan | Expression) =>
        f(n)
        n.asInstanceOf[Product].productIterator.foreach(visit(_)(f))
      case s: Iterable[?] =>
        s.foreach(visit(_)(f))
      case Some(x) =>
        visit(x)(f)
      case _ =>

  private def reasonOf(e: Expression): Option[String] =
    e match
      case n: NativeExpression if n.isUserFunction =>
        Some("a script function runs on the JVM")
      // Their tables are generated at any scale, so their size isn't known here
      case n: NameExpr if generatedCatalogs.contains(n.leafName.toLowerCase) =>
        Some(s"${n.leafName} tables can be too large")
      case n: NameExpr if jvmFunctions.contains(n.leafName.toLowerCase) =>
        Some(s"the native engine doesn't support every use of ${n.leafName}")
      case s: StringLiteral =>
        reasonOfText(s.unquotedValue)
      case s: StringPart =>
        reasonOfText(s.value)
      case _ =>
        None

  private[cli] def reasonOfText(text: String): Option[String] =
    if isRemote(text) then
      Some("a remote file or address runs on the JVM")
    else if jvmRegex.findFirstIn(text).isDefined then
      Some("the native engine doesn't support this regular expression")
    else
      None

  // What the regular expressions of java.util.regex have and RE2's don't: lookaround, atomic groups,
  // possessive quantifiers, back references, some classes and flags, class intersections, and more
  // than 1000 repeats. The text may not be an expression at all: then the JVM runs a command that
  // the native CLI could
  private val jvmRegex =
    List(
      """\(\?(?:[=!>]|<[=!])""",
      """[*+?}]\+""",
      """\\[1-9khHvVRGZXN]""",
      """\\[pP]\{(?:Is|In|java)""",
      """\(\?[a-zA-Z-]*[xduU]""",
      "&&",
      """\{\d{4,}""",
      """,\d{4,}\}"""
    ).mkString("|").r

  private val generatedCatalogs = Set("tpch", "tpcds")

  /** Functions that need the JVM's Unicode library */
  private val jvmFunctions = Set("normalize", "nfc_normalize")

  /** The bytes of each table in the L-Store databases of the profile, from their catalogs */
  private def tableBytes(profile: Profile): Iterator[Long] = profile
    .connectors
    .iterator
    .flatMap { c =>
      def folder(key: String) = c
        .properties
        .get(key)
        .map(_.toString)
        .filter(FileSystem.isDirectory(_))
      folder("lstore").toSeq ++
        folder("lstoreSchemas").toSeq.flatMap(f => FileSystem.list(f).map(_.path))
    }
    .filter(LogWarehouse.exists(_))
    .flatMap { database =>
      val view = LogWarehouse.open(database).latest
      view.tables.map((id, _) => view.fileEstimate(id)._2)
    }

  /**
    * The files and folders that a source file reads, and whether it reads the folders below them:
    * of a pattern, the folder it searches
    */
  private def filesOf(unit: CompilationUnit, folder: String): Seq[(String, Boolean)] =
    val paths = List.newBuilder[String]
    visit(ParserPhase.parseOnly(unit)) {
      case f: FileRef =>
        paths += f.filePath
      case f: FileScan =>
        paths += f.filePath
      case _ =>
    }
    paths
      .result()
      .map { p =>
        val literal = p.takeWhile(c => !"*?[{".contains(c))
        val fixed   =
          if literal == p then
            p
          else
            literal.take(literal.lastIndexOf('/') + 1)
        val path =
          if fixed.startsWith("/") then
            fixed
          else
            s"${folder}/${fixed}"
        // `*.csv` at the root of a project doesn't read the folders of the project
        val pattern = p.drop(fixed.length)
        (path, literal == p || pattern.contains("/") || pattern.contains("**"))
      }

  private def bytesUnder(path: String, recursive: Boolean): Iterator[Long] =
    if FileSystem.isDirectory(path) then
      FileSystem
        .list(path, ListOptions.default.withRecursive(recursive))
        .iterator
        .filter(FileSystem.isFile(_))
        .map(FileSystem.info(_).size)
    else if FileSystem.isFile(path) then
      Iterator(FileSystem.info(path).size)
    else
      Iterator.empty

end NativeCommandRule

/** Parses a command line with the options of the real commands, and runs none of it */
class NativeCommandCheck(opts: WvletCliGlobalOption):
  private val check = NativeCommandCheck
    .current
    .getOrElse(throw IllegalStateException("NativeCommandRule runs this class"))

  private def found(reason: Option[String]): Unit =
    val logs =
      Option.when(opts.debugMode || opts.logLevelName.isDefined)(
        "log settings are for the JVM's loggers"
      )
    check.result = Some(logs.orElse(reason))

  @command(description = "Whether wvlet init can run natively")
  def init(
      @argument(description = "The new folder of the project")
      folder: Option[String] = None
  ): Unit = found(None)

  @command(description = "Whether wvlet build can run natively")
  def build(opt: WvletBuildOption, udf: WvletUdfOption = WvletUdfOption()): Unit = found(
    reasonOf(udf)
      .orElse(Option.when(opt.runStore.isDefined)("--run-store needs the JVM"))
      .orElse(check.env.get("WVLET_FLOW_STORE").map(_ => "WVLET_FLOW_STORE needs the JVM"))
      .orElse {
        val profile = opt.resolveProfile
        NativeCommandRule
          .reasonOf(profile)
          .orElse(
            NativeCommandRule.reasonOfSources(
              opt.root,
              ModelBuildPlan.withBuildStorage(profile, opt.root),
              check.maxDataBytes,
              opt.variableValues
            )
          )
      }
  )

  @command(description = "Whether wvlet run can run natively")
  def run(
      opt: WvletCliCompileOption,
      runOpt: WvletCliRunOption,
      udf: WvletUdfOption = WvletUdfOption()
  ): Unit = found(
    reasonOf(udf)
      .orElse(
        Option.when(runOpt.queue.isDefined || runOpt.clientTag.isDefined)(
          "a wvlet server's options need the JVM"
        )
      )
      .orElse {
        // Reading a pipe here would leave nothing to run. The descriptors of /dev share their position
        opt
          .filePath
          .filter(f => f.startsWith("/dev/") || !FileSystem.isFile(f))
          .map(f => s"${f} is not a regular file")
      }
      .orElse {
        val profile = runOpt.applyTo(opt.resolveProfile(Profile.defaultWvletProfile))
        NativeCommandRule
          .reasonOf(profile)
          .orElse(
            NativeCommandRule.reasonOfSources(
              opt.workFolder,
              ModelBuildPlan.withBuiltTables(profile, opt.workFolder, opt.catalog, opt.schema),
              check.maxDataBytes,
              opt.variableValues,
              Some(opt.inputUnit())
            )
          )
      }
  )

  private def reasonOf(udf: WvletUdfOption): Option[String] = Option
    .when(udf.args.nonEmpty)("script functions run on the JVM")
    .orElse(Option.when(hasGpuPlugin)("the GPU plugin runs on the JVM"))
    .orElse(Option.when(!hasTimeZones)("this system has no time zone database"))

  // As GpuPlugin.pluginRoot of the JVM CLI
  private def hasGpuPlugin: Boolean =
    val root = check
      .env
      .get("WVLET_PLUGIN_DIR")
      .filter(_.nonEmpty)
      .getOrElse {
        val base = WvletHome.resolve(check.env.get(WvletHome.EnvName), IO.homeDirectory.path)
        s"${base}/plugins"
      }
    FileSystem.exists(s"${root}/gpu")

  // A value of the data can name a zone, which the native engine looks up there
  private def hasTimeZones: Boolean = FileSystem.isFile("/usr/share/zoneinfo/America/New_York")

end NativeCommandCheck

private[cli] object NativeCommandCheck:
  class Run(val env: Map[String, String], val maxDataBytes: Long):
    var result: Option[Option[String]] = None

  // The launcher makes the command class itself, so its input and result are here
  var current: Option[Run] = None
