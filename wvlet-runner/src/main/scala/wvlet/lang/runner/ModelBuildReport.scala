package wvlet.lang.runner

import wvlet.lang.api.v1.flow.StageState
import wvlet.lang.catalog.Catalog.TableName
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.SourceIO
import wvlet.lang.compiler.pipeline.BuildModel
import wvlet.lang.compiler.pipeline.ModelTest
import wvlet.lang.compiler.pipeline.RefreshAction
import wvlet.lang.runner.engine.WvletEngineSession

/**
  * What `wvlet build` prints when it ends: the relation, rows, and time of each model, the tests
  * that didn't pass with a command that shows their rows, and the totals
  *
  * @param elapsedMillis
  *   The time of the whole command
  * @param options
  *   The options of the build that a command on the same project and engine needs
  * @param root
  *   The folder of the project that the build found
  */
class ModelBuildReport(
    plan: ModelBuildPlan,
    result: FlowExecutionResult,
    profile: Profile,
    elapsedMillis: Long,
    options: List[String] = Nil,
    root: String = "."
):
  import ModelBuildReport.*

  private val (testResults, modelResults) = result.stageResults.partition(_.isTest)
  private val models                      = plan.selected.map(m => m.name -> m).toMap
  private val tests                       = plan.tests.map(t => t.name -> t).toMap

  private def engineOf(m: BuildModel): ConnectorConfig = ModelBuildPlan.engineOf(profile, m)

  private def in(state: StageState)(rs: List[StageResult]) = rs.filter(_.state == state)

  def toText: String =
    val lines = List.newBuilder[String]
    lines += s"build (run: ${result.runId})${locations}:"
    lines ++= modelLines
    lines ++= testLines
    lines ++= summary
    lines.result().mkString("\n")

  private def locations: String =
    val engines = plan.selected.map(engineOf).distinct.map(locationOf)
    if engines.isEmpty then
      ""
    else
      engines.mkString(" in ", ", ", "")

  private def modelLines: List[String] =
    val (unchanged, others) = modelResults.partition(isUnchanged)
    val listsUnchanged      = unchanged.size <= MaxNames
    val built               =
      in(StageState.Success)(
        if listsUnchanged then
          modelResults
        else
          others
      )
    val cells = built.map { r =>
      val rows = r.rows.map(plural(_, "row")).getOrElse("")
      List(relationOf(r), rows, r.elapsedMillis.map(durationOf).getOrElse(""))
    }
    val widths = cells.transpose.map(_.map(_.length).max)
    val lines  = built
      .zip(cells)
      .map { (r, c) =>
        val columns =
          c.head.padTo(widths.head, ' ') ::
            c.zip(widths)
              .tail
              .filter(_._2 > 0)
              .map((text, width) => " " * (width - text.length) + text)
        val attempts = Option.when(r.attempts > 1)(s"${r.attempts} attempts")
        val notes    = (kindOf(r) ++ r.action ++ attempts).mkString(", ")
        s"  ${(columns :+ notes).mkString("  ")}".stripTrailing
      }
    val rest =
      Option.unless(listsUnchanged)(s"  ${plural(unchanged.size, "model")} unchanged: no data")
    val failed = in(StageState.Failed)(modelResults).flatMap { r =>
      val attempts = Option.when(r.attempts > 1)(s" after ${r.attempts} attempts").getOrElse("")
      List(
        s"  ${r.name}: failed${attempts}: ${messageOf(r)}",
        s"    See its SQL: ${commandOf("build", List("--dry-run", "--sql", "-s", r.name))}"
      )
    }
    def named(state: StageState) =
      val names = in(state)(modelResults).map(_.name)
      Option.when(names.nonEmpty)(s"  ${state.stateName}: ${namesOf(names)}")
    lines ++ rest ++ failed ++ named(StageState.Cancelled) ++ named(StageState.Skipped)

  end modelLines

  private def testLines: List[String] =
    val failed = in(StageState.Failed)(testResults).map(r => (r, "failed", messageOf(r)))
    val warned = in(StageState.Success)(testResults).flatMap(r =>
      r.action.map(a => (r, "warning", a.stripPrefix("warning: ")))
    )
    (warned ++ failed).flatMap { (r, state, message) =>
      s"  test ${r.name}: ${state}: ${message}" ::
        tests.get(r.name).flatMap(rowsCommandOf(_, r)).map(c => s"    See the rows: ${c}").toList
    }

  private def summary: List[String] =
    val built                     = in(StageState.Success)(modelResults)
    val unchanged                 = built.count(isUnchanged)
    val warned                    = in(StageState.Success)(testResults).count(_.action.nonEmpty)
    val passed                    = in(StageState.Success)(testResults).size - warned
    val failed                    = in(StageState.Failed)(testResults).size
    val cancelled                 = in(StageState.Cancelled)(testResults).size
    val skipped                   = in(StageState.Skipped)(testResults).size
    def of(n: Int, state: String) = Option.when(n > 0)(s"${n} ${state}")
    val testCounts                =
      List(
        of(passed, "passed"),
        of(warned, "warned"),
        of(failed, "failed"),
        of(cancelled, "cancelled"),
        of(skipped, "skipped")
      ).flatten
    val unchangedNote = of(unchanged, "unchanged").map(n => s" (${n})").getOrElse("")
    val modelCount    =
      if result.hasError then
        val outcome =
          if in(StageState.Cancelled)(result.stageResults).nonEmpty then
            "cancelled"
          else
            "failed"
        s"Build ${outcome}: ${built.size} of ${plural(modelResults.size, "model")} built"
      else
        s"Built ${plural(built.size, "model")}"
    val testCount = Option
      .when(testCounts.nonEmpty)(s". Tests: ${testCounts.mkString(", ")}")
      .getOrElse("")
    s"${modelCount}${unchangedNote} in ${durationOf(elapsedMillis)}${testCount}" ::
      Option
        .when(result.hasError && plan.selected.exists(isStaged))(
          s"Nothing was published${stagedPlace}: the tables are those of the last successful build"
        )
        .toList

  end summary

  private def stagedPlace: String =
    if plan.selected.forall(isStaged) then
      ""
    else
      plan
        .selected
        .filter(isStaged)
        .map(m => locationOf(engineOf(m)))
        .distinct
        .mkString(" in ", ", ", "")

  /** Whether the model's table appears only when the whole build succeeds */
  private def isStaged(m: BuildModel): Boolean =
    val c = engineOf(m)
    WvletEngineSession.isInProcess(c) && storageOf(c).nonEmpty

  // The table's name, with the model's when they differ
  private def relationOf(r: StageResult): String = models
    .get(r.name)
    .map { m =>
      val name   = TableName.parse(m.targetName)
      val engine = engineOf(m)
      val schema = name.schema.orElse(engine.schema).getOrElse("main")
      val full = TableName(name.catalog.orElse(catalogOf(engine)), Some(schema), name.name).fullName
      if name.name == m.name then
        full
      else
        s"${full} (${m.name})"
    }
    .getOrElse(r.name)

  // The kinds that aren't a table of the query's rows
  private def kindOf(r: StageResult): Option[String] = models
    .get(r.name)
    .filter(m => m.spec.isSnapshot || m.spec.isView)
    .map(_.spec.materialization.configName)

  /**
    * The command that shows the rows a test looks at. Rows that the failed build didn't publish are
    * found by running the models. None when no command can show them
    */
  private def rowsCommandOf(t: ModelTest, r: StageResult): Option[String] =
    val onDefaultEngine =
      t.upstreams.forall(m => engineOf(m).name == profile.defaultEngine.name) && t.engine.isEmpty
    val c         = profile.defaultEngine
    val published = isPersistent(c) && !(result.hasError && t.upstreams.exists(isStaged))
    // The query of a snapshot has only the current rows, not the history that the test read
    val needsHistory = !published && t.upstreams.exists(_.spec.isSnapshot)
    Option.when(onDefaultEngine && !needsHistory) {
      val flags = Option.unless(published)("--inline").toList
      t.rowsQuery match
        case Some(q) =>
          // A box shows only the first rows
          val format =
            if r.rows.exists(_ > BoxRows) then
              List("--format", "csv")
            else
              Nil
          commandOf("run", flags ++ format :+ q)
        case None =>
          // `-f` is a path in the folder of `-w`
          val folder =
            if root == "." || options.contains("-w") then
              Nil
            else
              List("-w", root)
          commandOf("run", folder ++ flags ++ List("-f", t.name.replaceFirst(":[0-9]+$", "")))
    }

  private def commandOf(command: String, args: List[String]): String =
    ("wvlet" :: command :: (options ++ args).map(shellQuoted)).mkString(" ")

end ModelBuildReport

object ModelBuildReport:

  // How many names a line lists
  private val MaxNames = 10
  private val BoxRows  = 40

  private def isUnchanged(r: StageResult): Boolean = r
    .action
    .contains(RefreshAction.NoData.describe)

  private def messageOf(r: StageResult): String = r.error.map(_.getMessage).getOrElse("")

  private def namesOf(names: List[String]): String =
    if names.size <= MaxNames then
      names.mkString(", ")
    else
      s"${names.take(MaxNames).mkString(", ")}, and ${names.size - MaxNames} more"

  private def plural(n: Long, noun: String): String =
    if n == 1 then
      s"1 ${noun}"
    else
      f"${n}%,d ${noun}s"

  private def storageOf(c: ConnectorConfig): Option[String] = List("lstoreSchemas", "lstore")
    .flatMap(c.properties.get)
    .headOption
    .map(_.toString)

  // Whether another command sees the tables
  private def isPersistent(c: ConnectorConfig): Boolean =
    if WvletEngineSession.isInProcess(c) then
      storageOf(c).nonEmpty || c.properties.contains("warehouse")
    else if c.dbType == DBType.DuckDB then
      c.properties.contains("path")
    else
      true

  private def catalogOf(c: ConnectorConfig): Option[String] =
    if WvletEngineSession.isInProcess(c) || c.dbType == DBType.DuckDB then
      None
    else
      c.catalog

  /** Where an engine keeps its tables: a folder, a file, or the name of a service's connector */
  private def locationOf(c: ConnectorConfig): String =
    val path =
      if WvletEngineSession.isInProcess(c) then
        storageOf(c).orElse(c.properties.get("warehouse").map(_.toString))
      else
        c.properties.get("path").map(_.toString)
    path match
      case Some(p) =>
        p.stripPrefix(s"${SourceIO.absolutePath(".").stripSuffix("/.").stripSuffix("/")}/")
      case None if isPersistent(c) =>
        c.name
      case None =>
        "memory"

  /** A duration as people read it: `85ms`, `1.24s`, `2m 5s` */
  private[runner] def durationOf(millis: Long): String =
    if millis < 1000 then
      s"${millis}ms"
    else if millis < 60000 then
      f"${millis / 1000.0}%.2fs"
    else
      s"${millis / 60000}m ${millis / 1000 % 60}s"

  /** An argument that a shell passes on as it is */
  private[runner] def shellQuoted(arg: String): String =
    def isSafe(c: Char) = c.isLetterOrDigit || "-_./=:,+@%".contains(c)
    if arg.nonEmpty && arg.forall(isSafe) then
      arg
    else if !arg.exists("\"$`\\!".contains(_)) then
      s"\"${arg}\""
    else
      s"'${arg.replace("'", "'\\''")}'"

end ModelBuildReport
