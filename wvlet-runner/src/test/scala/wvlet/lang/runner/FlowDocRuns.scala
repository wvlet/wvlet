package wvlet.lang.runner

import wvlet.lang.api.v1.flow.StageState
import wvlet.lang.api.v1.query.QuerySelection
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.model.expr.FunctionArg
import wvlet.lang.runner.connector.SqlConnectorProvider
import wvlet.lang.runner.engine.WvletEngineSession
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.log.LogLevel
import wvlet.uni.test.UniTest

/**
  * Runs the flows of the docs' flow page on the wvlet engine, and checks that every stage ends in
  * the state and with the rows of `spec/flow-docs/runs.txt`. Each way to run flows has a subclass,
  * so they all do the same
  */
abstract class FlowDocRuns extends UniTest:
  import FlowDocCases.*

  protected def run(
      loaded: FlowLoader.LoadedFlows,
      name: String,
      args: List[FunctionArg],
      profile: Profile,
      workEnv: WorkEnv
  ): FlowExecutionResult

  private val expectedFile = IOPath.parse("spec/flow-docs/runs.txt")

  protected def isUpdating: Boolean = false

  private lazy val root    = FileSystem.createTempDirectory("wv-flow-doc-runs")
  private lazy val profile = Profile(
    "test",
    List(
      ConnectorConfig(
        name = "wvlet",
        `type` = "wvlet",
        default = true,
        properties = Map("lstore" -> root.resolve("db").path)
      )
    )
  )

  // The examples that define flows, with a title that stays when others are added to the page
  private val examples: List[(String, String)] =
    val runnable = snippets
      .map(codeOf)
      .filterNot(code => compiledOnly.exists(code.contains))
      .map(code => flowNames(code).mkString(", ") -> code)
      .filter(_._1.nonEmpty)
    runnable
      .zipWithIndex
      .map { case ((names, code), i) =>
        val earlier = runnable.take(i).count(_._1 == names)
        val title   =
          if earlier == 0 then
            names
          else
            s"${names} (${earlier + 1})"
        title -> code
      }

  private lazy val expected: Map[String, String] =
    if FileSystem.exists(expectedFile) then
      s"\n${FileSystem.readString(expectedFile)}"
        .split("\n# ")
        .filter(_.nonEmpty)
        .map { section =>
          val (title, text) = section.splitAt(section.indexOf('\n'))
          title -> text.trim
        }
        .toMap
    else
      Map.empty

  private val actual = List.newBuilder[(String, String)]

  private def execute(statement: String): Unit =
    val session  = WvletEngineSession(profile.defaultEngine, root.path)
    val provider = SqlConnectorProvider(profile)
    try
      val unit     = CompilationUnit.fromWvletString(statement)
      val workEnv  = WorkEnv(root.path, LogLevel.WARN)
      val compiled = Compiler(
        CompilerOptions(workEnv = workEnv, dbType = profile.defaultEngine.dbType)
      ).compileSingleUnit(unit)
      compiled.reportAllErrors
      PlanExecutor(
        provider,
        profile,
        workEnv,
        initialEngineSessions = Map(profile.defaultEngine -> session)
      ).executeSelectedStatement(
          unit,
          QuerySelection.All,
          unit.resolvedPlan.sourceLocation(using compiled.context).position,
          compiled.context
        )
        .getError
        .foreach(throw _)
    finally
      session.close()
      provider.close()

  override def beforeAll: Unit = execute(
    (
      List("warehouse", "source").map(s => s"create schema ${s} if not exists") ++
        tables.map((name, rows) => s"from ${rows}\nsave to ${name}")
    ).mkString("\n")
  )

  override def afterAll: Unit =
    if isUpdating then
      FileSystem.createDirectoryIfNotExists(IOPath.parse("spec/flow-docs"))
      FileSystem.writeString(
        expectedFile,
        actual.result().map((title, text) => s"# ${title}\n${text}\n").mkString("\n")
      )
    FileSystem.deleteRecursively(root)

  /** The states of the run's stages, with their rows as JSON in a fixed order */
  private def describe(run: FlowRunRecord)(using Context): String =
    val session = WvletEngineSession(profile.defaultEngine, root.path)
    try
      val source = WvletStageEngine(session).activationSource
      run
        .stages
        .flatMap { s =>
          val count = s.rows.fold("")(n => s", ${n} rows")
          val rows  =
            if s.state == StageState.Success.stateName && s.rows.exists(_ <= 10) then
              source.jsonRows(s.table.get, 10).sorted
            else
              Nil
          s"${run.flowName}.${s.name}: ${s.state}${count}" :: rows.map(r => s"  ${r}")
        }
        .mkString("\n")
    finally
      session.close()

  for ((title, code), i) <- examples.zipWithIndex do
    test(s"should run ${title} as every CLI does") {
      val folder = root.resolve(s"example${i}")
      FileSystem.createDirectoryIfNotExists(folder)
      FileSystem.writeString(folder.resolve("flow.wv"), withContext(code))
      FileSystem.writeString(
        folder.resolve("data.csv"),
        "name,email,active\nAnn,ann@example.com,true\n"
      )
      val workEnv = WorkEnv(folder.path, LogLevel.WARN)
      val loaded  = FlowLoader.loadFlows(folder.path, workEnv, Some(profile))
      loaded.compileResult.reportAllErrors
      val store = FileFlowRunStore.forWorkEnv(workEnv)
      val text  = loaded
        .flows
        .map { (_, f) =>
          val result = run(loaded, f.name.name, argumentsOf(f), profile, workEnv)
          describe(store.get(result.runId).get)(using loaded.compileResult.context)
        }
        .mkString("\n")
      actual += title -> text
      if !isUpdating then
        expected.get(title) match
          case Some(e) =>
            text shouldBe e
          case None =>
            fail(
              "This example isn't in spec/flow-docs/runs.txt. Run: " +
                "WVLET_UPDATE_FLOW_DOC_RUNS=1 ./sbt 'runnerJVM/testOnly *FlowExecutorDocRunsTest'"
            )
    }

  end for

end FlowDocRuns

/** The runner of the npm and Native CLIs */
class SequentialFlowDocRunsTest extends FlowDocRuns:
  override protected def run(
      loaded: FlowLoader.LoadedFlows,
      name: String,
      args: List[FunctionArg],
      profile: Profile,
      workEnv: WorkEnv
  ): FlowExecutionResult =
    val runner = SequentialFlowRunner(
      loaded,
      profile,
      workEnv,
      FlowDocCases.sinks ++ SequentialFlowRunner.defaultActivationSinks
    )
    try runner.run(name, args)
    finally runner.close()
