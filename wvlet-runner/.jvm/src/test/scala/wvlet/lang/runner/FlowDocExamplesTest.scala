package wvlet.lang.runner

import wvlet.lang.api.Span.NoSpan
import wvlet.lang.api.WvletLangException
import wvlet.lang.api.v1.flow.StageState
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.Name
import wvlet.lang.compiler.Symbol
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.model.expr.Expression
import wvlet.lang.model.expr.FunctionArg
import wvlet.lang.model.expr.LongLiteral
import wvlet.lang.model.expr.SingleQuoteString
import wvlet.lang.model.plan.FlowDef
import wvlet.lang.runner.connector.ConnectorCatalogs
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.lang.runner.engine.WvletEngineSession
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path

/**
  * Compiles every example of the flow page of the docs against the tables it reads, and runs it
  * unless it needs a server or waits for days
  */
abstract class FlowDocExamples extends UniTest:
  protected def profile: Profile

  /** Text in the examples that are only compiled, because running them needs more than an engine */
  protected def compiledOnly: List[String] = List("wait('7 days')", "activity '", "sh\"")

  private val page = "website/docs/syntax/flow.md"

  private lazy val folder   = Files.createTempDirectory("wv-flow-docs")
  private lazy val workEnv  = WorkEnv(folder.toString)
  private lazy val engine   = profile.defaultEngine
  private lazy val provider = ConnectorProvider(workEnv)
  private lazy val executor = QueryExecutor(provider, profile, workEnv)
  private lazy val compiler =
    val c = Compiler(
      CompilerOptions(sourceFolders = Nil, workEnv = workEnv, dbType = engine.dbType)
    )
    c.setDefaultCatalog(
      ConnectorCatalogs.catalogOf(
        executor.getConnector(engine),
        engine,
        engine.catalog.orElse(WvletEngineSession.defaultCatalogName(engine)).getOrElse("memory"),
        "main"
      )
    )
    c

  override def beforeAll: Unit =
    Files.writeString(folder.resolve("data.csv"), "name,email,active\nAnn,ann@example.com,true\n")
    List("main", "warehouse", "source").foreach(s => execute(s"create schema ${s} if not exists"))
    tables.foreach((name, rows) => execute(s"from ${rows}\nsave to ${name}"))

  override def afterAll: Unit =
    executor.close()
    provider.close()

  private val tables: List[(String, String)] =
    val idName = "[[1, 'a'], [2, 'b']] as t(id, name)"
    List(
      "api_source",
      "backup_api",
      "backup_source",
      "data",
      "logs",
      "primary_api",
      "source",
      "warehouse"
    ).map(_ -> idName) ++
      List(
        "users" -> """[
            |  [1, 'Ann', 'ann@example.com', 30, true, 'premium', 80],
            |  [2, 'Bob', 'bob@example.com', 10, false, 'basic', 20]
            |] as t(user_id, name, email, age, active, segment_id, score)""".stripMargin,
        "events_us"        -> "[[1, '2026-01-01']] as t(user_id, event_time)",
        "events_eu"        -> "[[2, '2026-01-02']] as t(user_id, event_time)",
        "archive_table"    -> "[[3]] as t(id)",
        "landing"          -> "[[1, 10], [2, 80]] as t(event_id, arrival_min)",
        "events"           -> "[[1, 10]] as t(event_id, arrival_min)",
        "sales"            -> "[['2026-01-01', 'us', 10]] as t(sales_date, region, amount)",
        "landing_files"    -> "[['orders', 'ready']] as t(table_name, status)",
        "customer_list"    -> "[[1, 'high']] as t(customer_id, priority)",
        "new_events"       -> (1 to 1001).map(i => s"[${i}]").mkString("[", ", ", "] as t(id)"),
        "failures"         -> "[['earlier failure']] as t(message)",
        "source.customers" -> "[[1, true]] as t(id, valid)",
        "source.orders"    -> "[[1, true]] as t(id, valid)"
      )

  end tables

  private val arguments: Map[String, Expression] = Map(
    "cutoff"  -> LongLiteral(90, "90", NoSpan),
    "segment" -> SingleQuoteString("premium", NoSpan)
  )

  /** Flows that examples name and the page doesn't define */
  private val otherFlows = Map(
    "ingestion"     -> "flow ingestion = { stage load = from data }",
    "RetentionFlow" -> "flow RetentionFlow = { stage keep = from users }"
  )

  /** Stages that don't run when their upstream stages and flows succeed */
  private val skippedStages = Map(
    "resilient_pipeline" -> Set("fallback"),
    "complex_triggers"   -> Set("alert"),
    "daily_etl"          -> Set("alert"),
    "recovery"           -> Set("alert", "log"),
    "etl_recovery"       -> Set("notify")
  )

  private val snippets  = DocSnippet.extract(page, Files.readString(Path.of(page)))
  private val flowStart = """(?m)^flow (\w+)""".r
  private val flowUse   = """(?:depends on|run flow|if|->) (\w+)""".r

  private def flowNames(code: String): Set[String] =
    flowStart.findAllMatchIn(code).map(_.group(1)).toSet

  /** The definitions of the flows that the example only names */
  private def contextOf(code: String): Option[String] =
    val own = flowNames(code)
    flowUse
      .findAllMatchIn(code)
      .map(_.group(1))
      .filterNot(own.contains)
      .flatMap(n => otherFlows.get(n).orElse(snippets.map(_.code).find(flowNames(_).contains(n))))
      .toList
      .headOption

  private def compile(code: String): (CompilationUnit, Context) =
    val unit   = CompilationUnit.fromWvletString(code)
    val result = compiler.compileSingleUnit(unit)
    result.reportAllErrors
    (unit, result.context)

  private def execute(code: String): QueryResult =
    val (unit, ctx) = compile(code)
    val result      = executor.executeSingle(unit, ctx.withDebugRun(true))
    result.getError.foreach(throw _)
    result

  /** A failed stage is a row of the summary of `run flow`, not an error */
  private def summaryStates(result: QueryResult): List[Any] =
    result match
      case l: QueryResultList =>
        l.list.toList.flatMap(summaryStates)
      case t: TableRows =>
        t.rows.toList.flatMap(_.get("state"))
      case _ =>
        Nil

  private def runFlows(code: String): Unit =
    val (unit, compiled) = compile(code)
    given Context        = compiled.withCompilationUnit(unit).newContext(Symbol.NoSymbol)
    val runs             = FlowRunRegistry(Files.createTempDirectory("wv-flow-docs-runs"))
    val sinks            = List("email", "sms", "welcome").map { target =>
      new ActivationSink:
        override def name: String                               = target
        override def activate(request: ActivationRequest): Unit = ()
    }
    val flows = List.newBuilder[FlowDef]
    unit
      .resolvedPlan
      .traverse { case f: FlowDef =>
        flows += f
      }
    flows
      .result()
      .foreach { f =>
        val args = f
          .params
          .filter(_.defaultValue.isEmpty)
          .map(p =>
            FunctionArg(Some(Name.termName(p.name.name)), arguments(p.name.name), span = NoSpan)
          )
        val result = FlowExecutor(
          executor.getConnector(engine),
          workEnv,
          registry = Some(runs),
          activationSinks = sinks ++ FlowExecutor.defaultActivationSinks
        ).execute(f, args = args)
        result.getAllErrors.map(_.getMessage) shouldBe Nil
        val expected = skippedStages.getOrElse(f.name.name, Set.empty)
        result
          .stageResults
          .foreach { s =>
            val state =
              if expected.contains(s.name) then
                StageState.Skipped
              else
                StageState.Success
            s"${f.name.name}.${s.name}: ${s.state}" shouldBe s"${f.name.name}.${s.name}: ${state}"
          }
      }

  end runFlows

  for s <- snippets do
    val code =
      if s.code.startsWith("stage ") then
        s"""flow fragment = {
           |  stage entry = from users
           |  stage send = from users
           |${s.code}
           |}""".stripMargin
      else
        s.code
    test(s.testName) {
      val withContext = contextOf(code).map(_ + "\n\n").getOrElse("") + code
      try
        if compiledOnly.exists(code.contains) then
          compile(withContext)
        else if code.contains("run flow ") then
          summaryStates(execute(withContext)).filter(_ != "success") shouldBe Nil
        else
          runFlows(withContext)
      catch
        case e: WvletLangException =>
          fail(s"${e.getMessage}\n${withContext}")
    }

end FlowDocExamples

class FlowDocExamplesDuckDBTest extends FlowDocExamples:
  override protected def profile: Profile = Profile.defaultDuckDBProfile

class FlowDocExamplesEngineTest extends FlowDocExamples:
  private lazy val warehouse = s"target/engine-warehouse/flow-docs-${System.nanoTime()}"
  override protected def profile: Profile = WvletEngineProfiles.of(Map("warehouse" -> warehouse))

  // Transaction blocks write only to L-Store tables
  override protected def compiledOnly: List[String] = "transaction {" :: super.compiledOnly

class FlowDocExamplesLStoreTest extends FlowDocExamples:
  private lazy val database = s"target/engine-warehouse/flow-docs-lstore-${System.nanoTime()}"
  override protected def profile: Profile = WvletEngineProfiles.of(Map("lstore" -> database))
