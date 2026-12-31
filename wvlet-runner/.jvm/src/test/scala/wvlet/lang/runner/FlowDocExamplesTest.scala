package wvlet.lang.runner

import wvlet.lang.api.WvletLangException
import wvlet.lang.api.v1.flow.StageState
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.Symbol
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.model.plan.FlowDef
import wvlet.lang.runner.connector.ConnectorCatalogs
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.lang.runner.engine.WvletEngineSession
import wvlet.uni.test.UniTest

import java.nio.file.Files

/**
  * Compiles every example of the flow page of the docs against the tables it reads, and runs it
  * unless it needs a server or waits for days
  */
abstract class FlowDocExamples extends UniTest:
  import FlowDocCases.{argumentsOf, sinks, skippedStages, snippets, tables}

  protected def profile: Profile

  /** Text in the examples that are only compiled, because running them needs more than an engine */
  protected def compiledOnly: List[String] = FlowDocCases.compiledOnly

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
    val flows            = List.newBuilder[FlowDef]
    unit
      .resolvedPlan
      .traverse { case f: FlowDef =>
        flows += f
      }
    flows
      .result()
      .foreach { f =>
        val args   = argumentsOf(f)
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
    val code = FlowDocCases.codeOf(s)
    test(s.testName) {
      val withContext = FlowDocCases.withContext(code)
      try
        if compiledOnly.exists(code.contains) then
          compile(withContext)
        else if code.contains("run flow ") then
          val states = summaryStates(execute(withContext))
          states.filter(_ != "success") shouldBe Nil
          if !code.contains("where state != 'success'") then
            states.isEmpty shouldBe false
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
