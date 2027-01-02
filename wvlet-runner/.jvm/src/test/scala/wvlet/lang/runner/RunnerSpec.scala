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

import wvlet.uni.test.TestTag
import wvlet.uni.test.UniTest
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.runner.connector.ConnectorCatalogs
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.lang.runner.engine.WvletEngineSession

import scala.util.control.NonFatal

/** What the result of a spec file means for its test */
trait SpecResults extends UniTest:
  protected def workEnv: WorkEnv

  protected def handleResult(result: QueryResult): Unit =
    result
      .getWarning
      .foreach { w =>
        warn(w)
      }
    result.getError match
      case Some(e) =>
        throw e
      case None =>
      // ok

  protected def handleError: Throwable => Unit =
    case e: WvletLangException if e.statusCode.isUserError =>
      workEnv.errorLogger.error(e)
      fail(e.getMessage)
    case e: Throwable =>
      throw e

end SpecResults

/**
  * A spec that can't run on an engine. It must fail with the error stated here, so that an entry
  * goes away once the spec runs
  *
  * @param reason
  *   the missing feature, or why the spec is only for another engine
  * @param error
  *   a part of the error that the engine fails with
  */
case class KnownGap(reason: String, error: String)

trait RunnerSpec(
    specPath: String,
    // Specs that must not run, by file name, with the reason
    ignoredSpec: Map[String, String] = Map.empty,
    // Specs that fail on the engine, by file name
    knownGaps: Map[String, KnownGap] = Map.empty,
    parseOnly: Boolean = false,
    prepareTPCH: Boolean = false,
    prepareTPCDS: Boolean = false,
    // The profile to run specs on; DuckDB when unset
    engineProfile: Option[Profile] = None,
    tags: Seq[TestTag] = Nil
) extends SpecResults:
  override protected val workEnv = WorkEnv(path = specPath, logLevel = logger.getLogLevel)
  private val profile            = engineProfile.getOrElse(
    Profile
      .defaultDuckDBProfile
      .withProperty("prepareTPCH", prepareTPCH)
      .withProperty("prepareTPCDS", prepareTPCDS)
  )

  private val engine = profile.defaultEngine

  private val dbConnectorProvider = ConnectorProvider(workEnv)
  private val queryExecutor       = QueryExecutor(dbConnectorProvider, profile, workEnv)
  override def afterAll: Unit     =
    queryExecutor.close()
    dbConnectorProvider.close()

  private val compiler =
    val options = CompilerOptions(
      sourceFolders = List(specPath),
      workEnv = workEnv,
      dbType = engine.dbType
    )
    if parseOnly then
      Compiler.parseOnly(options)
    else
      Compiler(options) // Uses default allPhases

  compiler.setDefaultCatalog(
    ConnectorCatalogs.catalogOf(
      queryExecutor.getConnector(engine),
      engine,
      WvletEngineSession.defaultCatalogName(engine).getOrElse("memory"),
      "main"
    )
  )

  // Type the tables of the profile's other connectors (e.g. an `oltp` store) by connector name
  profile
    .connectors
    .filterNot(_ eq engine)
    .foreach { c =>
      val catalogName = c.catalog.getOrElse(c.name)
      compiler.addConnectorCatalog(
        c.name,
        wvlet
          .lang
          .catalog
          .LazyCatalog(
            catalogName,
            c.dbType,
            () =>
              ConnectorCatalogs.catalogOf(
                dbConnectorProvider.getConnector(c),
                c,
                catalogName,
                "main"
              )
          ),
        "main"
      )
    }

  // Compile all files in the source paths first
  for unit <- compiler.localCompilationUnits do
    test(unit.sourceFile.relativeFilePath.replaceAll("/", ":"), tags*) {
      ignoredSpec.get(unit.sourceFile.fileName).foreach(reason => ignore(reason))
      knownGaps.get(unit.sourceFile.fileName) match
        case Some(gap) =>
          checkGap(unit, gap)
        case None =>
          try
            handleResult(runSpec(unit))
          catch
            case NonFatal(e) =>
              handleError(e)
    }

  if ignoredSpec.nonEmpty || knownGaps.nonEmpty then
    test("every ignored spec and known gap names a spec file") {
      ignoredSpec.keySet ++
        knownGaps.keySet -- compiler.localCompilationUnits.map(_.sourceFile.fileName) shouldBe
        Set.empty
    }

  /** The error of a spec, whether it was thrown or is in the result */
  protected def errorOf(run: => QueryResult): Option[Throwable] =
    try
      run.getError
    catch
      case NonFatal(e) =>
        Some(e)

  private def checkGap(unit: CompilationUnit, gap: KnownGap): Unit =
    errorOf(runSpec(unit)) match
      case Some(e) if e.getMessage.contains(gap.error) =>
        ignore(gap.reason)
      case Some(e) =>
        fail(s"Expected an error with '${gap.error}', but got: ${e.getMessage}")
      case None =>
        fail("This spec runs now: remove it from the known gaps")

  protected def runSpec(unit: CompilationUnit): QueryResult =
    trace(s"compiling: ${unit.sourceFile}")
    val compileResult = compiler.compileSingleUnit(unit)
    trace(s"compiled: ${unit.sourceFile}")
    val result = queryExecutor.executeSingle(unit, compileResult.context.withDebugRun(true))
    debug(result.toPrettyBox(maxWidth = Some(120)))
    result

end RunnerSpec

class RunnerSpecBasic extends RunnerSpec("spec/basic")

class RunnerSpecTPCH extends RunnerSpec("spec/tpch", prepareTPCH = true)

class RunnerSpecTPCDS extends RunnerSpec("spec/tpcds", prepareTPCDS = true)

/**
  * Negative tests: each file states the error it must fail with in an `-- error: CODE text` line,
  * where the text is a part of the message
  */
trait NegativeSpec extends RunnerSpec:
  override protected def runSpec(unit: CompilationUnit): QueryResult =
    val actual = errorOf(super.runSpec(unit))
    RunnerSpecNeg.mismatch(unit.sourceFile.getContentAsString, actual).foreach(m => fail(m))
    QueryResult.empty

  // Failures of the expectation aren't errors that the file expects
  override protected def handleError: Throwable => Unit = e => throw e

class RunnerSpecNeg extends RunnerSpec("spec/neg") with NegativeSpec

object RunnerSpecNeg:
  private val Expected = """(?m)^\s*-- error: (\w+) (\S.*)$""".r

  /** Why the outcome of running a file isn't the error that its source states */
  def mismatch(source: String, actual: Option[Throwable]): Option[String] =
    (Expected.findAllMatchIn(source).toList, actual) match
      case (List(expected), Some(e: WvletLangException)) =>
        val (code, text) = (expected.group(1), expected.group(2).trim)
        Option.when(e.statusCode.name != code || !e.getMessage.contains(text))(
          s"Expected ${code} with '${text}', but got: ${e.getMessage}"
        )
      case (List(_), Some(e)) =>
        Some(s"Not a Wvlet error: ${e}")
      case (List(expected), None) =>
        Some(s"Ran without errors, but expected: ${expected.group(1)}")
      case (_, other) =>
        Some(
          s"The file must have one `-- error: CODE text` line. It ran with: ${other.map(
              _.getMessage
            )}"
        )

end RunnerSpecNeg

class RunnerSpecCDPBehavior
    extends RunnerSpec(
      "spec/cdp_behavior",
      knownGaps = Map(
        "customer.wv" ->
          KnownGap(
            "`_.max_by(time)` should keep the newest whole row of each group",
            "Referenced column \"_\" not found"
          )
      )
    )

class RunnerSpecSqlBasic
    extends RunnerSpec(
      "spec/sql/basic",
      knownGaps = Map(
        "at-alias.sql" ->
          KnownGap(
            "Checks only that AT parses as an alias: it reads columns that no table names",
            "does not have a column named \"id\""
          ),
        "alter-table.sql" ->
          KnownGap(
            "Checks only that the forms of ALTER TABLE parse: it changes a table that isn't there",
            "Table with name users does not exist"
          ),
        "create-table-comment.sql" ->
          KnownGap(
            "DuckDB has no COMMENT in the columns of CREATE TABLE",
            "syntax error at or near \"comment\""
          ),
        "create-table-with-trino.sql" ->
          KnownGap(
            "DuckDB has no CREATE TABLE with only properties",
            "syntax error at or near \")\""
          ),
        "json-object-trino.sql" ->
          KnownGap(
            "DuckDB's JSON_OBJECT has no ABSENT ON NULL or UNIQUE KEYS",
            "JSON_OBJECT with WITH UNIQUE KEYS is not supported for DuckDB"
          ),
        "show-create-view.sql" ->
          KnownGap("DuckDB has no SHOW CREATE VIEW", "syntax error at or near \"create\""),
        "date-time-function-calls.sql" ->
          KnownGap("DuckDB has no time(...) function", "syntax error at or near \"as\""),
        "tablesample.sql" ->
          KnownGap(
            "DuckDB takes no typed literal as a sampling percentage",
            "syntax error at or near \"DECIMAL\""
          ),
        "tablesample-unsupported.sql" ->
          KnownGap("Sampling forms that are not parsed yet", "Expected ')' after '50'")
      )
    )

class RunnerSpecBenchmark extends RunnerSpec("spec/benchmark")

class RunnerSpecSqlBenchmark extends RunnerSpec("spec/sql/benchmark")

class RunnerSpecSqlTPCH extends RunnerSpec("spec/sql/tpc-h", parseOnly = true, prepareTPCH = true)

class RunnerSpecSqlTPCDS extends RunnerSpec("spec/sql/tpc-ds", prepareTPCDS = true)
