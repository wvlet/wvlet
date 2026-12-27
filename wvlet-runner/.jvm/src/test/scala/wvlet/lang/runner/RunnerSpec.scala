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
import wvlet.lang.connector.duckdb.DuckDBConnector

import scala.util.control.NonFatal

trait RunnerSpec(
    specPath: String,
    ignoredSpec: Map[String, String] = Map.empty,
    parseOnly: Boolean = false,
    prepareTPCH: Boolean = false,
    prepareTPCDS: Boolean = false,
    // The profile to run specs on; DuckDB when unset
    engineProfile: Option[Profile] = None,
    tags: Seq[TestTag] = Nil
) extends UniTest:
  private val workEnv = WorkEnv(path = specPath, logLevel = logger.getLogLevel)
  private val profile = engineProfile.getOrElse(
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
      try
        handleResult(runSpec(unit))
      catch
        case NonFatal(e) =>
          handleError(e)
    }

  protected def specFileNames: Set[String] =
    compiler.localCompilationUnits.map(_.sourceFile.fileName).toSet

  protected def runSpec(unit: CompilationUnit): QueryResult =
    trace(s"compiling: ${unit.sourceFile}")
    val compileResult = compiler.compileSingleUnit(unit)
    trace(s"compiled: ${unit.sourceFile}")
    val result = queryExecutor.executeSingle(unit, compileResult.context.withDebugRun(true))
    debug(result.toPrettyBox(maxWidth = Some(120)))
    result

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
    val actual =
      try
        super.runSpec(unit).getError
      catch
        case NonFatal(e) =>
          Some(e)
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

class RunnerSpecCDPBehavior extends RunnerSpec("spec/cdp_behavior")

class RunnerSpecSqlBasic
    extends RunnerSpec(
      "spec/sql/basic",
      ignoredSpec = Map(
        "at-alias.sql"                 -> "Testing parser for AT as an alias - DuckDB reserves AT",
        "create-table-with-trino.sql"  -> "DuckDB has no properties of tables",
        "json-object-trino.sql"        -> "DuckDB's JSON_OBJECT has no ABSENT ON NULL or UNIQUE KEYS",
        "show-create-view.sql"         -> "SHOW CREATE VIEW execution not yet fully supported",
        "date-time-function-calls.sql" ->
          "Testing parser for date/time/timestamp functions - DuckDB lacks these functions",
        "nested-parentheses-tablesample.sql" -> "Handle engine specific samplign percentage",
        "tablesample.sql"                    -> "Handle engine specific samplign percentage",
        "tablesample-unsupported.sql"        -> "Sampling forms that are not parsed yet"
      )
    )

class RunnerSpecBenchmark extends RunnerSpec("spec/benchmark")

class RunnerSpecSqlBenchmark extends RunnerSpec("spec/sql/benchmark")

class RunnerSpecSqlTPCH extends RunnerSpec("spec/sql/tpc-h", parseOnly = true, prepareTPCH = true)

class RunnerSpecSqlTPCDS extends RunnerSpec("spec/sql/tpc-ds", prepareTPCDS = true)
