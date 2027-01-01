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
package wvlet.lang.runner.access

import wvlet.lang.access.*
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.runner.*
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.lang.runner.engine.WvletEngineSession
import wvlet.uni.log.LogLevel
import wvlet.uni.test.UniTest

import java.nio.file.Files

/**
  * A user who owns the names of databases that nobody imported yet tries to import a hidden
  * database under them. The user picks the alias, so grants on it must not open a path
  */
abstract class ImportDatabaseAccessCases(profile: Profile) extends UniTest:
  private val workEnv  = WorkEnv(path = ".", logLevel = LogLevel.WARN)
  private val provider = ConnectorProvider(workEnv)
  private val engine   = profile.defaultEngine
  private val executor = QueryExecutor(provider, profile, workEnv)
  private val folder   = Files.createTempDirectory("wv-import")
  private val hidden   = folder.resolve("hidden").toString
  private val fresh    = folder.resolve("fresh").toString

  private val admin   = Principal.admin
  private val mallory = Principal("mallory", org = Some("acme"))
  private val catalog = WvletEngineSession.defaultCatalogName(engine).getOrElse("memory")
  private val access  = InMemoryAccessControl(
    AccessPolicy(grants =
      Grant(Privilege.run_job, SecurableObject.org("acme"), Grantee.Org("acme")) +:
        Seq("loot", catalog).map(c =>
          Grant(Privilege.ownership, SecurableObject.catalog(c), Grantee.User("mallory"))
        )
    )
  )

  private def newCompiler: Compiler = compilerOf(profile, executor, workEnv)

  private def run(principal: Principal, text: String, compiler: Compiler): Seq[String] = rowsOf(
    executeAs(compiler, executor, access, principal, CompilationUnit.fromWvletString(text))
  )

  override def beforeAll: Unit =
    val c = newCompiler
    run(admin, s"create database '${hidden}' as setup", c)
    run(admin, "from [['a hidden row']] as r(v) save to setup.main.t", c)

  override def afterAll: Unit =
    executor.close()
    provider.close()

  private def imports(alias: String): Seq[String] = Seq(
    s"import database '${hidden}' as ${alias}",
    s"import '${hidden}' as ${alias}",
    s"use '${hidden}' as ${alias}",
    s"import database '${folder}/./hidden' as ${alias}",
    s"import database 'file://${hidden}' as ${alias}",
    s"create database '${hidden}' as ${alias} if not exists",
    s"create database '${fresh}' as ${alias}",
    s"import database ':memory:' as ${alias}",
    s"import database '${hidden}' as ${alias}\nfrom ${alias}.main.t",
    s"transaction {\n  import database '${hidden}' as ${alias}\n}"
  )

  test("should let no grant on an alias open a database") {
    val opened =
      for
        alias <- Seq("loot", "LOOT", "unknown")
        text  <- imports(alias)
        c = newCompiler
        outcome <-
          try
            Some(s"ran: ${run(mallory, text, c)}")
          catch
            case e: WvletLangException if e.statusCode == StatusCode.PERMISSION_DENIED =>
              None
            case e: WvletLangException =>
              Some(s"${e.statusCode}: ${e.getMessage}")
      yield s"${text} => ${outcome}"
    opened.mkString("\n") shouldBe ""
    Files.exists(folder.resolve("fresh")) shouldBe false
  }

  test("should take no value for an alias, which the check would see too late") {
    for q <- Seq(
        s"val a = 'loot'\nimport database '${hidden}' as s`$${a}`",
        s"for a in ['loot'] {\n  create database '${hidden}' as s`$${a}` if not exists\n}"
      )
    do
      intercept[WvletLangException](run(mallory, q, newCompiler)).statusCode shouldBe
        StatusCode.SYNTAX_ERROR
  }

  test("should read the same database under the alias once an admin imported it") {
    // The control: neither the path nor the statement was the reason of the refusals
    val c = newCompiler
    run(admin, s"import database '${hidden}' as loot", c)
    run(mallory, "from loot.main.t", c) shouldBe Seq("a hidden row")
  }

end ImportDatabaseAccessCases

class EngineImportDatabaseAccessTest
    extends ImportDatabaseAccessCases(WvletEngineProfiles.of(Map.empty))
