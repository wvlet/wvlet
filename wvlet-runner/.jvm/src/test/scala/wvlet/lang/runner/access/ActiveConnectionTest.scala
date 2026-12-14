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
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.runner.*
import wvlet.lang.runner.connector.ConnectorCatalogs
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.lang.runner.engine.WvletEngineSession
import wvlet.uni.log.LogLevel
import wvlet.uni.test.UniTest

/** `use <connector>` moves raw SQL's `usage` check to the connection it switched to */
class ActiveConnectionTest extends UniTest:
  private val workEnv = WorkEnv(path = ".", logLevel = LogLevel.WARN)
  private val profile = Profile(
    "two-engines",
    Seq(
      ConnectorConfig(name = "w1", `type` = "wvlet"),
      ConnectorConfig(name = "w2", `type` = "wvlet", catalog = Some("w2cat"))
    )
  )

  private val engine   = profile.defaultEngine
  private val provider = ConnectorProvider(workEnv)
  private val executor = QueryExecutor(provider, profile, workEnv)
  private val compiler =
    val c = Compiler(
      CompilerOptions(sourceFolders = Nil, workEnv = workEnv, dbType = engine.dbType)
    )
    c.setDefaultCatalog(
      ConnectorCatalogs.catalogOf(
        executor.getConnector(engine),
        engine,
        WvletEngineSession.defaultCatalogName(engine).getOrElse("memory"),
        "main"
      )
    )
    c.setDefaultConnectionName(engine.name)
    ConnectorCatalogs.register(c, profile, executor.getConnector, executor.isEngineConnector)
    c

  private val access = InMemoryAccessControl(
    AccessPolicy(grants =
      Seq(
        Grant(Privilege.usage, SecurableObject.connection("w1"), Grantee.User("alice")),
        Grant(Privilege.run_job, SecurableObject.parse("org acme"), Grantee.parse("org acme"))
      )
    )
  )

  override def afterAll: Unit =
    executor.close()
    provider.close()

  private val alice = Principal("alice", org = Some("acme"))

  private def compileAs(principal: Principal, text: String): CompilationUnit =
    compiler.setAccessControl(principal, access)
    val unit   = CompilationUnit.fromWvletString(text)
    val result = compiler.compileSingleUnit(unit)
    if result.hasFailures then
      throw result.failureException
    unit

  test("should check raw SQL against the connection `use` switched to") {
    val rawSQL = """from sql"select 1 as x""""
    compileAs(alice, rawSQL)
    val unit = compileAs(Principal.admin, "use connector w2")
    executor.executeSingle(unit, compiler.compileSingleUnit(unit).context)
    val e = intercept[WvletLangException](compileAs(alice, rawSQL))
    e.statusCode shouldBe StatusCode.PERMISSION_DENIED
    e.getMessage shouldContain "connection w2"
  }

end ActiveConnectionTest
