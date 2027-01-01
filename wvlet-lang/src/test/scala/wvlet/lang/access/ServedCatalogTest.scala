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
package wvlet.lang.access

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.Catalog
import wvlet.lang.catalog.Catalog.TableName
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.InMemoryCatalog
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.model.DataType
import wvlet.uni.test.UniTest

/**
  * A Snowflake or Trino connection serves its configured catalog and the catalogs it lists; under
  * an access policy, other catalogs its credential reaches are absent to non-admins, even when a
  * grant names them
  */
class ServedCatalogTest extends UniTest:

  private def newCatalog(name: String): InMemoryCatalog =
    val c = InMemoryCatalog(name, Nil, DBType.Trino)
    for schema <- Seq("analytics", "information_schema") do
      c.createSchema(Catalog.TableSchema(Some(name), schema), Catalog.CreateMode.FAIL_IF_EXISTS)
      c.createTable(
        Catalog.TableDef(
          TableName(Some(name), Some(schema), "daily"),
          Seq(Catalog.TableColumn("id", DataType.LongType))
        ),
        Catalog.CreateMode.FAIL_IF_EXISTS
      )
    c

  private def grantOf(s: String): Grant =
    val (priv, rest)  = s.span(_ != ' ')
    val Array(on, to) = rest.trim.stripPrefix("on ").split(" to ")
    Grant(Privilege.parse(priv), SecurableObject.parse(on), Grantee.parse(to))

  // alice may read every catalog named here, including ones no connection serves
  private val policy = AccessPolicy(
    grants = (
      Seq("hive", "iceberg", "secret", "fin").map(c => s"read on catalog ${c} to user alice") :+
        "run_job on org acme to org acme"
    ).map(grantOf)
  )

  private val alice = Principal("alice", org = Some("acme"))

  // Connector `tr` (Trino) serves hive and iceberg and is the active connection; its credential
  // also reaches `secret`. Connector `b` serves `fin`
  private val profile = Profile(
    "test",
    Seq(
      ConnectorConfig("tr", "trino", catalog = Some("hive")).withProperty("catalogs", "iceberg"),
      ConnectorConfig("b", "snowflake", catalog = Some("fin"))
    )
  )

  private def newCompiler(principal: Principal): Compiler =
    val c       = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = DBType.Trino))
    val tr      = Map("hive" -> newCatalog("hive"))
    val reached = scala.collection.mutable.Map.empty[String, Catalog]
    def trCatalog(name: String): Catalog = tr.getOrElse(
      name,
      reached.getOrElseUpdate(name, newCatalog(name))
    )
    c.setDefaultCatalog(trCatalog("hive"))
    c.setDefaultSchema("analytics")
    c.addConnectorCatalog("tr", trCatalog("hive"), "analytics", Some(trCatalog))
    c.addConnectorCatalog("b", newCatalog("fin"), "analytics")
    c.setAccessControl(principal, InMemoryAccessControl(policy))
    c.setDefaultConnectionName("tr")
    c.setServedCatalogs(profile.servedCatalogs)
    c

  private def sqlOf(compiler: Compiler, wv: String): String =
    val unit   = CompilationUnit.fromWvletString(wv)
    val result = compiler.compileSingleUnit(unit)
    if result.hasFailures then
      throw result.failureException
    GenSQL.generateSQL(unit)(using result.context)

  private def denied(wv: String): Unit =
    intercept[WvletLangException](sqlOf(newCompiler(alice), wv)).statusCode shouldBe
      StatusCode.PERMISSION_DENIED

  private def notFound(wv: String): WvletLangException =
    val e = intercept[WvletLangException](sqlOf(newCompiler(alice), wv))
    e.statusCode shouldNotBe StatusCode.PERMISSION_DENIED
    e.getMessage shouldContain "not found"
    e

  test("should list the catalogs Snowflake and Trino connectors serve") {
    profile.servedCatalogs shouldBe Map("tr" -> Set("hive", "iceberg"), "b" -> Set("fin"))
    ConnectorConfig("x", "trino").withProperty("catalogs", Seq("a", " b ")).listedCatalogs shouldBe
      Seq("a", "b")
    // Other connector types are not bound to catalogs
    Profile("p", Seq(ConnectorConfig("d", "duckdb", catalog = Some("memory"))))
      .servedCatalogs shouldBe Map.empty
  }

  test("should reject two connections serving one catalog") {
    val dup = profile.withConnectors(
      profile.connectors :+ ConnectorConfig("c", "trino", catalog = Some("FIN"))
    )
    val e = intercept[WvletLangException](dup.checkServedCatalogs())
    e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    e.getMessage shouldContain "'fin'"
    profile.checkServedCatalogs() shouldBe profile
  }

  test("should read catalogs the connection serves") {
    sqlOf(newCompiler(alice), "from daily") shouldContain "daily"
    sqlOf(newCompiler(alice), "from tr.iceberg.analytics.daily") shouldContain "iceberg"
    sqlOf(newCompiler(alice), "from iceberg.analytics.daily") shouldContain "iceberg"
    sqlOf(newCompiler(alice), "from b.analytics.daily") shouldContain "fin"
  }

  test("should hide a granted catalog the connection doesn't serve") {
    // Unresolved 4-part names need an admin
    denied("from tr.secret.analytics.daily")
    notFound("from secret.analytics.daily")
    // `fin` belongs to connection b: through the active connection it would be another database
    notFound("from fin.analytics.daily")
    denied("from tr.fin.analytics.daily")
  }

  test("should check a pinned model's body against its connector") {
    sqlOf(newCompiler(alice), "model m in b = { from analytics.daily }\nfrom m") shouldContain
      "daily"
  }

  test("should serve a connector's own name when it has no catalog") {
    Profile("p", Seq(ConnectorConfig("tr", "trino"))).servedCatalogs shouldBe Map("tr" -> Set("tr"))
  }

  test("should let admins reach any catalog") {
    for c <- Seq("secret", "fin", "system") do
      sqlOf(newCompiler(Principal.admin), s"from tr.${c}.analytics.daily") shouldContain c
    sqlOf(newCompiler(Principal.admin), "from fin.analytics.daily") shouldContain "fin"
  }

  test("should hide writes and use of catalogs the connection doesn't serve") {
    notFound("from daily save to secret.analytics.copy")
    notFound("from daily append to fin.analytics.daily")
    notFound("drop table secret.analytics.daily")
    notFound("use database secret")
    notFound("use tr.secret.analytics")
    notFound("use connector tr.secret.analytics")
    sqlOf(newCompiler(alice), "use tr.iceberg.analytics")
  }

  test("should check system schemas like any schema") {
    sqlOf(newCompiler(alice), "from information_schema.daily") shouldContain "information_schema"
    val bob = Principal("bob", org = Some("acme"))
    val e = intercept[WvletLangException](sqlOf(newCompiler(bob), "from information_schema.daily"))
    e.statusCode shouldNotBe StatusCode.PERMISSION_DENIED
    // Trino's `system` catalog is a catalog like others: unlisted, it is absent
    denied("from tr.system.analytics.daily")
  }

end ServedCatalogTest
