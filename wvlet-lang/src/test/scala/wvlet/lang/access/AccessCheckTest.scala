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
import wvlet.lang.catalog.InMemoryCatalog
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.model.DataType
import wvlet.uni.test.UniTest

class AccessCheckTest extends UniTest:

  private def newCatalog(name: String): InMemoryCatalog =
    val c = InMemoryCatalog(name, Nil, DBType.DuckDB)
    for (schema, tables) <- Seq("analytics" -> Seq("daily", "weekly"), "raw" -> Seq("events")) do
      c.createSchema(Catalog.TableSchema(Some(name), schema), Catalog.CreateMode.FAIL_IF_EXISTS)
      tables.foreach { t =>
        c.createTable(
          Catalog.TableDef(
            TableName(Some(name), Some(schema), t),
            Seq(
              Catalog.TableColumn("id", DataType.LongType),
              Catalog.TableColumn("v", DataType.StringType)
            )
          ),
          Catalog.CreateMode.FAIL_IF_EXISTS
        )
      }
    c

  private val policy = AccessPolicy(
    groups = Map("analysts" -> Set("alice"), "ops" -> Set("bob")),
    grants = Seq(
      "usage on catalog sales to group analysts",
      "read on schema sales.analytics to group analysts",
      "usage on catalog sales to group ops",
      "usage on schema sales.raw to group ops",
      "read on table sales.analytics.daily to group ops",
      "usage on schema sales.analytics to group ops",
      "read on schema sales.analytics to user carol"
    ).map(grantOf)
  )

  private def grantOf(s: String): Grant =
    val (priv, rest)  = s.span(_ != ' ')
    val Array(on, to) = rest.trim.stripPrefix("on ").split(" to ")
    Grant(Privilege.parse(priv), SecurableObject.parse(on), Grantee.parse(to))

  private val alice = Principal("alice")
  private val bob   = Principal("bob")
  private val carol = Principal("carol")

  private def newCompiler(
      principal: Principal,
      ac: AccessControl = InMemoryAccessControl(policy)
  ): Compiler =
    val c = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = DBType.DuckDB))
    c.setDefaultCatalog(newCatalog("sales"))
    c.setDefaultSchema("analytics")
    c.addConnectorCatalog("hr", newCatalog("hr"), "analytics")
    c.setAccessControl(principal, ac)
    c

  // The SQL of the query, or the compile error
  private def sqlOf(compiler: Compiler, wv: String, isSQL: Boolean = false): String =
    val unit =
      if isSQL then
        CompilationUnit.fromSqlString(wv)
      else
        CompilationUnit.fromWvletString(wv)
    val result = compiler.compileSingleUnit(unit)
    if result.hasFailures then
      throw result.failureException
    GenSQL.generateSQL(unit)(using result.context)

  private def failure(compiler: Compiler, wv: String): WvletLangException =
    intercept[WvletLangException](sqlOf(compiler, wv))

  test("should read a table under a granted schema") {
    sqlOf(newCompiler(alice), "from daily") shouldContain "daily"
    sqlOf(newCompiler(alice), "from sales.analytics.weekly") shouldContain "weekly"
  }

  test("should report objects without usage as not found") {
    // alice sees catalog sales and its schema analytics, but not schema raw
    failure(newCompiler(alice), "from raw.events").statusCode shouldBe StatusCode.TABLE_NOT_FOUND
    // carol may read the schema, but has no usage on its catalog
    val e = failure(newCompiler(carol), "from daily")
    e.statusCode shouldNotBe StatusCode.PERMISSION_DENIED
    e.getMessage shouldContain "daily"
    // No grant at all on the hr catalog
    val hr = failure(newCompiler(alice), "from hr.analytics.daily")
    hr.statusCode shouldNotBe StatusCode.PERMISSION_DENIED
  }

  test("should hide a connector's table as if it were absent") {
    val e = failure(newCompiler(alice), "from hr.daily")
    e.statusCode shouldNotBe StatusCode.PERMISSION_DENIED
    sqlOf(newCompiler(Principal.admin), "from hr.daily") shouldContain "daily"
  }

  test("should deny reading a visible table without read") {
    val e = failure(newCompiler(bob), "from raw.events")
    e.statusCode shouldBe StatusCode.PERMISSION_DENIED
    e.getMessage shouldContain "read"
    e.getMessage shouldContain "sales.raw.events"
  }

  test("should check tables in joins and subqueries") {
    val ok = sqlOf(newCompiler(bob), "from daily")
    ok shouldContain "daily"
    failure(newCompiler(bob), "from daily join weekly on daily.id = weekly.id").statusCode shouldBe
      StatusCode.PERMISSION_DENIED
    failure(
      newCompiler(bob),
      "from daily where exists { from raw.events as e where e.id = daily.id }"
    ).statusCode shouldBe StatusCode.PERMISSION_DENIED
  }

  test("should check a model's body with the caller's grants") {
    val defs = "model m = { from raw.events }\n"
    // Defining a model the caller can't read is fine; using it is not
    sqlOf(newCompiler(bob), defs + "from daily") shouldContain "daily"
    failure(newCompiler(bob), defs + "from m").statusCode shouldBe StatusCode.PERMISSION_DENIED
    sqlOf(newCompiler(Principal.admin), defs + "from m") shouldContain "events"
  }

  test("should need create on the schema to save a new table") {
    failure(newCompiler(alice), "from daily save to analytics.daily_copy").statusCode shouldBe
      StatusCode.PERMISSION_DENIED
    val ac = InMemoryAccessControl(policy)
    ac.grant(grantOf("create on schema sales.analytics to user alice"))
    sqlOf(newCompiler(alice, ac), "from daily save to analytics.daily_copy") shouldContain
      "daily_copy"
  }

  test("should need write to delete from a table") {
    failure(newCompiler(alice), "from daily where id = 1 delete").statusCode shouldBe
      StatusCode.PERMISSION_DENIED
    val ac = InMemoryAccessControl(policy)
    ac.grant(grantOf("write on table sales.analytics.daily to group analysts"))
    sqlOf(newCompiler(alice, ac), "from daily where id = 1 delete") shouldContain "delete"
  }

  test("should deny raw SQL without usage on the connection") {
    failure(newCompiler(alice), """from sql"select 1 as x"""").statusCode shouldBe
      StatusCode.PERMISSION_DENIED
    val ac = InMemoryAccessControl(policy)
    ac.grant(grantOf("usage on connection sales to user alice"))
    sqlOf(newCompiler(alice, ac), """from sql"select 1 as x"""") shouldContain "select 1"
  }

  test("should deny local files to non-admins") {
    failure(newCompiler(alice), "from 'data.parquet'").statusCode shouldBe
      StatusCode.PERMISSION_DENIED
  }

  test("should list only visible tables and schemas") {
    val tables = sqlOf(newCompiler(alice), "show tables")
    tables shouldContain "daily"
    tables shouldContain "weekly"
    sqlOf(newCompiler(alice), "show tables in raw") shouldNotContain "events"
    val schemas = sqlOf(newCompiler(alice), "show schemas")
    schemas shouldContain "analytics"
    schemas shouldNotContain "raw"
  }

  test("should report show of a hidden table as not found") {
    def sqlFailure(sql: String) = intercept[WvletLangException](
      sqlOf(newCompiler(alice), sql, isSQL = true)
    )
    sqlFailure("show columns from raw.events").statusCode shouldBe StatusCode.TABLE_NOT_FOUND
  }

  test("should check a save into an unknown catalog as a write to an existing table") {
    val ac = InMemoryAccessControl(policy)
    ac.grant(grantOf("usage on catalog other to user alice"))
    ac.grant(grantOf("usage on schema other.s to user alice"))
    ac.grant(grantOf("create on schema other.s to user alice"))
    failure(newCompiler(alice, ac), "from daily save to other.s.t").statusCode shouldBe
      StatusCode.PERMISSION_DENIED
  }

  test("should compile the same SQL for an admin as without a policy") {
    val queries = Seq(
      "from daily",
      "from raw.events join daily on events.id = daily.id select events.v",
      "show tables",
      "model m = { from raw.events }\nfrom m"
    )
    queries.foreach { q =>
      val plain = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = DBType.DuckDB))
      plain.setDefaultCatalog(newCatalog("sales"))
      plain.setDefaultSchema("analytics")
      sqlOf(newCompiler(Principal.admin), q) shouldBe sqlOf(plain, q)
    }
  }

  test("should treat a grant on a container as covering what is inside") {
    policy.check(
      alice,
      SecurableObject.table("sales", "analytics", "daily"),
      Privilege.read
    ) shouldBe true
    policy.check(
      alice,
      SecurableObject.table("Sales", "Analytics", "Daily"),
      Privilege.read
    ) shouldBe true
    policy.check(alice, SecurableObject.table("sales", "raw", "events"), Privilege.read) shouldBe
      false
    policy.check(alice, SecurableObject.schema("sales", "analytics"), Privilege.write) shouldBe
      false
    // usage on a catalog shows the catalog, not the schemas in it
    policy.check(alice, SecurableObject.schema("sales", "raw"), Privilege.usage) shouldBe false
    policy.check(alice, SecurableObject.schema("sales", "analytics"), Privilege.usage) shouldBe true
  }

  test("should parse database as an alias of catalog") {
    SecurableObject.parse("database sales") shouldBe SecurableObject.catalog("sales")
  }

end AccessCheckTest
