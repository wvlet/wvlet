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

/**
  * Statements run on the wvlet engine as a principal under a policy: the check, the hiding, and the
  * scan assertion on the execution path (after model expansion)
  */
class EngineAccessControlTest extends UniTest:
  private val workEnv  = WorkEnv(path = ".", logLevel = LogLevel.WARN)
  private val profile  = WvletEngineProfiles.of()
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
    c

  private val catalog = compiler.getDefaultCatalog.catalogName
  private val access  = InMemoryAccessControl(
    AccessPolicy(grants =
      Seq(
        Grant(Privilege.run_job, SecurableObject.org("acme"), Grantee.Org("acme")),
        Grant(Privilege.usage, SecurableObject.catalog(catalog), Grantee.Group("staff")),
        Grant(Privilege.usage, SecurableObject.schema(catalog, "main"), Grantee.Group("staff")),
        Grant(
          Privilege.read,
          SecurableObject.table(catalog, "main", "acl_orders"),
          Grantee.User("alice")
        ),
        Grant(Privilege.create, SecurableObject.schema(catalog, "main"), Grantee.User("carol")),
        Grant(
          Privilege.write,
          SecurableObject.table(catalog, "main", "acl_new"),
          Grantee.User("carol")
        ),
        Grant(
          Privilege.read,
          SecurableObject.table(catalog, "main", "acl_new"),
          Grantee.User("carol")
        ),
        Grant(
          Privilege.read,
          SecurableObject.table(catalog, "main", "acl_view"),
          Grantee.User("alice")
        ),
        Grant(
          Privilege.write,
          SecurableObject.table(catalog, "main", "acl_updates"),
          Grantee.User("alice")
        ),
        Grant(
          Privilege.read,
          SecurableObject.table(catalog, "main", "acl_updates"),
          Grantee.User("alice")
        )
      )
    )
  )

  override def afterAll: Unit =
    executor.close()
    provider.close()

  private def run(principal: Principal, text: String): Seq[Seq[Any]] =
    compiler.setAccessControl(principal, access)
    val unit   = CompilationUnit.fromWvletString(text)
    val result = compiler.compileSingleUnit(unit)
    if result.hasFailures then
      throw result.failureException
    val r                                         = executor.executeSingle(unit, result.context)
    def flatten(q: QueryResult): Seq[QueryResult] =
      q match
        case l: QueryResultList =>
          l.list.flatMap(flatten)
        case p: PlanResult =>
          flatten(p.result)
        case other =>
          Seq(other)
    val all = flatten(r)
    all.flatMap(_.getError).headOption.foreach(throw _)
    all
      .collect { case t: TableRows =>
        t.rows.map(_.values.toSeq)
      }
      .lastOption
      .getOrElse(Nil)

  private val alice = Principal("alice", groups = Set("staff"), org = Some("acme"))
  private val carol = Principal("carol", groups = Set("staff"), org = Some("acme"))
  private val bob   = Principal("bob", groups = Set("staff"), org = Some("acme"))

  run(
    Principal.admin,
    """from [[1, 'a'], [2, 'b']] as t(id, v)
      |save to acl_orders
      |;
      |from [[1, 'x']] as t(id, v)
      |save to acl_secrets""".stripMargin
  )

  test("should check a table that the script creates") {
    val save  = "from [[1, 'b'], [2, 'c']] as t(id, v)\nsave to acl_new\n\n"
    val model = "model m = {\n  from acl_new\n}\n\nfrom m where v.like('b%') select id"
    run(carol, save + "from acl_new where v.like('b%') select id") shouldBe Seq(Seq(1))
    run(Principal.admin, "drop table acl_new")
    run(carol, save + model) shouldBe Seq(Seq(1))
    run(Principal.admin, "drop table acl_new")
    for q <- Seq("from acl_new where v.like('b%') select id", model) do
      intercept[WvletLangException](run(bob, q)).statusCode shouldBe StatusCode.PERMISSION_DENIED
  }

  test("should run a granted read, also through a model") {
    run(alice, "from acl_orders select id order by id") shouldBe Seq(Seq(1), Seq(2))
    run(alice, "model recent = { from acl_orders where id > 1 }\nfrom recent select id") shouldBe
      Seq(Seq(2))
  }

  test("should read a view with read on the view alone, and make one only over readable tables") {
    run(Principal.admin, "from acl_secrets select v save as view acl_view")
    run(alice, "from acl_view") shouldBe Seq(Seq("x"))
    for (who, query) <- Seq(
        bob   -> "from acl_view",
        alice -> "from acl_secrets save as view acl_leak",
        alice -> "drop view acl_view",
        alice -> "import ':memory:' as acl_mem"
      )
    do
      intercept[WvletLangException](run(who, query)).statusCode shouldBe
        StatusCode.PERMISSION_DENIED
  }

  test("should update a table with write, reading only what the principal may read") {
    run(Principal.admin, "from [[1, 'a']] as t(id, v)\nsave to acl_updates")
    run(alice, "from acl_updates where id = 1 update v = 'b'")
    run(alice, "from acl_updates select v") shouldBe Seq(Seq("b"))
    for query <- Seq(
        "from acl_orders update v = 'c'",
        "from acl_updates update v = (from acl_secrets select v)",
        "from acl_updates where id in (from acl_secrets select id) update v = 'c'"
      )
    do
      intercept[WvletLangException](run(alice, query)).statusCode shouldBe
        StatusCode.PERMISSION_DENIED
  }

  test("should deny reading a table without read") {
    val e = intercept[WvletLangException](run(bob, "from acl_orders"))
    e.statusCode shouldBe StatusCode.PERMISSION_DENIED
    val viaModel = intercept[WvletLangException](
      run(alice, "model leak = { from acl_secrets }\nfrom leak")
    )
    viaModel.statusCode shouldBe StatusCode.PERMISSION_DENIED
  }

  test("should deny saving without create or write") {
    val e = intercept[WvletLangException](run(alice, "from acl_orders save to acl_copy"))
    e.statusCode shouldBe StatusCode.PERMISSION_DENIED
  }

  test("should hide the tables of a schema without usage") {
    val outsider = Principal("eve")
    intercept[WvletLangException](run(outsider, "from acl_orders")).statusCode shouldNotBe
      StatusCode.PERMISSION_DENIED
    run(outsider, "show tables") shouldBe Nil
    run(alice, "show tables").flatten shouldContain "acl_orders"
  }

  test("should grant and revoke with statements, never sent to the engine") {
    val e = intercept[WvletLangException](run(alice, "grant read on table acl_secrets to user bob"))
    e.statusCode shouldBe StatusCode.PERMISSION_DENIED
    intercept[WvletLangException](run(bob, "from acl_secrets")).statusCode shouldBe
      StatusCode.PERMISSION_DENIED

    run(Principal.admin, "grant read on table acl_secrets to user bob")
    run(bob, "from acl_secrets select id") shouldBe Seq(Seq(1))
    run(Principal.admin, "show grants on table acl_secrets") shouldBe
      Seq(Seq("read", "table", s"${catalog}.main.acl_secrets", "user", "bob"))
    run(bob, "show grants").map(_.head) shouldContain "read"

    run(Principal.admin, "revoke read on table acl_secrets from user bob")
    intercept[WvletLangException](run(bob, "from acl_secrets")).statusCode shouldBe
      StatusCode.PERMISSION_DENIED
    run(Principal.admin, "show grants on table acl_secrets") shouldBe Nil
  }

end EngineAccessControlTest
