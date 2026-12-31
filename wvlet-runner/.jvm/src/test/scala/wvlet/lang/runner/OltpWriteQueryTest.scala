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

import wvlet.lang.access.*
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.LazyCatalog
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.runner.connector.ConnectorCatalogs
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.lang.runner.connector.KeyedWrites
import wvlet.uni.log.LogLevel
import wvlet.uni.test.UniTest

/** Wvlet `append`, `update`, and `delete` statements writing the tables of an `oltp` connector */
class OltpWriteQueryTest extends UniTest:
  private val workEnv = WorkEnv(path = ".", logLevel = LogLevel.WARN)
  private val engine  = ConnectorConfig(name = "wvlet", `type` = "wvlet", default = true)
  private val app     = ConnectorConfig(
    name = "app",
    `type` = "oltp",
    properties = Map(
      "ddl" -> """create table accounts (id bigint primary key, name text, balance bigint);
          |create index on accounts (name);
          |create table kv (k bigint primary key, v text);
          |create table stock (w_id int, item text, qty int, primary key (w_id, item));
          |""".stripMargin
    )
  )

  // A second OLTP store, for blocks writing two stores
  private val other = ConnectorConfig(
    name = "other",
    `type` = "oltp",
    properties = Map("ddl" -> "create table kv (k bigint primary key, v text);")
  )

  private val profile  = Profile(name = "dev", connectors = Seq(engine, app, other))
  private val provider = ConnectorProvider(workEnv)
  // Runs once at the next statement result, between that statement and the ones after it
  private var onNextResult: Option[() => Unit] = None

  private val executor =
    new QueryExecutor(provider, profile, workEnv):
      override protected def onResult(result: QueryResult): Unit =
        val hook = onNextResult
        onNextResult = None
        hook.foreach(_())

  private val compiler = Compiler(
    CompilerOptions(sourceFolders = List("."), workEnv = workEnv, catalog = Some("memory"))
  )

  profile
    .connectors
    .foreach { c =>
      val catalogName = c.catalog.getOrElse(c.name)
      compiler.addConnectorCatalog(
        c.name,
        LazyCatalog(
          catalogName,
          c.dbType,
          () => ConnectorCatalogs.catalogOf(provider.getConnector(c), c, catalogName, "main")
        ),
        "main"
      )
    }

  compiler.setDefaultCatalog(
    ConnectorCatalogs.catalogOf(provider.getConnector(engine), engine, "wvlet", "main")
  )

  compiler.setDefaultSchema("main")

  private val store = provider.getConnector(app).keyedTables.get

  override def afterAll: Unit =
    executor.close()
    provider.close()

  private def run(statement: String): Seq[String] =
    val unit   = CompilationUnit.fromWvletString(statement)
    val result = compiler.compileSingleUnit(unit)
    if result.hasFailures then
      throw result.failureException
    def flatten(q: QueryResult): Seq[QueryResult] =
      q match
        case l: QueryResultList =>
          l.list.flatMap(flatten)
        case p: PlanResult =>
          flatten(p.result)
        case other =>
          Seq(other)
    // A debug run evaluates `test` lines, as `wvlet run` does
    val all = flatten(executor.executeSingle(unit, result.context.withDebugRun(true)))
    all.flatMap(_.getError).headOption.foreach(throw _)
    all.lastOption.map(_.toTSV.linesIterator.drop(1).filter(_.nonEmpty).toList).getOrElse(Nil)

  private def error(statement: String): WvletLangException = intercept[WvletLangException](
    run(statement)
  )

  test("should upsert rows by primary key with append on") {
    run(
      "append to app.accounts on id { from [[1, 'alice', 100], [2, 'bob', 200]] as t(id, name, balance) }"
    )
    run(
      "from [[2, 'bob', 250], [3, 'carol', 300]] as t(id, name, balance) append to app.accounts on id"
    )
    run("from app.accounts where id <= 3 select id, balance order by id") shouldBe
      Seq("1\t100", "2\t250", "3\t300")
    // The index follows the replaced rows
    run("from app.accounts where name = 'bob' select balance") shouldBe Seq("250")
  }

  test("should keep stored values of columns an append on doesn't give") {
    run("append to app.accounts on id { from [[10, 'judy', 1000]] as t(id, name, balance) }")
    run("append to app.accounts on id { from [[10, 1001]] as t(id, balance) }")
    run("from app.accounts where id = 10 select name, balance") shouldBe Seq("judy\t1001")
  }

  test("should require the primary key in append on") {
    error("append to app.accounts on name { from [['x', 1, 1]] as t(name, id, balance) }")
      .getMessage shouldContain "must name its primary key: id"
  }

  test("should insert with append and reject a duplicate key without writing any row") {
    run("append to app.kv { from [[1, 'a'], [2, 'b']] as t(k, v) }")
    val e = error("append to app.kv { from [[3, 'c'], [1, 'x']] as t(k, v) }")
    e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    e.getMessage shouldContain "Duplicate key (1) in kv"
    run("from app.kv select k, v order by k") shouldBe Seq("1\ta", "2\tb")
  }

  test("should append rows computed from the same table") {
    run("append to app.kv on k { from [[20, 'twenty']] as t(k, v) }")
    run("from app.kv where k = 20 select k + 1 as k, v append to app.kv")
    run("from app.kv where k between 20 and 21 select k, v order by k") shouldBe
      Seq("20\ttwenty", "21\ttwenty")
  }

  test("should update rows by key, by index, and by any filter") {
    run(
      "append to app.accounts on id { from [[30, 'xavier', 30], [31, 'yolanda', 31], [32, 'zed', 32]] as t(id, name, balance) }"
    )
    run("from app.accounts where id = 30 update balance = balance - 10")
    run("from app.accounts where name = 'yolanda' update balance = balance * 2, name = 'yoli'")
    run("from app.accounts where id >= 30 and balance > 31 update balance = balance + 1")
    run("from app.accounts where id >= 30 select id, name, balance order by id") shouldBe
      Seq("30\txavier\t20", "31\tyoli\t63", "32\tzed\t33")
    run("from app.accounts where name = 'yolanda' select id") shouldBe Nil
    run("from app.accounts where name = 'yoli' select id") shouldBe Seq("31")
  }

  test("should move a row whose key an update changes") {
    run("append to app.kv on k { from [[40, 'forty']] as t(k, v) }")
    run("from app.kv where k = 40 update k = 41")
    run("from app.kv where k >= 40 and k < 50 select k, v") shouldBe Seq("41\tforty")
    run("append to app.kv on k { from [[42, 'other']] as t(k, v) }")
    error("from app.kv where k = 41 update k = 42").getMessage shouldContain "Duplicate key (42)"
    // Rows shifting keys among themselves don't collide, whatever order they're written in
    run("from app.kv where k >= 41 and k < 50 update k = k + 1")
    run("from app.kv where k >= 40 and k < 50 select k, v order by k") shouldBe
      Seq("42\tforty", "43\tother")
    error("from app.kv where k >= 42 and k < 50 update k = 1").getMessage shouldContain
      "Duplicate key (1)"
  }

  test("should round decimals written to integer columns") {
    run("append to app.accounts on id { from [[70, 'dan', 100]] as t(id, name, balance) }")
    run("from app.accounts where id = 70 update balance = balance * 1.5")
    run("from app.accounts where id = 70 select balance") shouldBe Seq("150")
    run("append to app.stock on w_id, item { from [[70, 'a', 2.5]] as t(w_id, item, qty) }")
    run("from app.stock where w_id = 70 select qty") shouldBe Seq("3")
    // Two new keys that differ only before they are rounded
    run("append to app.kv on k { from [[7100, 'a'], [7110, 'b']] as t(k, v) }")
    error("from app.kv where k between 7100 and 7110 update k = k * 0.01").getMessage shouldContain
      "Duplicate key (71"
    run("from app.kv where k between 7100 and 7110 select k order by k") shouldBe
      Seq("7100", "7110")
    error("append to app.kv on k { from [[7120.2, 'c'], [7120.4, 'd']] as t(k, v) }")
      .getMessage shouldContain "Several incoming rows"
    run("from app.accounts where id = 70 delete")
    run("from app.stock where w_id = 70 delete")
  }

  test("should delete rows by key and by any filter") {
    run(
      "append to app.accounts on id { from [[50, 'p', 1], [51, 'q', 2], [52, 'r', 3]] as t(id, name, balance) }"
    )
    run("from app.accounts where id = 50 delete")
    run("from app.accounts where id > 50 and balance = 3 delete")
    run("from app.accounts where id >= 50 select id") shouldBe Seq("51")
    run("from app.accounts where name = 'r' select id") shouldBe Nil
  }

  test("should write a table keyed by several columns") {
    run(
      "append to app.stock on w_id, item { from [[1, 'a', 1], [1, 'b', 2], [2, 'a', 3]] as t(w_id, item, qty) }"
    )
    run("append to app.stock on item, w_id { from [[1, 'a', 10]] as t(w_id, item, qty) }")
    run("from app.stock where w_id = 1 update qty = qty + 1")
    run("from app.stock where w_id = 2 and item = 'a' delete")
    run("from app.stock select w_id, item, qty order by w_id, item") shouldBe
      Seq("1\ta\t11", "1\tb\t3")
    error("append to app.stock on w_id { from [[1, 'a', 1]] as t(w_id, item, qty) }")
      .getMessage shouldContain "must name its primary key: w_id, item"
  }

  test("should read a transaction block's own writes and commit them at its end") {
    run("""transaction {
        |  append to app.kv on k { from [[80, 'a'], [81, 'b']] as t(k, v) }
        |  from app.kv where k = 80 update v = 'c'
        |  from app.kv where k = 81 delete
        |  from app.kv where k between 80 and 81 select k, v
        |  test _.size should be 1
        |  append to app.kv { from app.kv where k = 80 select k + 2 as k, v }
        |}""".stripMargin)
    run("from app.kv where k between 80 and 82 select k, v order by k") shouldBe
      Seq("80\tc", "82\tc")
  }

  test("should discard a transaction block's writes on a failed test or an error") {
    error("""transaction {
        |  append to app.kv on k { from [[83, 'a']] as t(k, v) }
        |  from app.kv where k = 83
        |  test _.size should be 0
        |}""".stripMargin).statusCode shouldBe StatusCode.TEST_FAILED
    error("""transaction {
        |  append to app.kv on k { from [[84, 'a']] as t(k, v) }
        |  append to app.kv { from [[84, 'b']] as t(k, v) }
        |}""".stripMargin).getMessage shouldContain "Duplicate key (84)"
    run("from app.kv where k between 83 and 84 select k") shouldBe Nil
  }

  test("should fail a transaction block that writes two stores before committing") {
    val e = error("""transaction {
        |  append to app.kv on k { from [[85, 'a']] as t(k, v) }
        |  append to other.kv on k { from [[85, 'a']] as t(k, v) }
        |}""".stripMargin)
    e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    e.getMessage shouldContain "OLTP connector app and OLTP connector other"
    run("from app.kv where k = 85 select k") shouldBe Nil
    val dir = wvlet.uni.io.IOPath.of("target", "oltp-write-test")
    wvlet.uni.io.FileSystem.createDirectoryIfNotExists(dir)
    val db = wvlet.uni.io.FileSystem.createTempDirectory("lstore", Some(dir)).path
    run(s"create database '${db}/prod' as prod")
    Seq(
      """transaction {
        |  from [[1]] as t(x) save to prod.t
        |  append to app.kv on k { from [[86, 'a']] as t(k, v) }
        |}""",
      """transaction {
        |  append to app.kv on k { from [[86, 'a']] as t(k, v) }
        |  from [[1]] as t(x) save to prod.t
        |}"""
    ).foreach { block =>
      error(block.stripMargin).getMessage shouldContain "OLTP connector app and L-Store database"
    }
    run("from app.kv where k = 86 select k") shouldBe Nil
    // Reading another store in a block that writes one is fine
    run("""transaction {
        |  from other.kv select k + 87 as k, 'x' as v append to app.kv on k
        |}""".stripMargin)
  }

  test("should reject a save that replaces an OLTP table") {
    val e = error("from [[1, 'a']] as t(k, v) save to app.kv")
    e.statusCode shouldBe StatusCode.NOT_IMPLEMENTED
    e.getMessage shouldContain "use append"
  }

  test("should fail a statement whose reads a concurrent commit changed") {
    val kv = store.table("kv").get
    run("append to app.kv on k { from [[60, 'sixty']] as t(k, v) }")
    // An insert reads its key to reject duplicates, so a concurrent insert of the key conflicts
    val t1 = store.begin()
    KeyedWrites.append(t1, kv, Seq("k", "v"), Seq(IndexedSeq(61L, "mine")), Nil, Nil)
    val t2 = store.begin()
    t2.put("kv", Array(61L, "theirs"))
    t2.commit()
    intercept[WvletLangException](t1.commit()).statusCode shouldBe StatusCode.COMMIT_CONFLICT
    // An upsert of a table without indexes reads nothing, so the later commit wins
    val t3 = store.begin()
    KeyedWrites.append(t3, kv, Seq("k", "v"), Seq(IndexedSeq(60L, "blind")), Nil, Seq("k"))
    val t4 = store.begin()
    t4.put("kv", Array(60L, "theirs"))
    t4.commit()
    t3.commit()
    run("from app.kv where k between 60 and 61 select k, v order by k") shouldBe
      Seq("60\tblind", "61\ttheirs")
  }

  test("should fail a transaction block whose reads a concurrent commit changed") {
    run("append to app.kv on k { from [[90, 'mine']] as t(k, v) }")
    // Commit a change to the row the block read, after its read and before its commit
    onNextResult = Some { () =>
      val t = store.begin()
      t.put("kv", Array(90L, "theirs"))
      t.commit()
    }
    val e = error("""transaction {
        |  from app.kv where k = 90 select v
        |  append to app.kv { from app.kv where k = 90 select k + 1 as k, v }
        |}""".stripMargin)
    e.statusCode shouldBe StatusCode.COMMIT_CONFLICT
    e.getMessage shouldContain "The transaction block's writes to app conflicted"
    run("from app.kv where k between 90 and 91 select k, v order by k") shouldBe Seq("90\ttheirs")
  }

  test("should check append and write privileges on OLTP tables") {
    val policy = InMemoryAccessControl(
      AccessPolicy(grants =
        Seq(
          Grant(Privilege.run_job, SecurableObject.org("acme"), Grantee.User("alice")),
          Grant(Privilege.usage, SecurableObject.catalog("app"), Grantee.User("alice")),
          Grant(Privilege.usage, SecurableObject.schema("app", "main"), Grantee.User("alice")),
          Grant(Privilege.read, SecurableObject.table("app", "main", "kv"), Grantee.User("alice")),
          Grant(Privilege.append, SecurableObject.table("app", "main", "kv"), Grantee.User("alice"))
        )
      )
    )
    try
      compiler.setAccessControl(Principal("alice", org = Some("acme")), policy)
      run("append to app.kv { from [[70, 'seventy']] as t(k, v) }")
      // A keyed append replaces rows, so it needs write like update and delete
      Seq(
        "from app.kv where k = 70 delete",
        "from app.kv where k = 70 update v = 'x'",
        "append to app.kv on k { from [[70, 'x']] as t(k, v) }",
        "append to app.accounts on id { from [[70, 'x', 1]] as t(id, name, balance) }"
      ).foreach { s =>
        error(s).statusCode shouldBe StatusCode.PERMISSION_DENIED
      }
    finally
      compiler.setAccessControl(Principal.admin, policy)
    run("from app.kv where k = 70 select v") shouldBe Seq("seventy")
  }

end OltpWriteQueryTest
