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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.Symbol
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.planner.ExecutionPlanner
import wvlet.lang.runner.connector.SqlConnectorProvider
import wvlet.lang.runner.engine.WvletEngineSession
import wvlet.uni.log.LogLevel
import wvlet.uni.test.UniTest

/**
  * [[PlanExecutor]] on the in-process wvlet engine (connector type `wvlet`): runs without DuckDB on
  * JVM, Node.js, and Native alike
  */
class PlanExecutorWvletEngineTest extends UniTest:
  private val engineConfig = ConnectorConfig(name = "wvlet", `type` = "wvlet", default = true)
  private val profile      = Profile("test", List(engineConfig))

  private def run(
      query: String,
      profile: Profile = profile,
      output: PlanExecutor.FinalQueryOutput = PlanExecutor.FinalQueryOutput.Display
  ): QueryResult =
    val workEnv  = WorkEnv(".", logLevel = LogLevel.WARN)
    val compiler = Compiler(
      CompilerOptions(sourceFolders = List("."), workEnv = workEnv, dbType = DBType.Wvlet)
    )
    val unit          = CompilationUnit.fromWvletString(query)
    val compileResult = compiler.compileSingleUnit(unit)
    compileResult.reportAllErrors
    val ctx = compileResult
      .context
      .withCompilationUnit(unit)
      .withDebugRun(true)
      .newContext(Symbol.NoSymbol)
    val provider = SqlConnectorProvider(profile)
    try
      val executor = PlanExecutor(provider, profile, workEnv).setFinalQueryOutput(output)
      executor.execute(ExecutionPlanner.plan(unit, ctx), ctx)
    finally
      provider.close()

  private def tables(r: QueryResult): List[TableRows] =
    r match
      case l: QueryResultList =>
        l.list.toList.flatMap(tables)
      case t: TableRows =>
        List(t)
      case _ =>
        Nil

  test("tell the in-process engine from a remote wvlet server") {
    WvletEngineSession.isInProcess(engineConfig) shouldBe true
    WvletEngineSession.isInProcess(engineConfig.withHost("localhost")) shouldBe false
    WvletEngineSession.isInProcess(engineConfig.withType("duckdb")) shouldBe false
  }

  test("should run the queries after use cpu on the CPU") {
    val rows = tables(run("use cpu\nfrom [[1], [2]] as t(x) select x * 2 as y")).flatMap(_.rows)
    rows.map(_("y").toString) shouldBe List("2", "4")
  }

  test("should refuse use device cluster without a cluster") {
    intercept[WvletLangException] {
      run("use device cluster\nfrom [[1]] as t(x)")
    }.getMessage shouldContain "--cluster-port"
  }

  test("should run the queries after use device cpu on the CPU") {
    val rows = tables(run("use device cpu\nfrom [[1], [2]] as t(x) select x * 2 as y")).flatMap(
      _.rows
    )
    rows.map(_("y").toString) shouldBe List("2", "4")
  }

  test("should reject an unknown device") {
    intercept[WvletLangException] {
      run("use device tpu")
    }.statusCode shouldBe StatusCode.INVALID_ARGUMENT
  }

  test("should reject a bare use naming both a device and a connector") {
    val withGpuConnector = Profile(
      "test",
      List(engineConfig, engineConfig.withName("gpu").withDefault(false))
    )
    val e = intercept[WvletLangException] {
      run("use gpu", withGpuConnector)
    }
    e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    e.getMessage shouldContain "use device gpu"
    e.getMessage shouldContain "use connector gpu"
    // The explicit form picks one
    tables(run("use device cpu\nfrom [[1]] as t(x)", withGpuConnector))
      .flatMap(_.rows)
      .size shouldBe 1
  }

  test("should say why use gpu can't run without the GPU plugin") {
    val e = intercept[WvletLangException] {
      run("use gpu")
    }
    e.getMessage shouldContain "Can't use the GPU"
  }

  test("report an unknown method of a value instead of returning NULL") {
    Seq(
      "from [['a']] as t(s) select s.nosuch as a"   -> "string",
      "from [['a']] as t(s) select t.s.nosuch as a" -> "string"
    ).foreach { (query, typeName) =>
      val e = intercept[WvletLangException] {
        run(query).getAllErrors.headOption.foreach(e => throw e)
      }
      e.getMessage shouldContain
        s"Unknown field or function 'nosuch' for a value of type ${typeName}"
    }
    // The compiler knows the methods of an array
    val e = intercept[WvletLangException] {
      run("from [[[1, 2]]] as t(xs) select xs.nosuch as a")
        .getAllErrors
        .headOption
        .foreach(e => throw e)
    }
    e.getMessage shouldContain "has no method 'nosuch'"
  }

  test("execute a query on the engine") {
    val result = run("""from [[1, 'a'], [2, 'b'], [3, 'c']] as t(id, name)
                       |where id >= 2
                       |select id, name""".stripMargin)
    result.getError shouldBe None
    val t = tables(result).last
    t.totalRows shouldBe 2
    t.schema.fields.map(_.name.name) shouldBe List("id", "name")
    t.rows.map(_("name")) shouldBe List("b", "c")
  }

  test("list the built-in tpch and tpcds catalogs and their schemas") {
    def names(q: String, col: String): List[String] =
      tables(run(q)).last.rows.map(_(col).toString).toList
    names("show catalogs", "name") shouldContain "tpch"
    names("show catalogs", "name") shouldContain "tpcds"
    names("show schemas in tpch", "name") shouldBe List("tiny", "sf1", "sf10", "sf100", "sf1000")
    names("show schemas in tpcds", "name") shouldBe List("tiny", "sf1", "sf10")
    names("show schemas", "catalog") shouldNotContain "tpch"
  }

  // 15000 rows
  test("stop counting the rows of a displayed result") {
    val t = tables(run("from tpch.tiny.orders")).last
    (t.rows.size, t.totalRows, t.hasMoreRows, t.isTruncated) shouldBe (40, 10000, true, true)
    t.rowCountText shouldBe "10,000+ rows"
    val small = tables(run("from tpch.tiny.nation")).last
    (small.rows.size, small.totalRows, small.hasMoreRows, small.isTruncated) shouldBe
      (25, 25, false, false)
  }

  test("count every row for a test, also inside debug and before a save") {
    for q <- Seq(
        "from tpch.tiny.orders test _.size should be 15000",
        "from tpch.tiny.orders debug { select o_orderkey test _.size should be 15000 }",
        "from tpch.tiny.orders test _.size should be 15000 save to counted_orders"
      )
    do
      val r = run(q)
      r.getAllErrors shouldBe Nil
  }

  private def failures(r: QueryResult): Seq[String] = r.getAllErrors.map(_.getMessage)

  // 15000 rows; o_orderkey 59976 is on the last one
  private val orders = "from tpch.tiny.orders select o_orderkey"

  for (name, q) <- Seq(
      "contain"     -> s"${orders} test _.rows should contain [59976]",
      "not contain" -> s"${orders} limit 100 test _.rows should not contain [59976]",
      "json"        -> s"""${orders} test _.json should contain \"\"\"{"o_orderkey":59976}\"\"\"""",
      "several tests" ->
        s"${orders} test _.size should be 15000 test _.rows should contain [59976]",
      "a middle query" ->
        s"${orders} test _.rows should contain [59976] where o_orderkey < 5 test _.size should be 4",
      "a saved query"     -> s"${orders} test _.rows should contain [59976] save to tested_orders",
      "a later statement" ->
        s"from tpch.tiny.nation\n\n${orders} test _.rows should contain [59976]"
    )
  do
    test(s"see every row in a test: ${name}") {
      failures(run(q)) shouldBe Nil
    }

  test("fail a test on a row past the displayed ones") {
    failures(run(s"${orders} test _.rows should not contain [59976]")).size shouldBe 1
    failures(run(s"${orders} test _.rows should contain [59977]")).size shouldBe 1
  }

  private val debugged = "from [[1], [2]] as t(x)"

  for (name, q, n) <- Seq(
      ("a block", s"${debugged} debug { where x = 1 test _.size should be 99 } select x", 1),
      (
        "two tests of a block",
        s"${debugged} debug { test _.size should be 99 test _.size should be 98 } select x",
        2
      ),
      (
        "one of two blocks",
        s"${debugged} debug { test _.size should be 99 } debug { test _.size should be 2 } select x",
        1
      ),
      (
        "both of two blocks",
        s"${debugged} debug { test _.size should be 99 } debug { test _.size should be 98 } select x",
        2
      ),
      (
        "a nested block",
        s"${debugged} debug { debug { test _.size should be 99 } where x = 1 } select x",
        1
      ),
      (
        "a test before a block",
        s"${debugged} test _.size should be 99 debug { where x = 1 } select x",
        1
      ),
      (
        "a block of a tested query",
        s"${debugged} debug { test _.size should be 99 } test _.size should be 2",
        1
      ),
      (
        "a block and its query",
        s"${debugged} debug { test _.size should be 99 } test _.size should be 98",
        2
      ),
      (
        "a block of a saved query",
        s"${debugged} debug { test _.size should be 99 } select x save to debugged_t",
        1
      ),
      (
        "a loop",
        s"for i in [1, 2] {\n ${debugged} debug { test _.size should be 99 } where x = i\n}",
        2
      ),
      (
        "an earlier statement",
        s"${debugged} debug { test _.size should be 99 } select x\n\n${debugged}",
        1
      ),
      (
        "a passing test between a block and the rest of the query",
        s"${debugged} debug { where x = 1 } test _.size should be 2 where x = 1",
        0
      ),
      (
        "a passing test of rows after a block",
        s"${debugged} debug { where x = 1 } test _.rows should be [[1], [2]] select x",
        0
      ),
      (
        "passing tests between blocks",
        s"${debugged} debug { test _.size should be 2 } test _.size should be 2 debug { where x = 1 test _.size should be 1 } select x",
        0
      ),
      (
        "a save after the test",
        s"${debugged} debug { test _.size should be 99 save to debugged_s1 } select x",
        1
      ),
      (
        "a passing test after a save",
        s"${debugged} debug { where x = 1 save to debugged_s2 test _.rows should be [[1]] } select x",
        0
      ),
      (
        "a failing test after a save",
        s"${debugged} debug { where x = 1 save to debugged_s3 test _.size should be 99 } select x",
        1
      ),
      (
        "a test after an operator over a tested query",
        s"${debugged} debug { test _.size should be 2 where x = 1 save to debugged_s4 test _.size should be 1 } select x",
        0
      ),
      ("a saved query's own test", s"${debugged} test _.size should be 99 save to debugged_s5", 1),
      ("a passing block", s"${debugged} debug { test _.size should be 2 } select x", 0)
    )
  do
    test(s"fail the run for failing tests in debug: ${name}") {
      val r = run(q)
      failures(r).size shouldBe n
      r.hasError shouldBe (n > 0)
    }

  end for

  test("return the statement's own result, not a debug block's, when a debug test fails") {
    val r = run(s"${debugged} debug { where x = 1 test _.size should be 99 } select x + 10 as y")
    tables(r).map(_.rows.map(_("y"))) shouldBe List(List(11, 12))
  }

  test("return only the displayed rows of a tested query") {
    val t = tables(run(s"${orders} test _.rows should contain [59976]")).last
    (t.rows.size, t.totalRows, t.isTruncated) shouldBe (40, 15000, true)
  }

  test("keep the failure message of a large result short") {
    val msg = failures(run(s"${orders} test _.rows should contain [59977]")).head
    (msg.length < 2000) shouldBe true
    msg shouldContain "more"
  }

  test("fail with a short message when a large result can't be compared") {
    for t <- Seq("_.json should contain 59976", "_.json should not contain 59976", "_.rows > 1") do
      val msgs = failures(run(s"${orders} test ${t}"))
      msgs.size shouldBe 1
      (msgs.head.length < 5000) shouldBe true
  }

  test("see each column of a repeated name in a test") {
    val q = "from [[1, 2]] as t(a, b) select a, b as a"
    failures(run(s"${q} test _.rows should be [[1, 2]]")) shouldBe Nil
  }

  test("keep the displayed rows in _.output") {
    failures(
      run("""from tpch.tiny.orders test _.output should contain "15,000 rows (40 shown)"""")
    ) shouldBe Nil
  }

  test("evaluate test statements on engine results") {
    val result = run("""from [[1], [2], [3]] as t(a)
                       |agg _.count as n
                       |test _.rows should be [[3]]""".stripMargin)
    result.getError shouldBe None
  }

  test("read tables saved earlier in the session") {
    val result = run("""from [[1, 10], [2, 20]] as t(id, v)
                       |save to saved_t
                       |
                       |from saved_t
                       |agg _.sum(v) as total
                       |test _.rows should be [[30]]""".stripMargin)
    result.getError shouldBe None
  }

  test("append rows to a saved table, casting to its column types") {
    val result = run("""from [[1, 'a']] as t(id, name)
                       |save to append_t
                       |
                       |from [[2.0, 'b']] as t(id, name)
                       |append to append_t
                       |
                       |from append_t
                       |test _.rows should be [[1, 'a'], [2, 'b']]""".stripMargin)
    result.getError shouldBe None
  }

  test("append to the listed columns, filling the others with NULL") {
    val result = run("""from [[1, 'a', 10]] as t(id, name, score)
                       |save to append_cols
                       |
                       |append to append_cols (score, id) {
                       |  from [[20, 2]] as t(s, i)
                       |}
                       |
                       |from append_cols
                       |where name is null
                       |test _.rows should be [[2, null, 20]]""".stripMargin)
    result.getError shouldBe None
  }

  test("update matching rows in place with a keyed append") {
    val result = run(
      """from [[1, 'alice'], [2, 'bob']] as t(id, name)
                       |save to upsert_t
                       |
                       |append to upsert_t on id {
                       |  from [[2, 'bobby'], [3, 'carol']] as t(id, name)
                       |}
                       |
                       |from upsert_t
                       |test _.rows should be [[1, 'alice'], [2, 'bobby'], [3, 'carol']]"""
        .stripMargin
    )
    result.getError shouldBe None
  }

  test("merge rows with conditional when clauses") {
    val result = run(
      """from [[1, 'alice', 10], [2, 'bob', 20], [3, 'carol', 30]] as t(id, name, visits)
        |save to merge_t
        |
        |from [[1, 'alice', 5, 'upsert'], [2, 'bob', 0, 'delete'], [4, 'dave', 1, 'upsert']]
        |  as t(id, name, visits, op)
        |append to merge_t on id
        |  when matched and new.op = 'delete' then delete
        |  when matched then update visits = merge_t.visits + new.visits
        |  when unmatched and new.op != 'delete' then insert
        |
        |from merge_t
        |order by id
        |test _.rows should be [[1, 'alice', 15], [3, 'carol', 30], [4, 'dave', 1]]""".stripMargin
    )
    result.getError shouldBe None
  }

  test("call methods in a merge into a table that the script creates") {
    val result = run("""table merge_methods = {
        |  id: int
        |  name: string
        |}
        |create table merge_methods
        |
        |from [[1, 'Ab']] as t(id, name)
        |append to merge_methods
        |
        |from [[1, 'c'], [2, 'd']] as t(id, name)
        |append to merge_methods on id
        |  when matched and merge_methods.name.lower = 'ab' then
        |    update name = merge_methods.name.lower.concat(new.name.upper)
        |  when unmatched then insert id = new.id, name = new.name.upper
        |
        |from merge_methods
        |order by id
        |test _.rows should be [[1, 'abC'], [2, 'D']]""".stripMargin)
    result.getError shouldBe None
  }

  test("delete table rows the incoming rows lack with when missing") {
    val result = run("""from [[1, 'a'], [2, 'b'], [3, 'c']] as t(id, name)
        |save to merge_missing
        |
        |from [[1, 'A'], [4, 'D']] as t(id, name)
        |append to merge_missing on id
        |  when matched then update name = new.name
        |  when unmatched then insert
        |  when missing and merge_missing.id > 2 then delete
        |
        |from merge_missing
        |order by id
        |test _.rows should be [[1, 'A'], [2, 'b'], [4, 'D']]""".stripMargin)
    result.getError shouldBe None
  }

  test("insert assigned columns with a merge, leaving the others NULL") {
    val result = run("""from [[1, 'a', 10]] as t(id, name, score)
        |save to merge_assign
        |
        |from [[2, 'b']] as t(id, name)
        |append to merge_assign on id
        |  when unmatched then insert id = new.id, score = 99
        |
        |from merge_assign
        |order by id
        |test _.rows should be [[1, 'a', 10], [2, null, 99]]""".stripMargin)
    result.getError shouldBe None
  }

  test("fail a merge when several incoming rows match one table row") {
    val e = intercept[WvletLangException] {
      run("""from [[1, 'a']] as t(id, name)
        |save to merge_dup
        |
        |from [[1, 'x'], [1, 'y']] as t(id, name)
        |append to merge_dup on id
        |  when matched then update name = new.name""".stripMargin)
    }
    e.getMessage shouldContain "Several incoming rows"
  }

  test("fail a merge that assigns a column the table lacks") {
    val e = intercept[WvletLangException] {
      run("""from [[1, 'a']] as t(id, name)
          |save to merge_typo
          |
          |from [[1, 'x']] as t(id, name)
          |append to merge_typo on id
          |  when matched then update nmae = new.name""".stripMargin)
    }
    e.getMessage shouldContain "nmae"
  }

  test("fail a keyed append when several incoming rows match one table row") {
    val e = intercept[WvletLangException] {
      run("""from [[1, 'a']] as t(id, name)
        |save to upsert_dup
        |
        |append to upsert_dup on id {
        |  from [[1, 'x'], [1, 'y']] as t(id, name)
        |}""".stripMargin)
    }
    e.getMessage shouldContain "Several incoming rows"
  }

  test("match keyed append columns by name, keeping unmapped columns") {
    val result = run(
      """from [[1, 'alice', 10], [2, 'bob', 20]] as t(id, name, score)
                       |save to upsert_named
                       |
                       |append to upsert_named on id {
                       |  from [[25, 2], [30, 3]] as t(score, id)
                       |}
                       |
                       |from upsert_named
                       |test _.rows should be [[1, 'alice', 10], [2, 'bob', 25], [3, null, 30]]"""
        .stripMargin
    )
    result.getError shouldBe None
  }

  test("insert keyed rows with NULL or duplicate unmatched keys") {
    val result = run(
      """from [[null, 'x']] as t(id, name)
                       |save to upsert_nulls
                       |
                       |append to upsert_nulls on id {
                       |  from [[null, 'y'], [5, 'a'], [5, 'b']] as t(id, name)
                       |}
                       |
                       |from upsert_nulls
                       |test _.rows should be [[null, 'x'], [null, 'y'], [5, 'a'], [5, 'b']]"""
        .stripMargin
    )
    result.getError shouldBe None
  }

  test("match append column lists case-insensitively") {
    val result = run("""from [[1, 'a']] as t(id, name)
                       |save to append_case
                       |
                       |append to append_case (ID) {
                       |  from [[2]] as t(x)
                       |}
                       |
                       |from append_case
                       |test _.size should be 2""".stripMargin)
    result.getError shouldBe None
  }

  test("delete only rows whose condition is true") {
    val result = run("""from [[1, 10], [2, null], [3, 30]] as t(id, v)
                       |save to delete_t
                       |
                       |from delete_t
                       |where v > 15
                       |delete
                       |
                       |from delete_t
                       |order by id
                       |test _.rows should be [[1, 10], [2, null]]""".stripMargin)
    result.getError shouldBe None
  }

  test("save to and append to a Parquet file") {
    val path   = s"target/engine-xp-write/${System.currentTimeMillis()}.parquet"
    val result = run(s"""from [[1, 'a']] as t(id, name)
                        |save to '${path}'
                        |
                        |from [[2, 'b']] as t(id, name)
                        |append to '${path}'
                        |
                        |from '${path}'
                        |order by id
                        |test _.rows should be [[1, 'a'], [2, 'b']]""".stripMargin)
    result.getError shouldBe None
  }

  test("create and drop declared tables") {
    val result = run("""table ddl_t = {
                       |  id: int
                       |  name: string
                       |  active: boolean = true
                       |}
                       |create table ddl_t
                       |create table ddl_t if not exists
                       |
                       |append to ddl_t (id, name) {
                       |  from [[1, 'a']] as t(id, name)
                       |}
                       |
                       |from ddl_t
                       |test _.rows should be [[1, 'a', true]]
                       |
                       |truncate ddl_t
                       |from ddl_t
                       |test _.size should be 0
                       |
                       |drop table ddl_t
                       |drop table ddl_t if exists""".stripMargin)
    result.getError shouldBe None
  }

  test("reject creating a table that already exists") {
    val e = intercept[WvletLangException] {
      run("""table ddl_dup = {
            |  id: int
            |}
            |create table ddl_dup
            |create table ddl_dup""".stripMargin)
    }
    e.getMessage shouldContain "already exists"
  }

  test("enforce NOT NULL and unique constraints of declared tables") {
    val notNull = intercept[WvletLangException] {
      run("""table ddl_nn = {
            |  id: int not null
            |}
            |create table ddl_nn
            |append to ddl_nn {
            |  from [[null]] as t(id)
            |}""".stripMargin)
    }
    notNull.getMessage shouldContain "NOT NULL"
    val unique = intercept[WvletLangException] {
      run("""table ddl_pk = {
            |  id: int primary key
            |}
            |create table ddl_pk
            |append to ddl_pk {
            |  from [[1], [1]] as t(id)
            |}""".stripMargin)
    }
    unique.getMessage shouldContain "unique"
  }

  test("drop schemas only with cascade when they hold tables") {
    val e = intercept[WvletLangException] {
      run("""create schema ddl_s
            |from [[1]] as t(id)
            |save to ddl_s.items
            |drop schema ddl_s""".stripMargin)
    }
    e.getMessage shouldContain "cascade"
    val result = run("""create schema ddl_s2
                       |from [[1]] as t(id)
                       |save to ddl_s2.items
                       |
                       |from [[2]] as t(id)
                       |save to items
                       |
                       |from ddl_s2.items
                       |test _.rows should be [[1]]
                       |
                       |drop schema ddl_s2 with cascade: true
                       |from items
                       |test _.rows should be [[2]]""".stripMargin)
    result.getError shouldBe None
  }

  test("never resolve a qualified table to a same-named table of another schema") {
    val e = intercept[WvletLangException] {
      run("""create schema ddl_s3
            |from [[1]] as t(id)
            |save to ddl_s3.items3
            |
            |from [[2]] as t(id)
            |save to items3
            |
            |drop schema wvlet.ddl_s3 with cascade: true
            |
            |from ddl_s3.items3""".stripMargin)
    }
    e.getMessage shouldContain "not found"
  }

  test("reject declarations the engine can't honor") {
    val pk = intercept[WvletLangException] {
      run("""table ddl_pk2 = {
            |  a: int primary key
            |  b: int primary key
            |}
            |create table ddl_pk2""".stripMargin)
    }
    pk.getMessage shouldContain "more than one primary key"
    val main = intercept[WvletLangException] {
      run("drop schema main with cascade: true")
    }
    main.getMessage shouldContain "default schema"
  }

  test("format integers as strings without a fraction") {
    val result = run("""from [[1, 2.5]] as t(id, price)
                       |select
                       |  id.to_string as s,
                       |  s"#${id}" as label,
                       |  id + '' as joined,
                       |  price.to_string as p
                       |test _.rows should be [['1', '#1', '1', '2.5']]
                       |
                       |from [[1], [2]] as t(id)
                       |agg id.string_agg(',') as ids
                       |test _.rows should be [['1,2']]""".stripMargin)
    result.getError shouldBe None
  }

  test("reshape and rename in-memory tables") {
    val result = run("""table alt_t = {
                       |  id: int
                       |  name: string = 'none'
                       |}
                       |create table alt_t
                       |append to alt_t {
                       |  from [[1, 'pen'], [2, 'book']] as t(id, name)
                       |}
                       |
                       |reshape alt_t {
                       |  add price: double
                       |  rename name as item
                       |  cast id as long
                       |}
                       |
                       |from alt_t
                       |order by id
                       |test _.columns should be ['id', 'item', 'price']
                       |test _.rows should be [[1, 'pen', null], [2, 'book', null]]
                       |
                       |-- The default follows the renamed column
                       |append to alt_t (id) {
                       |  from [[3]] as t(id)
                       |}
                       |from alt_t
                       |where id = 3
                       |test _.rows should be [[3, 'none', null]]
                       |
                       |reshape alt_t {
                       |  exclude price
                       |}
                       |rename table alt_t to alt_u
                       |
                       |from alt_u
                       |test _.columns should be ['id', 'item']
                       |test _.size should be 3""".stripMargin)
    result.getError shouldBe None
  }

  test("reject altering missing columns") {
    val e = intercept[WvletLangException] {
      run("""from [[1]] as t(id)
            |save to alt_m
            |reshape alt_m {
            |  exclude missing
            |}""".stripMargin)
    }
    e.getMessage shouldContain "missing is not found"
  }

  test("create an Iceberg table and append a snapshot") {
    val path   = s"target/engine-xp-iceberg/${System.currentTimeMillis()}"
    val result = run(s"""from [[1, 'JP'], [2, 'US']] as t(id, country)
                        |save to '${path}' with format: 'iceberg', partition_by: 'country'
                        |
                        |from [[3, 'JP']] as t(id, country)
                        |append to '${path}'
                        |
                        |from '${path}'
                        |order by id
                        |test _.rows should be [[1, 'JP'], [2, 'US'], [3, 'JP']]""".stripMargin)
    result.getError shouldBe None
  }

  test("replace an Iceberg table snapshot with save to") {
    val path   = s"target/engine-xp-iceberg-replace/${System.currentTimeMillis()}"
    val result = run(s"""from [[1, 'JP'], [2, 'US']] as t(id, country)
                        |save to '${path}' with format: 'iceberg', partition_by: 'country'
                        |
                        |-- Replaces every row, keeping the partition spec
                        |from [[3, 'JP']] as t(id, country)
                        |save to '${path}' with format: 'iceberg'
                        |
                        |from '${path}'
                        |test _.rows should be [[3, 'JP']]
                        |
                        |-- The schema follows the new result
                        |from [[4, 'pen', 1.5]] as t(id, item, price)
                        |save to '${path}' with format: 'iceberg'
                        |
                        |from '${path}'
                        |test _.columns should be ['id', 'item', 'price']
                        |test _.rows should be [[4, 'pen', 1.5]]""".stripMargin)
    result.getError shouldBe None
    // Older snapshots stay readable
    val first = run(s"""from '${path}/metadata/v1.metadata.json'
                       |order by id
                       |test _.rows should be [[1, 'JP'], [2, 'US']]""".stripMargin)
    first.getError shouldBe None
  }

  test("reject saving an Iceberg table over a folder with other files") {
    val path = s"target/engine-xp-iceberg-nonempty/${System.currentTimeMillis()}"
    run(s"""from [[1]] as t(id)
           |save to '${path}/data.parquet'""".stripMargin).getError shouldBe None
    val e = intercept[WvletLangException] {
      run(s"""from [[2]] as t(id)
             |save to '${path}' with format: 'iceberg'""".stripMargin)
    }
    e.getMessage shouldContain "not an empty folder"
  }

  test("reject SQL statements the engine can't run") {
    val e = intercept[WvletLangException] {
      run("execute sql\"select 1\"")
    }
    e.getMessage shouldContain "not supported by the wvlet engine"
  }

  test("switch to the engine with use <connector>") {
    val p = Profile(
      "test",
      List(
        ConnectorConfig(name = "duckdb", `type` = "duckdb", default = true),
        engineConfig.withDefault(false)
      )
    )
    val result = run(
      """use wvlet
        |from [[1], [2]] as t(a)
        |test _.size should be 2""".stripMargin,
      p
    )
    result.getError shouldBe None
  }

  test("send only the rows of a loop's last iteration to a sink") {
    def sentBy(query: String): Seq[Seq[Any]] =
      val sent             = Seq.newBuilder[Seq[Any]]
      val sink: ResultSink =
        (_, next) =>
          val rows = Seq.newBuilder[Any]
          var b    = next()
          while b != null do
            rows ++= (0 until b.nn.size).map(b.nn.columns(0).get)
            b = next()
          sent += rows.result()
      run(query, output = PlanExecutor.FinalQueryOutput.Consumed(sink)).getError shouldBe None
      sent.result()
    val rows = "from [[1], [2], [3]] as t(a)"
    sentBy(s"for i in [1, 2, 3] {\n  ${rows}\n  where a >= i\n}") shouldBe Seq(Seq(3))
    sentBy(
      s"for i in [1, 2] {\n  for j in [1, 2] {\n    ${rows}\n    where a = i and j = j\n  }\n}"
    ) shouldBe Seq(Seq(2))
    // The loop isn't the last statement
    sentBy(s"for i in [1, 2] {\n  ${rows} where a = i\n}\n${rows}") shouldBe Seq(Seq(1, 2, 3))
  }

end PlanExecutorWvletEngineTest
