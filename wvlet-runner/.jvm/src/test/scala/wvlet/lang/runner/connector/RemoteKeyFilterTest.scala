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
package wvlet.lang.runner.connector

import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.Name
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.connector.duckdb.DuckDBConnector
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.catalog.KeyFilter
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.StringKeyFilter
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.model.DataType
import wvlet.lang.model.DataType.NamedType
import wvlet.lang.model.plan.ExecuteQuery
import wvlet.lang.model.plan.ExecuteTasks
import wvlet.lang.model.plan.ExecutionPlan
import wvlet.lang.model.plan.Relation
import wvlet.uni.test.UniTest

/**
  * Build keys of engine hash joins sent to remote probe parts (`remote_key_filters`, and
  * `remote_string_key_filters` for string keys): a 10-row part on one DuckDB database joins a
  * 60K-row part on another, and the probe part's query lists the build's keys
  */
class RemoteKeyFilterTest extends UniTest:

  private val dimsDb  = DuckDBConnector(WorkEnv())
  private val factsDb = DuckDBConnector(WorkEnv())

  override def afterAll: Unit =
    dimsDb.close()
    factsDb.close()

  dimsDb.execute(
    "create table dims as select range * 7 as k, date '2020-01-01' + range::int as d, " +
      "'ユーザー''\\' || (range * 7) as s from range(10)"
  )

  factsDb.execute(
    "create table facts as select range % 100 as k, date '2020-01-01' + (range % 365)::int as d, " +
      "range as v, 'ユーザー''\\' || (range % 100) as s from range(60000)"
  )

  private val compiler = Compiler(
    CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv("."), dbType = DBType.Wvlet)
  )

  private def field(name: String, t: DataType) = NamedType(Name.termName(name), t)

  private def part(
      db: DuckDBConnector,
      name: String,
      sql: String,
      fields: Seq[NamedType],
      rows: Long,
      budget: RemoteRowBudget,
      sendsKeys: Boolean = true
  ) = RemoteFragmentSource.ofSQL(
    db,
    name,
    sql,
    fields,
    Some(budget),
    () => RemoteEstimate(Some(rows)),
    sendsKeys = sendsKeys
  )

  /**
    * Run `query` over `dims` and `facts` parts on an engine with `toggle` on or off, and return its
    * rows with the rows read from `facts`
    */
  private def run(
      query: String,
      keyFilters: Boolean,
      dimsRows: Long = 10,
      toggle: Optimization = Optimization.RemoteKeyFilters,
      sendsKeys: Boolean = true
  ): (Seq[Seq[Any]], Long) =
    val dimsBudget  = RemoteRowBudget("dims", Long.MaxValue)
    val factsBudget = RemoteRowBudget("facts", Long.MaxValue)
    val options     =
      if keyFilters then
        OptimizerOptions()
      else
        OptimizerOptions().withDisabled(toggle)
    val engine = WvletEngine().withOptimizer(options)
    val dims   = part(
      dimsDb,
      "dims",
      "select k, d, s from dims",
      Seq(
        field("k", DataType.LongType),
        field("d", DataType.DateType),
        field("s", DataType.StringType)
      ),
      dimsRows,
      dimsBudget
    )
    val facts = part(
      factsDb,
      "facts",
      "select k, d, v, s from facts",
      Seq(
        field("k", DataType.LongType),
        field("d", DataType.DateType),
        field("v", DataType.LongType),
        field("s", DataType.StringType)
      ),
      60000,
      factsBudget,
      sendsKeys
    )
    engine.catalog.register(dims)
    engine.catalog.register(facts)
    try
      val unit = CompilationUnit.fromWvletString(query)
      val r    = compiler.compileSingleUnit(unit)
      r.reportAllErrors
      given Context                                = r.context
      def find(e: ExecutionPlan): Option[Relation] =
        e match
          case ExecuteQuery(q: Relation) =>
            Some(q)
          case ExecuteTasks(ts) =>
            ts.iterator.flatMap(find).nextOption()
          case _ =>
            None
      val rows = engine.execute(find(unit.executionPlan).get).rows.map(_.toSeq).toSeq
      (rows, factsBudget.fetchedRows)
    finally
      dims.close()
      facts.close()

  end run

  private val byKey =
    """from dims
      |join facts on dims.k = facts.k
      |agg n = _.count, total = facts.v.sum""".stripMargin

  test("should read only the probe rows matching the build's integer keys") {
    val (on, readOn)   = run(byKey, keyFilters = true)
    val (off, readOff) = run(byKey, keyFilters = false)
    on shouldBe off
    // Keys 0, 7, ..., 63 each match 600 of the 60K rows
    on.head.head shouldBe 6000
    readOff shouldBe 60000
    readOn shouldBe 6000
  }

  test("should read only the probe rows matching the build's date keys") {
    val q =
      """from dims
        |join facts on dims.d = facts.d
        |agg n = _.count""".stripMargin
    val (on, readOn)   = run(q, keyFilters = true)
    val (off, readOff) = run(q, keyFilters = false)
    on shouldBe off
    readOff shouldBe 60000
    readOn shouldBe on.head.head
    readOn < 60000 shouldBe true
  }

  private val byString =
    """from dims
      |join facts on dims.s = facts.s
      |agg n = _.count, total = facts.v.sum""".stripMargin

  test("should read only the probe rows matching the build's string keys") {
    val toggle         = Optimization.RemoteStringKeyFilters
    val (on, readOn)   = run(byString, keyFilters = true, toggle = toggle)
    val (off, readOff) = run(byString, keyFilters = false, toggle = toggle)
    on shouldBe off
    on.head.head shouldBe 6000
    readOff shouldBe 60000
    readOn shouldBe 6000
  }

  test("should send no string keys when the build isn't estimated small") {
    val (_, read) = run(
      byString,
      keyFilters = true,
      dimsRows = KeyFilter.MaxKeys + 1L,
      toggle = Optimization.RemoteStringKeyFilters
    )
    read shouldBe 60000
  }

  test("should read every probe row when the keys may not leave") {
    for q <- Seq(byKey, byString) do
      val (rows, read) = run(q, keyFilters = true, sendsKeys = false)
      rows shouldBe run(q, keyFilters = true)._1
      read shouldBe 60000
  }

  test("should start the probe query without the keys when the build isn't estimated small") {
    val (_, read) = run(byKey, keyFilters = true, dimsRows = KeyFilter.MaxKeys + 1L)
    read shouldBe 60000
  }

  test("should list the keys, or their range, in a scan's query") {
    val facts = part(
      factsDb,
      "facts",
      "select k, d, v, s from facts",
      Seq(
        field("k", DataType.LongType),
        field("d", DataType.DateType),
        field("v", DataType.LongType),
        field("s", DataType.StringType)
      ),
      60000,
      RemoteRowBudget("facts", Long.MaxValue)
    ).asInstanceOf[SqlFragmentSource]
    facts.takesKeyFilters shouldBe true
    facts.canRowFilterOn("k") shouldBe true
    facts.canRowFilterOn("d") shouldBe true
    facts.takesStringKeys("s") shouldBe true
    facts.takesStringKeys("k") shouldBe false
    val listed = facts.scanQuery(
      "\"v\"",
      ScanSpec(
        keyFilters = Seq(
          KeyFilter("k", 1, 9, Some(IndexedSeq(1L, 5L, 9L))),
          KeyFilter("d", 18262, 18263, None)
        ),
        stringKeyFilters = Seq(StringKeyFilter("s", IndexedSeq("a'b", "c")))
      )
    )
    listed shouldBe
      "select \"v\" from (select k, d, v, s from facts) as _wv_fragment where \"k\" in (1, 5, 9) " +
      "and \"d\" between date '2020-01-01' and date '2020-01-02' and \"s\" in ('a''b', 'c')"
    facts.close()
  }

end RemoteKeyFilterTest
