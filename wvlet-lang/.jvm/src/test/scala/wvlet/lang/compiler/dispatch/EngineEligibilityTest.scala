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
package wvlet.lang.compiler.dispatch

import wvlet.lang.access.*
import wvlet.lang.catalog.Catalog
import wvlet.lang.catalog.Catalog.TableName
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.InMemoryCatalog
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.model.DataType
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Paths

class EngineEligibilityTest extends UniTest:

  private def connector(name: String, tpe: String, group: Option[String] = Some("lake")) =
    val c = ConnectorConfig(name, tpe, catalog = Some("sales"), schema = Some("s"))
    group.fold(c)(c.withProperty(EngineEligibility.SharedTables, _))

  private val origin = connector("trino", "trino")
  private val hive   = connector("hive", "hive")

  private type Tables = Map[String, Seq[(String, String)]]

  private val tables: Tables = Map(
    "t" ->
      Seq(
        "id"     -> "long",
        "v"      -> "string",
        "amount" -> "decimal(15,2)",
        "wide"   -> "decimal(38,2)",
        "ratio"  -> "double",
        "tags"   -> "array(string)",
        "d"      -> "date"
      ),
    "u" -> Seq("uid" -> "long", "w" -> "string")
  )

  private def catalogOf(name: String, tables: Tables): InMemoryCatalog =
    val c = InMemoryCatalog(name, Nil, DBType.Trino)
    c.createSchema(Catalog.TableSchema(Some(name), "s"), Catalog.CreateMode.FAIL_IF_EXISTS)
    c.createSchema(
      Catalog.TableSchema(Some(name), "information_schema"),
      Catalog.CreateMode.CREATE_IF_NOT_EXISTS
    )
    tables.foreach { (path, columns) =>
      val (schema, t) =
        path.split('.') match
          case Array(s, n) =>
            (s, n)
          case _ =>
            ("s", path)
      c.createTable(
        Catalog.TableDef(
          TableName(Some(name), Some(schema), t),
          columns.map((n, tpe) => Catalog.TableColumn(n, DataType.parse(tpe)))
        ),
        Catalog.CreateMode.FAIL_IF_EXISTS
      )
    }
    c

  private def verdict(
      query: String,
      to: ConnectorConfig = hive,
      from: ConnectorConfig = origin,
      tables: Tables = tables,
      access: Option[(Principal, AccessControl)] = None,
      before: Seq[String] = Nil,
      isSQL: Boolean = false
  ): EngineVerdict =
    val c = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = DBType.Trino))
    c.setDefaultCatalog(catalogOf("sales", tables))
    c.setDefaultSchema("s")
    c.addConnectorCatalog("other", catalogOf("other", tables), "s")
    access.foreach(c.setAccessControl(_, _))
    before.foreach(q => c.compileSingleUnit(CompilationUnit.fromWvletString(q)))
    val unit =
      if isSQL then
        CompilationUnit.fromSqlString(query)
      else
        CompilationUnit.fromWvletString(query)
    val result = c.compileSingleUnit(unit)
    if result.hasFailures then
      throw result.failureException
    EngineEligibility.of(unit, from, Seq(from, to))(using result.context) match
      case List(v) =>
        v
      case other =>
        fail(s"one verdict expected: ${other}")

  private def allowed(query: String): Unit =
    (query -> verdict(query).reasons) shouldBe (query -> Nil)

  /** The query is refused for this reason only, so that nothing else hides a missing check */
  private def refused(query: String, reason: String): Unit =
    val reasons = verdict(query).reasons
    if reasons.isEmpty || !reasons.forall(_.contains(reason)) then
      fail(s"${query}: expected only '${reason}', got ${reasons}")

  test("should allow a query whose parts all agree") {
    allowed("from t select id, v")
    allowed("from t where amount > 10 and v like 'a%' group by v agg _.count as n, amount.sum as s")
    allowed("from t join u on t.id = u.uid select t.id, u.w")
    allowed("from t select v.length as x")
    allowed("from sales.s.t select id")
  }

  test("should refuse a connector that isn't declared to share the tables") {
    val q      = "from t select id"
    val reason = "hive isn't declared to share the tables of trino"
    verdict(q, connector("hive", "hive", None)).reasons shouldBe List(reason)
    verdict(q, connector("hive", "hive", Some("lake2"))).reasons shouldBe List(reason)
    // Two connectors without the property share nothing
    verdict(q, connector("hive", "hive", None), connector("trino", "trino", None)).reasons shouldBe
      List(reason)
    verdict(q, connector("wvlet", "wvlet")).reasons shouldBe Nil
  }

  test("should refuse an engine that hasn't been compared") {
    verdict("from sales.s.t select id", connector("duck", "duckdb")).reasons shouldBe
      List("the results of DuckDB haven't been compared")
  }

  test("should refuse another default schema for a bare table name only") {
    val to = hive.withSchema("s2")
    verdict("from t select id", to).isEligible shouldBe false
    verdict("from sales.s.t select id", to).reasons shouldBe Nil
  }

  test("should refuse what isn't a read of shared tables") {
    verdict("from t select id save to t2").reasons shouldContain "isn't a single query"
    verdict("from [[1]] as x(id) select id").reasons shouldContain "reads no shared table"
    refused("from other.s.t select id", "reads other.s.t")
    verdict("from sql\"select 1 as id\" select id").reasons shouldContain "runs raw SQL"
    verdict("from t join sql\"select 1 as k\" in hive as r on t.id = r.k select t.id")
      .reasons shouldContain "runs raw SQL"
  }

  test("should refuse volatile functions") {
    verdict("from t select id, now as n").reasons.exists(_.contains("whose value changes")) shouldBe
      true
  }

  test("should refuse functions whose results differ or aren't known") {
    allowed("from t select d.year as y")
    refused("from t select d.format('%Y') as y", "calls format")
    verdict("from t group by v agg id.median as m").reasons shouldContain
      "calls median, which isn't known to agree"
    verdict("from t select no_such_function(id) as y").reasons shouldContain
      "calls no_such_function, which isn't known to agree"
    // A def of the project may hide one that agrees
    refused(
      """def upper(x: string): string = x
        |from t select upper(v) as x""".stripMargin,
      "upper"
    )
  }

  test("should refuse division, whose result differs") {
    // Its type, a double, is refused as well
    verdict("from t select id / 2 as h").reasons shouldContain
      "has the operator /, whose result differs"
    refused("from t select id % 2 as h", "has the operator %")
  }

  test("should refuse types whose values differ") {
    refused("from t select ratio", "reads ratio of type double")
    refused("from t select tags", "reads tags of type")
    allowed("from t group by v agg amount.sum as a, amount.max as b")
    verdict("from t group by v agg amount.avg as a").reasons shouldContain
      "calls avg, which isn't known to agree"
    // The average of a sum of averages is a float
    verdict("from t group by v agg id.avg as a select a.sum as s").reasons shouldContain
      "calls avg, which isn't known to agree"
    refused("from t group by v agg amount.sum * amount.max as s", "more than 38 digits")
    verdict("from t group by v agg amount.sum as amount select amount * 2 as x")
      .reasons shouldContain "computes a decimal that may have more than 38 digits"
    allowed("from t where d >= '2024-01-01':date select id")
    refused("from t where d >= '2024-1-1':date select id", "has GenericLiteral")
    verdict("from t select v.to_double as x").reasons shouldContain
      "calls to_double, which isn't known to agree"
    allowed("from t select amount * 2 as x")
    refused("from t select id * 2 as x", "may be too large for its type")
    verdict("from t select id * 2 as x", connector("wvlet", "wvlet")).isEligible shouldBe false
    refused("from t group by v agg id.sum as s", "whose sum may be too large")
    refused("from t select amount + wide as x", "more than 38 digits")
    refused("from t where v = 1 select id", "compares values")
    refused("from t select wide * 2 as x", "more than 38 digits")
  }

  test("should refuse a limit that other rows may fill") {
    allowed("from t select id, v order by id, v limit 10")
    refused("from t select id, v order by id limit 10", "has a limit")
    refused("from t select id, v limit 10", "has a limit")
  }

  test("should allow a limit after an order by every key of the groups") {
    allowed("from t group by v agg amount.sum as s order by v limit 10")
    allowed("from t group by v, d agg amount.sum as s order by s desc, d, v limit 10")
    allowed("from t group by v agg amount.sum as s where s > 1 order by v limit 10")
    allowed("from t group by v agg amount.sum as s select s, v order by v limit 10")
    allowed("from t agg amount.sum as s, _.count as n order by s limit 10")
    sql("select v, count(*) as n from t group by v order by v nulls last limit 3") shouldBe Nil
    val refusals = List(
      // Two groups may have the same sum
      "from t group by v agg amount.sum as s order by s limit 10",
      "from t group by v, d agg amount.sum as s order by s, v limit 10",
      // The keys are gone, or another value has the name of one
      "from t group by v, d agg amount.sum as s select v, s order by v limit 10",
      "from t group by v, d agg amount.sum as s, _.count as n select v, s as d, n order by v, d limit 10",
      "from t group by v agg amount.sum as s select s as v, v as w order by v limit 10",
      // More rows per group
      "from t group by v agg amount.sum as s join u on v = u.w order by v limit 10",
      "from t where id in (from u agg uid.max as m) select v, id order by v limit 10"
    )
    refusals.filterNot(q => verdict(q).reasons.exists(_.contains("has a limit"))) shouldBe Nil
    // `distinct` over groups isn't a single row
    sql(
      "select distinct count(*) as n, max(id) as m from t group by v order by n nulls last limit 3"
    ).exists(_.contains("has a limit")) shouldBe true
  }

  test("should allow a limit of SQL whose order names what it returns") {
    sql("select id, v from t order by id nulls last, v nulls last limit 3") shouldBe Nil
    sql("select v, amount * 2 as x from t order by v nulls last, x nulls last limit 3") shouldBe Nil
    // The order may be by the stored `amount`
    sql("select v, amount * 2 as amount from t order by v nulls last, amount nulls last limit 3")
      .exists(_.contains("has a limit")) shouldBe true
  }

  test("should refuse windows") {
    verdict("from t select id, sum(id) over (partition by v) as s").reasons shouldContain
      "has a window function"
  }

  test("should check the body of a model") {
    allowed("model m = { from t select id }\nfrom m select id")
    refused("model m = { from t select id % 2 as h }\nfrom m select h", "has the operator %")
    refused(
      "model m = { from t select d.format('%Y') as y }\nmodel k = { from m }\nfrom k select y",
      "calls format"
    )
  }

  test("should refuse a model pinned to a connector or stored by a build") {
    refused("model m in other = { from t select id }\nfrom m select id", "is pinned to a connector")
    refused(
      "model m with { materialized: 'table' } = { from t select id }\nfrom m select id",
      "which may be stored"
    )
  }

  test("should check the columns that a query returns without naming them") {
    val types = List("reads ratio of type double", "reads tags of type array(string)")
    verdict("from t").reasons.sorted shouldBe types
    verdict("from t where id > 1").reasons.sorted shouldBe types
    allowed("from u")
    verdict("from u group by w").reasons.exists(_.contains("of type array")) shouldBe true
  }

  test("should refuse a table that isn't known") {
    verdict("from t join sales.s.x as x on t.id = x.id select t.id").reasons shouldContain
      "reads sales.s.x, which isn't a known table"
  }

  test("should refuse what is defined outside the text of the query") {
    val today = Seq("val since = current_date")
    verdict("from t where d >= since select id", before = today).reasons shouldContain
      "uses since, which is defined elsewhere"
    allowed("from t select id")
    val halves = Seq("from t select id / 2 as h\nselect as foo")
    verdict("from foo select h", before = halves).isEligible shouldBe false
  }

  test("should refuse functions whose examples agree but whose results may not") {
    verdict("from t agg id.count_approx_distinct as n").reasons shouldContain
      "calls count_approx_distinct, which isn't known to agree"
    verdict("from t group by v agg v.string_agg(',') as s").reasons shouldContain
      "calls string_agg, which isn't known to agree"
    refused("from t select v.to_int as n", "calls to_int")
    refused("from t select v.upper as n", "calls upper")
  }

  test("should refuse forms whose edge cases differ") {
    val arguments = "with arguments that aren't known to agree"
    refused("from t select d.extract('hour') as h", s"calls extract ${arguments}")
    refused("from t where v.like(v) select id", s"calls like ${arguments}")
    refused("from t where id.in(1, null) select id", s"calls in ${arguments}")
    val types = "compares values of different or unknown types"
    refused("from t where v.in(1, 2) select id", types)
    refused("from t where id.in(from u select w) select id", types)
    verdict("from t where id.between('1', '2') select id").reasons shouldContain types
    allowed("from t where v.starts_with('a') select id")
    allowed("from t where v.like('a%') select id")
    allowed("from t where id.in(1, 2) and id.between(1, 5) select id")
    allowed("from t select d.extract('year') as h")
    verdict("select id from t where starts_with(v, 'a')", isSQL = true).isEligible shouldBe false
    allowed("from t where v like '10%' select id")
    verdict("from t select id concat { from u select uid }").isEligible shouldBe false
    allowed("from t where d >= '2024-02-29':date select id")
    refused("from t where d >= '2024-02-31':date select id", "has GenericLiteral")
    refused("from t where d >= '2023-02-29':date select id", "has GenericLiteral")
  }

  test("should refuse comparisons of different types") {
    allowed("from t where id in (1, 2) select id")
    refused("from t where id in ('1', '2') select id", "compares values")
    allowed("from t where id in (from u select uid) select id")
    refused("from t where id in (from u select w) select id", "compares values")
    verdict("select id from t join t as b using (id)", isSQL = true).reasons shouldContain
      "joins by the names of columns"
  }

  test("should refuse a sum of anything but a stored number") {
    allowed("from t group by v agg amount.sum as s")
    refused("from t group by v agg v.sum as s", "has a sum")
    refused("from t group by v agg wide.sum as s", "NULL on Hive")
    refused("from t group by v agg (amount * amount).sum as s", "NULL on Hive")
  }

  test("should judge a sum by its own input") {
    // `id` is a long, which only makes a sum of itself too large
    allowed("from t group by id agg amount.sum as s")
    allowed("from t group by v agg (if id > 0 then 1 else 0).sum as s")
    refused("from t group by v agg amount.sum as s, id.sum as n", "whose sum may be too large")
    refused("from t group by v agg (if id > 0 then id else 0).sum as s", "whose sum may be too")
  }

  test("should know the values that a computed name stands for") {
    allowed("from t select v, amount * 2 as x group by v agg x.sum as s")
    allowed("from t group by v agg amount.sum as s select s * 2 as y")
    allowed("from t select v, (if id > 0 then null else amount) as x group by v agg x.sum as s")
    refused("from t select v, id as x group by v agg x.sum as s", "whose sum may be too large")
    refused("from t select v, wide as x group by v agg x.sum as s", "NULL on Hive")
    // The sum of an int is a long, which the double of it may pass
    val n = Map("n" -> Seq("k" -> "int", "x" -> "int"), "l" -> Seq("j" -> "int", "x" -> "long"))
    def of(q: String) = verdict(q, tables = n).reasons
    of("from n group by k agg x.sum as s") shouldBe Nil
    of("from n group by k agg x.sum as s select s * 2 as y") shouldBe
      List("computes a whole number that may be too large for its type")
    of("from n group by k agg x.sum as s agg s.sum as y") shouldBe
      List("sums whole numbers, whose sum may be too large for its type")
    // A name stands for the widest of its values, wherever they are
    of("from n where k in (from l select j) group by k agg x.sum as s") shouldBe
      List("sums whole numbers, whose sum may be too large for its type")
    of("from n where k in (from l select x) group by x agg k.sum as s") shouldBe Nil
    verdict("from t group by v agg amount.sum as amount select amount.sum as s").isEligible shouldBe
      false
  }

  test("should count the digits of the type that Hive gives a whole number beside a decimal") {
    // Hive makes an int beside a decimal a decimal(10,0), and cuts the scale past 38 digits
    val k = Map(
      "k" -> Seq("id" -> "long", "r" -> "decimal(32,3)", "q" -> "decimal(3,3)"),
      "w" -> Seq("p" -> "decimal(28,2)", "c" -> "decimal(27,2)")
    )
    val reason        = "computes a decimal that may have more than 38 digits"
    def of(q: String) = verdict(q, tables = k).reasons
    of("from w select c * 2 as y") shouldBe Nil
    of("from w select p * 2 as y") shouldBe List(reason)
    of("from k select (if id > 0 then 0.5 else q) * r as y") shouldBe Nil
    of("from k select (if id > 0 then 1 else q) * r as y") shouldBe List(reason)
    of("from k select r, (if id > 0 then 1 else q) as x select x * r as y") shouldContain reason
  }

  test("should refuse what only Hive writes or reads in another way") {
    val wv  = connector("wvlet", "wvlet")
    val k   = Map("k" -> Seq("a" -> "decimal(20,6)", "r" -> "decimal(20,7)"))
    val dec = "has decimals of more than 6 fraction digits, which Hive writes differently"
    verdict("from k select a", tables = k).reasons shouldBe Nil
    verdict("from k select r", tables = k).reasons shouldBe List(dec)
    verdict("from k select a * 0.1 as x", tables = k).reasons shouldBe List(dec)
    verdict("from k select r", wv, tables = k).reasons shouldBe Nil
    val wide = Map("k" -> Seq("a" -> "decimal(15,2)", "g" -> "decimal(27,2)", "n" -> "int"))
    def of(q: String) = verdict(q, tables = wide).reasons
    val mixed         = "compares decimals that Hive may hold in different forms, which fails"
    of("from k where a = a and g > 1 and a * n > 0.5 select n") shouldBe Nil
    of("from k where a - 1.50 = a * n select n") shouldBe List(mixed)
    of("from k where a = g select n") shouldBe List(mixed)
    of("from k select (if n > 0 then a else g) as x") shouldBe List(mixed)
    verdict("from k where a = g select n", wv, tables = wide).reasons shouldBe Nil
    val hidden = List(
      // Both sides have fewer than 18 digits
      "from k where 0.0 * n >= 0.5 * n select n",
      "from k where (if n > 0 then 1 else a) = g select n",
      "from k where (if n > 0 then 1 else a) = (if n > 0 then 1 else g) select n",
      "from k where a * 1.50 = g select n",
      "from k where a.not_in(from k select g) select n",
      "from k where s * 3000000000 = s select n",
      "from k where a = g and n in (from other select m) select n"
    )
    val columns = Map(
      "k"     -> (wide("k") :+ ("s" -> "decimal(5,2)")),
      "other" -> Seq("m" -> "int", "a" -> "decimal(27,2)")
    )
    hidden.filterNot(q => verdict(q, tables = columns).reasons.contains(mixed)) shouldBe Nil
    val named = "from u group by w agg uid.min as uid"
    allowed("from u group by w agg uid.min as m")
    refused(named, "names a value of a group like a column of its input")
    verdict("from u where uid = 1 group by uid agg _.count as w", wv).reasons shouldBe Nil
  }

  test("should check the digits of a comparison when only some values are whole numbers") {
    val reason = "compares decimals that may not fit in 38 digits"
    val k      = Map(
      "k" -> Seq("id" -> "long", "a" -> "decimal(38,0)", "b" -> "decimal(38,37)"),
      "m" -> Seq("j" -> "long", "a" -> "int", "b" -> "int")
    )
    def of(q: String) = verdict(q, tables = k).reasons
    of("from m where a = b select j") shouldBe Nil
    of("from k where a = b and id in (from m select j) select id") shouldContain reason
    of("from k where (if id > 0 then 1 else a) = (if id > 0 then 1 else b) select id")
      .shouldContain(reason)
  }

  test("should look up each computed name once") {
    val steps = (1 to 40).map(i => s"add x${i - 1} + x${i - 1} as x${i}").mkString(" ")
    refused(s"from t select amount as x0 ${steps}", "more than 38 digits")
    val squares = (1 to 40).map(i => s"add x${i - 1} * x${i - 1} as x${i}").mkString(" ")
    verdict(s"from t select amount as x0 ${squares}").reasons shouldContain
      "computes a decimal that may have more than 38 digits"
  }

  test("should know the kind of a sum and of an extreme") {
    val wv = connector("wvlet", "wvlet")
    verdict("from t group by v agg amount.sum as s order by s desc", wv).reasons shouldBe Nil
    verdict("from t group by id agg d.max as m order by m", wv).reasons shouldBe Nil
    verdict("from t group by id agg v.max as m order by m", wv).reasons shouldBe
      List("orders text, which the Wvlet engine does by other units")
    allowed("from t group by v agg amount.sum as s where s > 10")
    refused("from t group by v agg amount.sum as s where s = 'a'", "compares values")
    refused("from t group by v agg d.max as m where m > 1", "compares values")
  }

  test("should refuse a type of a table that isn't known") {
    val k = Map("k" -> Seq("id" -> "long", "x" -> "uuid", "a" -> "A"))
    verdict("from k select id", tables = k).reasons shouldBe Nil
    verdict("from k select x", tables = k).reasons shouldBe List("reads x of type uuid")
    verdict("from k select a", tables = k).isEligible shouldBe false
  }

  test("should refuse a table read through the name of a connector") {
    verdict("from other.t select id").reasons shouldBe
      List("reads other.s.t through the name of a connector")
  }

  test("should refuse to move a query from an engine that wasn't compared") {
    val q = "from t select id order by id desc limit 10"
    verdict(q, connector("wvlet", "wvlet")).reasons shouldBe Nil
    verdict(q, connector("wvlet", "wvlet"), connector("snowflake", "snowflake")).isEligible shouldBe
      false
  }

  test("should refuse tables that describe the engine") {
    val q    = "from information_schema.tables select table_name"
    val meta = Map("information_schema.tables" -> Seq("table_name" -> "string"))
    verdict(q, tables = meta).reasons match
      case List(r) =>
        r shouldContain "describes the engine itself"
      case other =>
        fail(s"one reason expected: ${other}")
  }

  test("should refuse arguments that an engine converts or doesn't take") {
    allowed("from t where v like '1%' select id")
    refused("from t where id like '1%' select id", "a like of something but a string")
    allowed("from t select d.diff_days(d) as n")
    allowed("from t select d.diff_days('2024-01-31':date) as n")
    refused("from t select d.diff_days(v) as n", "calls diff_days with arguments")
    refused("from t where v.starts_with(id) select id", "calls starts_with with arguments")
    refused("from t where v.starts_with('') select id", "calls starts_with with arguments")
  }

  private def sql(q: String): List[String] = verdict(q, isSQL = true).reasons

  test("should check the arguments of functions called in SQL") {
    sql("select count(distinct v) as n from t") shouldBe Nil
    sql("select max(id) as m from t") shouldBe Nil
    sql("select sum(amount) as s from t") shouldBe Nil
    sql("select length(v) as n from t") shouldBe Nil
    val refusals = List(
      "select count(distinct v, d) as n from t",
      "select max(id, 2) as m from t",
      "select sum(amount order by id nulls last) as s from t",
      "select sum(distinct amount) as s from t",
      "select length(id) as n from t",
      "select year(v) as n from t"
    )
    refusals.foreach(q => sql(q).exists(_.contains("with arguments that")) shouldBe true)
  }

  test("should not trust the digits of a name that the query gives to another value") {
    val p = Map("p" -> Seq("id" -> "int", "price" -> "decimal(18,2)"))
    verdict("from p group by id agg price.sum as s", tables = p).isEligible shouldBe true
    val q = "from p group by price * price as price agg _.count as n group by n agg price.sum as s"
    verdict(q, tables = p).isEligible shouldBe false
  }

  test("should refuse an alias in HAVING or GROUP BY of SQL") {
    sql("select v, count(*) as n from t group by v having v = 'a'") shouldBe Nil
    sql("select v, count(*) as id from t group by v having id > 1") shouldContain
      "filters, groups, or sorts in SQL by an alias"
    allowed("from t group by v agg _.count as n where n > 1")
  }

  test("should refuse to compare decimals that may not fit") {
    val k = Map(
      "t" -> Seq("id" -> "long", "amount" -> "decimal(15,2)"),
      "k" -> Seq("r" -> "decimal(38,30)", "q" -> "decimal(10,2)")
    )
    val wv = connector("wvlet", "wvlet")
    verdict("from t join k on t.id = k.q select t.id", wv, tables = k).reasons shouldBe Nil
    verdict("from t join k on t.id = k.r select t.id", wv, tables = k).reasons shouldBe
      List("compares decimals that may not fit in 38 digits")
    allowed("from t where amount between 0.05 and 24 select id")
  }

  test("should refuse joins and subqueries that some engine doesn't run") {
    allowed("from t left join u on t.id = u.uid select t.id, u.w")
    refused("from t full join u on t.id < u.uid select t.id, u.w", "has a full join")
    allowed("from t where id in (from u select uid) and v = 'a' select id")
    refused("from t where id in (from u select uid) or v = 'a' select id", "has a subquery")
    verdict("from t where id in (from u where w = v select uid) select id").reasons shouldContain
      "has a subquery that may read the columns around it"
    refused("from t where exists { from u where uid = 1 } select id", "has a subquery")
    allowed("from t where exists { from u where uid = id } select id")
    sql("select count(*) as n from (select * from u a join u b on a.uid = b.uid) x") shouldContain
      "joins relations that share a column name"
  }

  test("should allow a subquery that joins the rows around it by a column") {
    allowed("from t where exists { from u where uid = id } select id")
    allowed("from t where v = 'a' and not exists { from u where uid = id and w != v } select id")
    allowed("from t as a where exists { from t as b where b.id = a.id and b.v != a.v } select a.id")
    allowed("from t where exists { from u, t as b where uid = t.id and b.id = uid } select id")
    allowed("from t where id.not_in(from u select uid) select id")
    allowed("from t where d = { from t as b where b.id = t.id select b.d.max } select id")
    val ofDecimals =
      "from t where amount > { from t as b where b.id = t.id select b.amount.min } select id"
    verdict(ofDecimals, connector("wvlet", "wvlet")).reasons shouldBe Nil
    refused(ofDecimals, "compares decimals that Hive may hold in different forms")
    allowed("from t where id > { from u select uid.max } select id")
    allowed("from t where id in (from t as b where b.v = 'a' select id) select id")
    allowed("from t where id in (from t where t.v = 'a' select id) select id")
    allowed("from t where id > { from u select uid.count } select id")
    allowed("from t where id in (from u where uid in (from t select id) select uid) select id")
    sql("select id from t where exists (select * from u where uid = id)") shouldBe Nil
    val refusals = List(
      // Engines that join it lose the 0 of a row without a match
      "from t where id > { from u where uid = id select w.count } select id",
      // The Wvlet engine joins the row around a value by equalities only
      "from t where id = { from u where uid = id and w != v select uid.max } select id",
      "from t where id = { from u, t as b where uid = t.id and b.v != t.v select uid.max } select id",
      // `t` is the table around the subquery, although the subquery reads it by another name
      "from t where id in (from t as b where b.v != t.v select id) select id",
      "from t as v where id in (from t as b where b.v = v.v select id) select id",
      // The Wvlet engine looks for `t` only in the top filter of a select
      "from t where exists { from u join t as b on b.id = u.uid and u.uid = t.id } select id",
      "from t where exists { from u where uid = id where w = 'a' } select id",
      "from t where id = { from u where uid = id agg uid.max } select id",
      "from t where exists { from u where uid = id and v = 'a' } select id",
      // `v` is a column of the table around it and of the nested one
      "from t where id > { from u where uid in (from t select id) and v = 'a' select uid.max } select id",
      "from t where id in (from u where uid in (from t select id) and v = 'a' select uid) select id",
      // The inner select drops `v`, so it is the one of the table around it
      "from t where id in (from { from t select id } where v = 'a' select id) select id",
      // Without an equality, engines have no join for it
      "from t where exists { from u where uid > id } select id",
      "from t where exists { from u where uid = 1 or uid = id } select id",
      // Both tables have the column
      "from t where exists { from t as b where id = id } select id",
      "from t as a where exists { from t as b where b.id = a.id and v = 'a' } select a.id",
      // More than one row, or groups
      "from t where id = { from u select uid } select id",
      "from t where id = { from u where uid = id group by w agg uid.max as m select m } select id",
      "from t where exists { from u where uid = id limit 1 } select id",
      "from t where exists { from u where uid = id agg _.count as n } select id",
      // Not a condition by itself
      "from t where id = 1 or exists { from u where uid = id } select id",
      "from t select exists { from u where uid = id } as x",
      "from t left join u on t.id = u.uid where exists { from u as b where b.uid = t.id } select t.id"
    )
    refusals.filterNot(q => verdict(q).reasons.exists(_.contains("has a subquery"))) shouldBe Nil
    refused(
      "from t where v = { from t as b where b.id = t.id select b.d.max } select id",
      "compares"
    )
  }

  test("should allow set operations whose sides have the same columns") {
    allowed(
      "from { from t select id concat { from u select uid as id } } group by id agg _.count as n"
    )
    allowed("from t select id, v intersect { from t select id, v }")
    allowed("from t select id, v except { from t where id > 1 select id, v }")
    val refusals = List(
      "from t select id concat { from u select uid }",
      "from t select id concat { from t select v as id }",
      "from t select id concat { from t select id order by id limit 1 }",
      "from t select id intersect all { from t select id }",
      "from t select id except all { from t select id }",
      "from t group by id agg v.max as x concat { from t group by id agg d.max as x }",
      "from t group by v agg id.max as x concat { from t group by v agg amount.max as x }"
    )
    refusals.filter(q => verdict(q).isEligible) shouldBe Nil
  }

  test("should allow a join of tables that share column names when each name has one table") {
    allowed("from t as a join t as b on a.id = b.id select a.id as x, b.v as y")
    allowed("from t as a join t as b on a.id = b.id where a.v = 'a' group by b.d agg _.count as n")
    val shares   = "column name"
    val refusals = List(
      "from t as a join t as b on a.id = b.id",
      "from t as a join t as b on a.id = b.id select a.id, v",
      "from t as a join t as b on a.id = b.id where v = 'a' select a.id",
      "from t as a join t as b on a.id = b.id select *",
      "from { from t as a join t as b on a.id = b.id } select id",
      // `b.id` isn't the key
      "from t as a join t as b on a.v = b.v group by a.id agg b.id as x, _.count as n",
      "from t as a join t as b on a.v = b.v group by a.id where b.id is not null agg _.count as n",
      "from t as a join t as b on a.id = b.id group by a.v as id agg b.id as x, _.count as n"
    )
    refusals.filterNot(q => verdict(q).reasons.exists(_.contains(shares))) shouldBe Nil
  }

  test("should allow a single row to be sorted by its aggregate") {
    allowed("from t select _.count as n order by count(*) limit 1")
    allowed("from t select _.count as n limit 1")
    refused("from t select id.max as m order by m.max", "outside agg and select")
    refused("from t select id.max as max order by max.max", "outside agg and select")
    refused("from t group by v agg _.count as n limit 1", "has a limit")
    refused("from t group by v agg _.count as n order by count(*)", "outside agg and select")
  }

  test("should refuse a sort by an expression over an alias in SQL") {
    val wv                 = connector("wvlet", "wvlet")
    def reasons(q: String) = verdict(q, wv, isSQL = true).reasons
    reasons("select (case when uid > 1 then uid end) as uid from u order by uid") shouldBe Nil
    reasons("select uid from u order by (case when uid > 1 then uid end)") shouldBe Nil
    reasons(
      "select (case when uid > 1 then uid end) as uid from u order by (case when uid > 1 then uid end)"
    ) shouldBe List("filters, groups, or sorts in SQL by an alias")
  }

  test("should refuse a condition that isn't a boolean") {
    val b = Map("b" -> Seq("id" -> "int", "ok" -> "boolean"))
    verdict("from b where ok and not ok select id", tables = b).reasons shouldBe Nil
    verdict("from b select (if ok then 1 else 0) as x", tables = b).reasons shouldBe Nil
    val refusals = List(
      "from t where id select v",
      "from t where not id select v",
      "from t where v = 'a' and id select v",
      "from t select (if id then 1 else 0) as x",
      "from t join u on t.id select u.w"
    )
    refusals.foreach(q => verdict(q).reasons shouldContain "has a condition that isn't a boolean")
  }

  test("should refuse an alias with a list of columns") {
    sql("select x.uid from u as x") shouldBe Nil
    sql("select a from u as x(a, b)") shouldContain "names the columns of a relation in its alias"
  }

  test("should refuse a subquery whose names hide a read of the columns around it") {
    val reason = "has a subquery that may read the columns around it"
    allowed("from t where id in (from u where w = 'a' select uid) select id")
    verdict("from t where id in (from u where w = v select v = uid) select id")
      .reasons shouldContain reason
    val day = tables.updated("t", Seq("id" -> "long", "day" -> "long"))
    verdict("from t where id in (from u where uid = day select uid) select id", tables = day)
      .reasons shouldContain reason
  }

  test("should refuse text that Hive replaces") {
    allowed("from t where v = 'a$b' select id")
    verdict("select id from t where v = '${system:user.name}'", isSQL = true).reasons shouldContain
      "has a ${ in a string"
  }

  test("should refuse a column outside an aggregate of its group") {
    val reason = "reads a column of a group outside an aggregate"
    allowed("from u agg _.count as n")
    allowed("from u group by w agg (w is null) as x, _.count as n")
    allowed("from u group by w where w is not null agg _.count as n")
    sql("select w, count(*) as n from u group by w") shouldBe Nil
    List(
      "from u agg uid as x",
      "from u agg (uid is null) as x",
      "from u agg (if uid > 1 then 1 else 0) as x",
      "from u group by w agg (uid is null) as x",
      "from u group by w where uid is null agg _.count as n"
    ).foreach(q => verdict(q).reasons shouldContain reason)
    verdict("from u group by w").isEligible shouldBe false
    sql("select uid, count(*) as n from u") shouldContain reason
  }

  test("should refuse to compare the order of texts") {
    val reason = "compares the order of texts"
    refused("from u where w < 'b' select uid", reason)
    refused("from u where w between 'a' and 'b' select uid", reason)
    allowed("from u where w = 'b' select uid")
    allowed("from u where uid < 2 select uid")
  }

  test("should refuse to sort text on the Wvlet engine") {
    val wv     = connector("wvlet", "wvlet")
    val reason = "orders text, which the Wvlet engine does by other units"
    List("from u agg w.max as m", "from u select uid, w order by w, uid limit 1").foreach { q =>
      verdict(q, wv).reasons shouldBe List(reason)
      allowed(q)
    }
    verdict("from u where w = 'b' select uid order by uid", wv).reasons shouldBe Nil
    verdict("from u agg uid.max as m", wv).reasons shouldBe Nil
  }

  test("should refuse a condition that reads no column") {
    allowed("from u group by w agg _.count as n where n > 1")
    refused("from u agg _.count as n where 1.50 <= 0.0", "reads no column")
    refused("from u where uid = 1 and 'a'.starts_with('A') select uid", "reads no column")
  }

  test("should refuse to go on after an order of the rows") {
    allowed("from u select uid order by uid")
    refused("from u order by uid, w exclude w", "goes on after it orders its rows")
    refused("from u order by uid, w limit 2 select uid", "goes on after it orders its rows")
  }

  test("should refuse a part of a date beside a number that no date has") {
    allowed("from t where d.year = 2024 select id")
    refused("from t where d.year = 3000000000 select id", "a part of a date beside a number")
  }

  test("should refuse a query without columns") {
    allowed("from u exclude w")
    refused("from u exclude uid, w", "excludes every column")
  }

  test("should refuse a like pattern with characters outside the basic plane") {
    val emoji = String(Character.toChars(0x1f600))
    allowed("from u where w like 'é_' select uid")
    refused(s"from u where w like '${emoji}_' select uid", "a like pattern")
    refused(s"from u where w.like('${emoji}_') select uid", "calls like with arguments")
  }

  test("should refuse a sum of large literals") {
    val q = "from n agg (if id > 0 then 9000000000000000000 else 0).sum as s"
    val n = Map("n" -> Seq("id" -> "int"))
    verdict(q, tables = n).isEligible shouldBe false
    verdict("from n agg (if id > 0 then 9 else 0).sum as s", tables = n).reasons shouldBe Nil
  }

  test("should refuse a limit over two columns of one name") {
    verdict("from t as a join t as b on a.id = b.id select a.id, b.id order by a.id limit 10")
      .isEligible shouldBe false
  }

  test("should refuse SQL that leaves the place of NULLs to the engine") {
    val q = "select id, v from t order by id desc"
    verdict(q, isSQL = true).reasons shouldBe List("sorts in SQL without saying where NULLs go")
    verdict(s"${q} nulls last", isSQL = true).reasons shouldBe Nil
    verdict(q, to = connector("wvlet", "wvlet"), isSQL = true).reasons shouldBe Nil
    verdict("from t select id, v order by id desc").reasons shouldBe Nil
  }

  test("should refuse a catalog name that the other connector doesn't use") {
    val to = hive.withCatalog("lake")
    verdict("from t select id", to).reasons shouldBe Nil
    verdict("from sales.s.t select id", to).reasons shouldBe
      List("names a catalog, and hive has the tables in another")
  }

  test("should refuse what the user may not do on the other connector") {
    val bob                 = Principal("bob", org = Some("acme"))
    def policy(gs: String*) = InMemoryAccessControl(
      AccessPolicy(grants =
        gs.map { g =>
          val Array(p, on, to) = g.split(" on | to ")
          Grant(Privilege.parse(p), SecurableObject.parse(on), Grantee.parse(to))
        }
      )
    )
    val read = Seq(
      "usage on catalog sales to user bob",
      "read on schema sales.s to user bob",
      "run_job on org acme to org acme"
    )
    val q = "from t select id"
    verdict(q, access = Some(bob -> policy(read*))).reasons shouldBe
      List("the user may not use hive")
    val usage = "usage on connection hive to user bob"
    verdict(q, access = Some(bob -> policy(read :+ usage*))).reasons shouldBe Nil
    // The same table under the other connector's catalog
    verdict(q, to = hive.withCatalog("lake"), access = Some(bob -> policy(read :+ usage*)))
      .reasons shouldBe List("the user may not read lake.s.t on hive")
  }

  // Hive lost rows of the subtotals of TPC-DS q05 and q14, without an error
  test("should refuse subtotals") {
    def sql(groupBy: String) =
      verdict(s"select id, v, count(*) as n from t group by ${groupBy}", isSQL = true).reasons
    allowed("from t group by id, v agg _.count as n")
    sql("id, v") shouldBe Nil
    verdict("from t group by rollup(id, v) agg _.count as n").reasons shouldContain
      "calls rollup, which isn't known to agree"
    verdict("from t group by cube(id, v) agg _.count as n").reasons shouldContain
      "calls cube, which isn't known to agree"
    verdict("from { from t group by rollup(id, v) agg _.count as n } select n")
      .reasons shouldContain "calls rollup, which isn't known to agree"
    for (groupBy, name) <- Seq(
        "rollup(id, v)"                 -> "Rollup",
        "cube(id, v)"                   -> "Cube",
        "grouping sets ((id, v), (id))" -> "GroupingSets"
      )
    do
      val reasons = sql(groupBy)
      debug(s"${groupBy}: ${reasons}")
      reasons.exists(_.contains(name)) shouldBe true
  }

  test("should refuse the TPC-DS queries with subtotals") {
    val rollups = Seq(5, 14, 18, 22, 67, 70, 77, 80, 86)
    for
      i  <- rollups
      to <- Seq(hive, connector("wvlet", "wvlet"))
    do
      val q       = Files.readString(Paths.get(f"spec/tpcds/q${i}%02d.wv"))
      val reasons = verdict(q, to).reasons
      debug(s"q${i} to ${to.name}: ${reasons.mkString("; ")}")
      reasons shouldContain "calls rollup, which isn't known to agree"
  }

  test("should allow only the TPC-H queries that were measured to agree") {
    val schema = Files.readString(Paths.get("spec/tpch/schema.wv"))
    val tpch   =
      """(?s)table (\w+) = \{(.*?)\n\}"""
        .r
        .findAllMatchIn(schema)
        .map { m =>
          m.group(1) ->
            m.group(2)
              .trim
              .linesIterator
              .map { l =>
                val Array(n, t) = l.trim.split(": *", 2)
                n -> t.replace('[', '(').replace(']', ')')
              }
              .toSeq
        }
        .toMap
    def eligible(to: ConnectorConfig): Seq[String] =
      val verdicts = (1 to 22).map { i =>
        val q = Files.readString(Paths.get(s"spec/tpch/q${i}.wv"))
        s"q${i}" -> verdict(q, to, tables = tpch)
      }
      verdicts.foreach((q, v) => debug(s"${to.name} ${q}: ${v.reasons.mkString("; ")}"))
      verdicts.collect {
        case (q, v) if v.isEligible =>
          q
      }
    // TPCHAgreementTest: all but q1 and q14, whose averages and quotients of decimals are rounded
    eligible(connector("wvlet", "wvlet")) shouldBe Seq("q5", "q6", "q13", "q19")
    eligible(hive) shouldBe Seq("q4", "q12", "q13", "q16", "q21")
  }

end EngineEligibilityTest
