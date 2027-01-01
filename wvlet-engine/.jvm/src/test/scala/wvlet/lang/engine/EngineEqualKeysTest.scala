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
package wvlet.lang.engine

import wvlet.lang.compiler.*
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.expr.*
import wvlet.lang.engine.runtime.EqualKeys
import wvlet.lang.engine.vector.PType
import wvlet.lang.model.plan.Relation
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Paths
import java.sql.DriverManager
import scala.util.Using

/**
  * Doubles that are equal as keys may be different values (`-0.0` and `0.0`), so a rewrite must not
  * evaluate an expression over a double key on one row for all rows with equal keys. Each test
  * checks that the rewrite applies to an integer key, or to a use that can't tell equal doubles
  * apart, so that the refusal isn't for another reason
  */
class EngineEqualKeysTest extends UniTest:
  private val dir     = Paths.get("target/engine-test/equal-keys").toAbsolutePath
  private val options = OptimizerOptions()
    .withValidatePlans(true)
    .withDisabled(Optimization.ScanRowFilters)

  private val engine: WvletEngine =
    Files.createDirectories(dir)
    Class.forName("org.duckdb.DuckDBDriver")
    Using.resource(DriverManager.getConnection("jdbc:duckdb:")) { conn =>
      Using.resource(conn.createStatement()) { st =>
        def copy(name: String, sql: String): Unit = st.execute(
          s"copy (${sql}) to '${dir.resolve(name + ".parquet")}' (format parquet)"
        )
        // Each integer column has a double twin
        copy(
          "dim",
          """select i as id, i as ik, cast(i as double) as xk, i % 7 as g,
            |  cast(i % 7 as double) as x, 'n' || i as nm from range(200) t(i)""".stripMargin
        )
        copy(
          "sales",
          """select i % 100 as uid, cast(i % 100 as double) as xuid, i as amt, i % 3 as t
            |from range(4000) t(i)""".stripMargin
        )
      }
    }
    val e = WvletEngine(baseDir = dir.toString, optimizer = options)
    e.catalog.registerParquet("sales", dir.resolve("sales.parquet").toString)
    e.catalog
      .registerParquet(
        "dim",
        dir.resolve("dim.parquet").toString,
        Seq(Seq("id"), Seq("ik"), Seq("xk"))
      )
    e

  end engine

  private val compiler = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))

  private def withQuery[A](query: String)(f: Context ?=> Relation => A): A =
    val unit      = CompilationUnit.fromSqlString(query)
    val r         = compiler.compileSingleUnit(unit)
    given Context = r.context
    val q         = EngineTPCHBench.queryOf(unit).getOrElse(fail(s"No query in ${query}"))
    f(GenSQL.expand(q, summon[Context]))

  private def plan(e: WvletEngine, query: String): String = withQuery(query)(q => e.explain(q))

  /** Whether the optimization changes the query's plan, which keeps its rows */
  private def fires(o: Optimization, query: String, base: OptimizerOptions = options): Boolean =
    val on                   = engine.withOptimizer(base)
    val off                  = engine.withOptimizer(base.withDisabled(o))
    def rows(e: WvletEngine) =
      withQuery(query)(q => e.execute(q).rows.map(_.mkString(",")).toSeq.sorted)
    rows(on) shouldBe rows(off)
    debug(s"${query}\n${plan(on, query)}")
    plan(on, query) != plan(off, query)

  /** Whether the condition with the constant 12345 runs before the first operator named `op` */
  private def movedBelow(op: String, query: String, base: OptimizerOptions = options): Boolean =
    val lines = plan(engine.withOptimizer(base), query).linesIterator.toSeq
    debug(s"${query}\n${lines.mkString("\n")}")
    val cond = lines.indexWhere(_.contains("12345"))
    val at   = lines.indexWhere(_.contains(op))
    cond shouldNotBe -1
    at shouldNotBe -1
    cond < at

  /** The filter moves over an integer key, and as a comparison of a double key, only */
  private def movesUnlessArithmetic(op: String)(query: (String, String) => String): Unit =
    movedBelow(op, query("g", "g * 2 < 12345")) shouldBe true
    movedBelow(op, query("x", "x < 12345")) shouldBe true
    movedBelow(op, query("x", "x * 2 < 12345")) shouldBe false

  test("filters over a window's partition keys") {
    movesUnlessArithmetic("Window") { (c, cond) =>
      s"select * from (select id, ${c}, count(*) over (partition by ${c}) as n from dim) t where ${cond}"
    }
  }

  test("filters over group keys") {
    movesUnlessArithmetic("Agg") { (c, cond) =>
      s"select * from (select ${c}, count(*) as n from dim group by ${c}) t where ${cond}"
    }
  }

  test("filters over group keys that are intervals") {
    // 1 month and 30 days are one group, with the text of its first row
    def query(cond: String) =
      s"""select * from (
         |  select i, count(*) as n
         |  from (values (interval '1 month'), (interval '30 days'), (interval '2 days')) t(i)
         |  group by i
         |) t where ${cond}""".stripMargin
    def counts(cond: String) = withQuery(query(cond))(q => engine.execute(q).rows.map(_.last).toSeq)
    counts("cast(i as varchar) = '1 month'") shouldBe Seq(2L)
    counts("cast(i as varchar) = '30 days'") shouldBe Nil
    counts("i = interval '30 days'") shouldBe Seq(2L)
    counts("i in (interval '30 days', interval '9 days')") shouldBe Seq(2L)
    counts("i not in (interval '30 days', interval '9 days')") shouldBe Seq(1L)
    // A comparison of the key still moves below
    movedBelow("Agg", query("i < interval '12345 days'")) shouldBe true
    movedBelow("Agg", query("cast(i as varchar) <> '12345'")) shouldBe false
  }

  test("filters over join keys that are intervals") {
    // The condition holds for the left key only, whose text differs from that of the right key
    withQuery("""select count(*) as n
        |from (values (interval '1 month'), (interval '2 days')) a(i)
        |join (values (interval '30 days'), (interval '2 days')) b(j) on a.i = b.j
        |where cast(a.i as varchar) = '1 month'""".stripMargin)(q =>
      engine.execute(q).rows.map(_.last).toSeq
    ) shouldBe Seq(1L)
  }

  test("filters over distinct rows") {
    movesUnlessArithmetic("Agg") { (c, cond) =>
      s"select * from (select distinct ${c} from dim) t where ${cond}"
    }
  }

  test("filters over a set operation") {
    movesUnlessArithmetic("Agg") { (c, cond) =>
      s"select * from (select ${c} from dim intersect select ${c} from dim where id < 50) t where ${cond}"
    }
  }

  test("filters over columns that a partition key determines") {
    def query(c: String) =
      s"""select * from (
         |  select ${c}, nm, count(*) over (partition by ${c}, g) as n from dim
         |) t where nm <> 'n12345'""".stripMargin
    val base = options.withDisabled(Optimization.CollapseWindowFrames)
    movedBelow("Window", query("ik"), base) shouldBe true
    movedBelow("Window", query("xk"), base) shouldBe false
  }

  test("group keys that another determines") {
    val o                = Optimization.DependentGroupKeys
    def query(c: String) = s"select ${c}, nm, count(*) as n from dim group by ${c}, nm"
    fires(o, query("ik")) shouldBe true
    fires(o, query("xk")) shouldBe false
    def computed(c: String) =
      s"select ${c}, ${c} * 2 as y, count(*) as n from dim group by ${c}, ${c} * 2"
    fires(o, computed("g")) shouldBe true
    fires(o, computed("x")) shouldBe false
  }

  // Doubles have no distinct count unless a filter lists their values
  private val few = "select * from sales where xuid in (1e0, 2e0, 3e0) and uid in (1, 2, 3)"

  test("eager aggregations by a column that an expression reads above them") {
    val o                  = Optimization.EagerAggregation
    def query(key: String) =
      s"select nm, ${key} as k, sum(amt) as s from (${few}) s join dim on uid = id group by nm, ${key}"
    fires(o, query("uid * 2")) shouldBe true
    fires(o, query("xuid")) shouldBe true
    fires(o, query("xuid * 2")) shouldBe false
  }

  test("counts below an outer join by a column that its key reads in an expression") {
    val o                  = Optimization.OuterCountPushdown
    def query(key: String) =
      s"select id, count(amt) as n from dim left join (${few}) s on ${key} group by id"
    fires(o, query("ik = uid + 1")) shouldBe true
    fires(o, query("xk = xuid")) shouldBe true
    fires(o, query("xk = xuid + 1")) shouldBe false
  }

  test("aggregations computed as a window over a join") {
    val o                           = Optimization.AggregateWindows
    def query(k: String, u: String) =
      s"""select sum(amt) as s from sales, dim
         |where ${u} = ${k} and nm = 'n5' and amt < (
         |  select avg(s2.amt) from sales s2 where s2.${u} = dim.${k}
         |)""".stripMargin
    fires(o, query("ik", "uid")) shouldBe true
    fires(o, query("xk", "xuid")) shouldBe false
  }

  test("window keys that another determines") {
    val o                = Optimization.ReduceWindowKeys
    val base             = options.withDisabled(Optimization.CollapseWindowFrames)
    def query(c: String) = s"select id, count(*) over (partition by ${c}, ${c} * 2) as n from dim"
    fires(o, query("g"), base) shouldBe true
    fires(o, query("x"), base) shouldBe false
    def declared(c: String) = s"select id, count(*) over (partition by ${c}, nm) as n from dim"
    fires(o, declared("ik"), base) shouldBe true
    fires(o, declared("xk"), base) shouldBe false
  }

  test("window keys over a column equal to a constant") {
    val o                = Optimization.ReduceWindowKeys
    def query(c: String) =
      s"""select id, count(*) over (partition by id % 2, ${c} * 2) as n
         |from dim where ${c} = cast(3 as ${
          if c == "x" then
            "double"
          else
            "bigint"
        })""".stripMargin
    fires(o, query("g")) shouldBe true
    fires(o, query("x")) shouldBe false
  }

  test("filters over EXCEPT") {
    movesUnlessArithmetic("Agg") { (c, cond) =>
      s"select * from (select ${c} from dim except select ${c} from dim where id < 50) t where ${cond}"
    }
  }

  test("distinct rows computed below a join") {
    val o                = Optimization.EagerDistinct
    def query(e: String) = s"select distinct nm, ${e} as k from (${few}) s join dim on uid = id"
    fires(o, query("uid * 2")) shouldBe true
    fires(o, query("xuid")) shouldBe true
    fires(o, query("xuid * 2")) shouldBe false
  }

  test("eager aggregations below an expression of the other side's doubles") {
    val q =
      "select x * 2 as y, nm, sum(amt) as s from sales join dim on uid = id group by x * 2, nm"
    fires(Optimization.EagerAggregation, q) shouldBe true
  }

  test("eager aggregations replaced by a lookup of a unique key") {
    val o                           = Optimization.EagerLookupProjection
    def query(k: String, u: String) =
      s"select ${k}, nm, sum(amt) as s from (${few}) s join dim on ${u} = ${k} group by ${k}, nm"
    fires(o, query("ik", "uid")) shouldBe true
    fires(o, query("xk", "xuid")) shouldBe false
  }

  test("a self join's keys alone") {
    def query(k: String) =
      s"""select distinct l.${k} from sales l
         |where exists (select 1 from sales r where r.${k} = l.${k} and r.t <> l.t)""".stripMargin
    // The whole semi join becomes the groups: the table is scanned once
    def scans(k: String) = plan(engine, query(k)).linesIterator.count(_.contains("Scan[sales]"))
    scans("uid") shouldBe 1
    scans("xuid") shouldBe 2
  }

  test("groups of an IN subquery reused as the table") {
    val o                           = Optimization.ReuseInSubqueryAggregates
    def query(k: String, u: String) =
      s"""select nm, sum(amt) as s from dim, sales
         |where ${k} = ${u} and ${k} in (
         |  select ${u} from sales group by ${u} having sum(amt) > 10
         |) group by nm""".stripMargin
    fires(o, query("ik", "uid")) shouldBe true
    fires(o, query("xk", "xuid")) shouldBe false
  }

  test("which expressions have one value for equal columns") {
    val x                    = ColRef(0, PType.Float64, "x")
    val y                    = ColRef(1, PType.Float64, "y")
    val l                    = ColRef(2, PType.AnyT, "l")
    val g                    = ColRef(3, PType.Int64, "g")
    val k                    = Const(1.0, PType.Float64)
    def sum(a: VExpr): VExpr = Arith(ArithOp.Add, a, k, PType.Float64)
    val same                 = Seq(
      g,
      Compare(CmpOp.Lt, x, k),
      Compare(CmpOp.Eq, x, y),
      NullSafeDistinct(x, k, false),
      IsNullExpr(x, false),
      IsNullExpr(l, false),
      NotExpr(AndExpr(Compare(CmpOp.Eq, x, k), IsNullExpr(g, true)))
    )
    val differ = Seq(
      x,
      l,
      sum(x),
      Compare(CmpOp.Lt, sum(x), k),
      Compare(CmpOp.Eq, l, l),
      // A value of any type may be compared as text
      Compare(CmpOp.Eq, x, Const("0.0", PType.AnyT)),
      Compare(CmpOp.Eq, x, l),
      IsNullExpr(sum(x), false),
      AndExpr(Compare(CmpOp.Eq, x, k), Compare(CmpOp.Eq, sum(x), k))
    )
    same.filterNot(EqualKeys.sameValue) shouldBe Nil
    differ.filter(EqualKeys.sameValue) shouldBe Nil
    EqualKeys.isKey(x) shouldBe true
    EqualKeys.isKey(sum(x)) shouldBe false
  }

  test("partitions of one row, by a unique key") {
    val o                = Optimization.CollapseWindowFrames
    def query(c: String) = s"select id, count(*) over (partition by ${c}) as n from dim"
    fires(o, query("ik")) shouldBe true
    fires(o, query("xk")) shouldBe false
  }

  test("strings read again by a unique key after a top-N") {
    val o                           = Optimization.LateColumns
    def query(k: String, u: String) =
      s"""select ${k}, nm, amt from sales join dim on ${u} = ${k}
         |order by amt desc, ${k} limit 1""".stripMargin
    fires(o, query("ik", "uid")) shouldBe true
    fires(o, query("xk", "xuid")) shouldBe false
  }

end EngineEqualKeysTest
