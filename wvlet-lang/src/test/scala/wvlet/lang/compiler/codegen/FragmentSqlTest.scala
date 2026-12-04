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
package wvlet.lang.compiler.codegen

import wvlet.lang.api.Span
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.Catalog.TableName
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.parser.WvletParser
import wvlet.lang.model.DataType
import wvlet.lang.model.DataType.EmptyRelationType
import wvlet.lang.model.expr.Alias
import wvlet.lang.model.expr.And
import wvlet.lang.model.expr.Expression
import wvlet.lang.model.expr.Identifier
import wvlet.lang.model.expr.SingleColumn
import wvlet.lang.model.plan.Agg
import wvlet.lang.model.plan.Filter
import wvlet.lang.model.plan.GroupBy
import wvlet.lang.model.plan.Project
import wvlet.lang.model.plan.Query
import wvlet.lang.model.plan.Relation
import wvlet.lang.model.plan.TablePin
import wvlet.lang.model.plan.TableScan
import wvlet.uni.test.UniTest

/**
  * The SQL of a federated statement's remote parts, generated per connector dialect: a part may run
  * on a connector whose dialect differs from the one the statement was compiled for
  */
class FragmentSqlTest extends UniTest:

  private given Context = Context.NoContext

  private val dialects = List(DBType.DuckDB, DBType.Trino, DBType.Snowflake)

  private def fragment(wv: String): Relation =
    var r: Option[Relation] = None
    WvletParser(CompilationUnit.fromWvletString(wv))
      .parse()
      .traverseOnce { case q: Relation =>
        r = Some(q)
      }
    r.get

  test("should read a connector's table by its catalog, schema, and name in each dialect") {
    val scan = TableScan(
      TableName(Some("memory"), Some("main"), "orders"),
      EmptyRelationType,
      Nil,
      Span.NoSpan,
      connectorName = Some("east")
    )
    dialects.foreach { d =>
      val sql = GenSQL.generateFragmentSQL(scan, d)
      debug(s"${d}: ${sql}")
      sql shouldContain "select *"
      sql shouldContain "from memory.main.orders"
    }
  }

  test("should render literals of a part exactly in each dialect") {
    val q = fragment("""from orders
        |where price = 100.25 and id = 9007199254740993 and name = 'O''Brien'
        |  and note is null and paid = true""".stripMargin)
    dialects.foreach { d =>
      val sql = GenSQL.generateFragmentSQL(q, d)
      debug(s"${d}: ${sql}")
      sql shouldContain "100.25"
      sql shouldContain "9007199254740993"
      sql shouldContain "'O''Brien'"
      sql shouldContain "is null"
      sql shouldContain "true"
    }
  }

  test("should generate a pinned scan for its connector, not the statement's dialect") {
    val scan = TableScan(
      TableName(Some("iceberg"), Some("sales"), "orders"),
      EmptyRelationType,
      Nil,
      Span.NoSpan,
      connectorName = Some("td"),
      pin = Some(TablePin.AtVersion(120))
    )
    GenSQL.generateFragmentSQL(scan, DBType.Trino) shouldContain
      "from iceberg.sales.orders FOR VERSION AS OF 120"
    List(DBType.DuckDB, DBType.Snowflake).foreach { d =>
      val e = intercept[WvletLangException] {
        GenSQL.generateFragmentSQL(scan, d)
      }
      e.statusCode shouldBe StatusCode.NOT_IMPLEMENTED
    }
  }

  // One row of each type a part may compare: int, decimal, string, date, boolean, and double
  private val row =
    "from [[1, 2, 100.25, 'x', '2020-01-01'::date, true, 1.5::double]] as t(a, b, p, s, d, y, f)"

  private def typed(unit: CompilationUnit): (Relation, Context) =
    val result = Compiler(CompilerOptions(workEnv = WorkEnv("."))).compileSingleUnit(unit)
    var rel: Option[Relation] = None
    unit
      .resolvedPlan
      .traverseOnce { case q: Query =>
        rel = Some(q.body)
      }
    (rel.get, result.context)

  private def conjuncts(e: Expression): List[Expression] =
    e match
      case And(l, r, _) =>
        conjuncts(l) ++ conjuncts(r)
      case other =>
        List(other)

  // Inside an aggregation, a column reads as the array of its group's values: take its column type
  private def typer(input: Relation)(e: Expression): DataType =
    e match
      case i: Identifier =>
        input
          .relationType
          .fields
          .find(_.name.name == i.leafName)
          .map(_.dataType)
          .getOrElse(e.dataType)
      case _ =>
        e.dataType

  private def exprsOf(r: Relation): List[(Expression, Relation, Boolean)] =
    r match
      case f: Filter =>
        conjuncts(f.filterExpr).map(c => (c, f.child, false))
      case p: Project =>
        p.selectItems
          .collect {
            case c: SingleColumn =>
              c.expr
            case a: Alias =>
              a.expr
          }
          .map(e => (e, p.child, false))
      case a: Agg =>
        val input =
          a.child match
            case g: GroupBy =>
              g.child
            case c =>
              c
        a.aggExprs
          .collect {
            case c: SingleColumn =>
              c.expr
            case x: Alias =>
              x.expr
          }
          .map(e => (e, input, true))
      case other =>
        Nil

  private def portableIn(d: DBType, r: Relation): Boolean = exprsOf(r).forall { (e, input, agg) =>
    if agg then
      FragmentPortability.aggregate(d, e, typer(input))
    else
      FragmentPortability.expr(d, e, typer(input))
  }

  /** Check that `q` over the typed row is portable to `dialects` and renders as `expected` there */
  private def checkPortable(q: String, expected: List[String], to: List[DBType] = dialects): Unit =
    val (r, ctx) = typed(CompilationUnit.fromWvletString(s"${row}\n${q}"))
    (exprsOf(r).nonEmpty || r.isInstanceOf[wvlet.lang.model.plan.Limit]) shouldBe true
    dialects.foreach { d =>
      debug(s"${d}: ${q}")
      portableIn(d, r) shouldBe to.contains(d)
      if to.contains(d) then
        val generated = GenSQL.generateFragmentSQL(r, d)(using ctx).replaceAll("\\s+", " ")
        expected.foreach(x => generated shouldContain x)
    }

  test("should push comparisons of numbers, strings, dates, and booleans to each dialect") {
    checkPortable(
      "where a = 1 and b != 2 and a < 3 and b <= 4 and a > 5 and b >= 6",
      List("a = 1", "b != 2", "a < 3", "b <= 4", "a > 5", "b >= 6")
    )
    checkPortable(
      "where p = 100.25 and s = 'O''Brien' and y = true and d < '1995-03-15'::date",
      List("p = 100.25", "s = 'O''Brien'", "y = true", "d < cast('1995-03-15' as date)")
    )
  }

  test("should push and, or, not, and null checks to each dialect") {
    checkPortable("where (a = 1 or b = 2) and not (a = 3)", List("(a = 1 or b = 2)", "not (a = 3)"))
    checkPortable("where a is null and b is not null", List("a is null", "b is not null"))
  }

  test("should push literal in-lists, and not-in lists without NULL, to each dialect") {
    checkPortable(
      "where a in (1, 2, 3) and s not in ('x', 'y')",
      List("a in (1, 2, 3)", "s not in ('x', 'y')")
    )
    // x not in (.., NULL) is never true; dialects differ on how they get there
    checkPortable("where a not in (1, null)", Nil, to = Nil)
  }

  test("should push between to each dialect") {
    checkPortable("where a between 1 and 3", List("a between 1 and 3"))
  }

  test("should push like with a constant pattern without escapes to each dialect") {
    checkPortable("where s like 'a%' and s not like '%b'", List("s like 'a%'", "s not like '%b'"))
    checkPortable("where s like 'a\\%'", Nil, to = Nil)
  }

  test("should push + - * on ints and decimals to each dialect") {
    checkPortable("where a + 1 > b * 2 - 3 and p - 1 < 99", List("a + 1 > b * 2 - 3", "p - 1 < 99"))
    checkPortable("where a / 2 > 1", Nil, to = Nil)
  }

  test("should push string ordering only to byte-collation dialects") {
    checkPortable("where s < 'b'", List("s < 'b'"), to = List(DBType.DuckDB, DBType.Trino))
  }

  test("should keep float comparisons, numeric casts, and function calls on the engine") {
    checkPortable("where f > 1.0", Nil, to = Nil)
    checkPortable("where a::long > 1", Nil, to = Nil)
    checkPortable("where s.length > 1", Nil, to = Nil)
  }

  test("should push projections and limits to each dialect") {
    checkPortable("select a, b + 1 as b1", List("select a, b + 1 as b1"))
    checkPortable("limit 3", List("limit 3"))
  }

  test("should push count, sum, min, and max to each dialect, and avg nowhere") {
    checkPortable(
      "group by a agg p.sum as total, _.count as n, p.min as mn, d.max as mx, b.count_distinct as nd",
      List(
        "sum(p) as total",
        "count(*) as n",
        "min(p) as mn",
        "max(d) as mx",
        "count(distinct b) as nd",
        "group by a"
      )
    )
    checkPortable(
      "group by a agg s.max as mx",
      List("max(s) as mx"),
      to = List(DBType.DuckDB, DBType.Trino)
    )
    checkPortable("group by a agg p.avg as av", Nil, to = Nil)
    checkPortable("group by a agg f.sum as total", Nil, to = Nil)
  }

end FragmentSqlTest
