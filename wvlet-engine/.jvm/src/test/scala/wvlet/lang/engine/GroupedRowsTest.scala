/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package wvlet.lang.engine

import wvlet.uni.test.UniTest

/**
  * The rows of each group that a `group by` without a select returns, on the engine and as SQL on
  * DuckDB, against SQL written by hand. The order of the rows in a group is that of a sorted input,
  * and otherwise not specified, so those groups are compared as sorted text
  */
class GroupedRowsTest extends UniTest:
  private val defs =
    """val t(k, s, n) = [['a', 'x', 1], ['a', 'y', 2], ['b', null, 3], [null, 'z', 4]]
      |val u(k, w) = [['a', 10], ['b', 20]]
      |""".stripMargin

  private val cte =
    "with t(k, s, n) as (values ('a', 'x', 1), ('a', 'y', 2), ('b', null, 3), (null, 'z', 4)), " +
      "u(k, w) as (values ('a', 10), ('b', 20)) "

  /** Each row's text with its characters sorted, equal for groups that hold the same rows */
  private def unordered(rows: List[String]): List[String] = rows.map(_.sorted).sorted

  for (name, flow, sql) <- List(
      (
        "return the rows of each group, with a group for NULL keys",
        "from t\ngroup by k",
        "select k, list({k: k, s: s, n: n}) from t group by k"
      ),
      (
        "return the rows under a computed key",
        "from t\ngroup by n % 2 as odd",
        "select n % 2, list({k: k, s: s, n: n}) from t group by 1"
      ),
      (
        "return the rows of each grouping set of a rollup",
        "from t\ngroup by rollup(k, s)",
        "select k, s, list({k: k, s: s, n: n}) from t group by rollup(k, s)"
      ),
      (
        "return the rows of each grouping set of a cube",
        "from t\ngroup by cube(k, s)",
        "select k, s, list({k: k, s: s, n: n}) from t group by cube(k, s)"
      ),
      (
        "return a struct per input of a join that shares a column name, by a qualified key",
        "from t as a\njoin u as b on a.k = b.k\ngroup by a.k",
        "select a.k, list({a: {k: a.k, s: a.s, n: a.n}, b: {k: b.k, w: b.w}}) " +
          "from t as a join u as b on a.k = b.k group by a.k"
      ),
      (
        "return a struct of NULLs for an unmatched row of a left join",
        "from t as a\nleft join u as b on a.k = b.k\nwhere a.n > 2\ngroup by b.w",
        "select b.w, list({a: {k: a.k, s: a.s, n: a.n}, b: {k: b.k, w: b.w}}) " +
          "from t as a left join u as b on a.k = b.k where a.n > 2 group by b.w"
      ),
      (
        "name the input of a join that has no name",
        "from t as a\njoin { from t | select n * 5 as w } on a.n * 5 = w\ngroup by s",
        "select s, list({a: {k: k, s: s, n: n}, input2: {w: n * 5}}) from t group by s"
      ),
      (
        "keep the rows of the groups that a filter keeps",
        "from t\ngroup by k\nwhere _.count > 1",
        "select k, list({k: k, s: s, n: n}) from t group by k having count(*) > 1"
      ),
      (
        "group groups",
        "from t\ngroup by k, s\ngroup by k",
        "select k, list({k: k, s: s, _: r}) from " +
          "(select k, s, list({k: k, s: s, n: n}) as r from t group by k, s) group by k"
      ),
      (
        "count groups",
        "from t\ngroup by k\ncount",
        "select count(*) from (select distinct k from t)"
      ),
      (
        "aggregate groups",
        "from t\ngroup by k\nagg _.count as c, n.sum as total",
        "select k, count(*), sum(n) from t group by k"
      ),
      (
        "read a column that isn't a key as the list of its values in the group",
        "from t\ngroup by k\nselect k, n, s as names, n.sum as total",
        "select k, list(n), list(s), sum(n) from t group by k"
      ),
      (
        "read a qualified column of a join as a list",
        "from t as a\njoin u as b on a.k = b.k\ngroup by a.k\nselect a.k, a.n, b.w.max as w",
        "select a.k, list(a.n), max(b.w) from t as a join u as b on a.k = b.k group by a.k"
      ),
      (
        "read a key by its column or by the name that the select gives it",
        "from t\ngroup by total\nselect total = n, k",
        "select n, list(k) from t group by n"
      )
    )
  do
    test(name) {
      val expected = unordered(FlowRows.duckdb(cte + sql))
      unordered(FlowRows.engine(defs + flow)) shouldBe expected
      unordered(FlowRows.generated(defs + flow)) shouldBe expected
    }

  end for

  for (name, flow, sql) <- List(
      (
        "name the rows of each group in a select",
        "from t\ngroup by k\nselect k, _ as items, n.sum as total",
        "select k, list({k: k, s: s, n: n}), sum(n) from t group by k"
      ),
      (
        "name the rows of the groups that a filter keeps",
        "from t\ngroup by k\nwhere _.count > 1\nselect _ as items",
        "select list({k: k, s: s, n: n}) from t group by k having count(*) > 1"
      ),
      (
        "name the rows after ordering the groups",
        "from t\ngroup by k\norder by k\nlimit 2\nselect k, _ as items",
        "select k, list({k: k, s: s, n: n}) from t where k is not null group by k"
      ),
      (
        "name the rows of a join",
        "from t as a\njoin u as b on a.k = b.k\ngroup by a.k\nselect a.k, _ as items",
        "select a.k, list({a: {k: a.k, s: a.s, n: a.n}, b: {k: b.k, w: b.w}}) " +
          "from t as a join u as b on a.k = b.k group by a.k"
      ),
      (
        "name the rows, not the inner groups, of groups of groups",
        "from t\ngroup by k, s\ngroup by k\nselect k, _ as items",
        "select k, list({k: k, s: s, _: r}) from " +
          "(select k, s, list({k: k, s: s, n: n}) as r from t group by k, s) group by k"
      ),
      (
        "read the named rows in a later operator",
        "from t\ngroup by k\nselect k, _ as items\nselect items",
        "select list({k: k, s: s, n: n}) from t group by k"
      ),
      (
        "add the rows under a name",
        "from t\ngroup by k\nadd _ as items\nselect k, items",
        "select k, list({k: k, s: s, n: n}) from t group by k"
      )
    )
  do
    test(name) {
      val expected = unordered(FlowRows.duckdb(cte + sql))
      unordered(FlowRows.engine(defs + flow)) shouldBe expected
      unordered(FlowRows.generated(defs + flow)) shouldBe expected
    }

  end for

  private val row = "{k: k, s: s, n: n}"

  for (name, flow, sql) <- List(
      ("a bare group by", "order by n desc\ngroup by k", s"select k, list(${row} order by n desc)"),
      (
        "named rows and a column list",
        "order by n desc\ngroup by k\nselect k, _ as items, s",
        s"select k, list(${row} order by n desc), list(s order by n desc)"
      ),
      (
        "a column list",
        "order by s desc nulls first, n\ngroup by n % 2 as odd\nselect odd, n",
        "select n % 2, list(n order by s desc nulls first, n)"
      ),
      (
        "a sort below a filter",
        "order by n desc\nwhere n > 0\ngroup by k",
        s"select k, list(${row} order by n desc)"
      ),
      (
        "a sort by an expression and a position",
        "order by 0 - n, 1\ngroup by k",
        s"select k, list(${row} order by 0 - n)"
      ),
      (
        "a sort by a qualified column",
        "order by t.n desc\ngroup by k",
        s"select k, list(${row} order by n desc)"
      ),
      (
        "a sort below a limit",
        "order by t.n desc\nlimit 10\ngroup by k\nselect k, _ as items, n",
        s"select k, list(${row} order by n desc), list(n order by n desc)"
      )
    )
  do
    test(s"keep the order of the input in each group: ${name}") {
      val expected = FlowRows.duckdb(s"${cte}${sql} from t group by 1")
      FlowRows.engine(s"${defs}from t\n${flow}") shouldBe expected
      FlowRows.generated(s"${defs}from t\n${flow}") shouldBe expected
    }

  end for

  test("keep the order of a sorted join, with a struct per input") {
    val flow     = "from t as a\njoin u as b on a.k = b.k\norder by a.n desc\ngroup by b.k"
    val expected = FlowRows.duckdb(
      s"${cte}select b.k, list({a: {k: a.k, s: a.s, n: a.n}, b: {k: b.k, w: b.w}} " +
        "order by a.n desc) from t as a join u as b on a.k = b.k group by b.k"
    )
    FlowRows.engine(defs + flow) shouldBe expected
    FlowRows.generated(defs + flow) shouldBe expected
  }

  test("sort the groups of an inner grouping without sorting the rows of the outer one") {
    FlowRows.engine(s"${defs}from t\ngroup by k, s\norder by s\ngroup by k").size shouldBe 3
    // The engine doesn't sort a bare grouping by an aggregate
    FlowRows.generated(s"${defs}from t\ngroup by k, s\norder by _.count\ngroup by k").size shouldBe
      3
  }

  test("return the rows of a column without a name") {
    val flow = s"${defs}from { from t | select k, n + 1 }\ngroup by k"
    FlowRows.sql(flow) shouldContain "list(input1)"
    // The name of the column is each target's own
    FlowRows.engine(flow).size shouldBe 3
    FlowRows.generated(flow).size shouldBe 3
  }

  test("name the tables of a join by the names that the query reads them with") {
    val tables = "table orders = {\n  id: int\n  item: int\n}\ntable items = {\n  id: int\n}\n"
    val sql    = FlowRows.sql(
      s"${tables}from orders as o, items\nwhere o.item = items.id\ngroup by items.id"
    )
    sql.replaceAll("\\s+", " ") shouldContain
      "list( struct_pack( o => struct_pack(id => o.id, item => o.item), items => struct_pack(id => items.id) ) ) as _ from orders as o, items where"
  }

  for cond <- List("n > 1", "s = 'x'", "s in ('x', 'y')", "n between 1 and 2") do
    test(s"reject a filter that compares a column list with a value: ${cond}") {
      val e = intercept[Exception] {
        FlowRows.engine(s"${defs}from t\ngroup by k\nwhere ${cond}\nselect k")
      }
      e.getMessage shouldContain "aggregate it first"
    }

  test("filter groups by an aggregate or by a key") {
    FlowRows
      .engine(s"${defs}from t\ngroup by k\nwhere n.max > 2 and k = 'b'\nselect k")
      .size shouldBe 1
  }

  test("don't build the rows for an aggregation") {
    FlowRows.sql(s"${defs}from t\ngroup by k\nagg n.sum as total") shouldNotContain "list("
    FlowRows.sql(s"${defs}from t\ngroup by k\nselect k") shouldNotContain "list("
  }

end GroupedRowsTest
