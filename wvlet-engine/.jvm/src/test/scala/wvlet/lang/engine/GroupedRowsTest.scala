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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.analyzer.GroupedRows
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.engine.generated.DuckDB
import wvlet.lang.model.plan.Relation
import wvlet.uni.test.UniTest

/**
  * The rows of each group that a `group by` without a select returns, on the engine and as SQL on
  * DuckDB, against SQL written by hand. The order of the rows in a group is that of a sorted input,
  * and otherwise not specified, so those are compared with the elements of their lists sorted
  */
class GroupedRowsTest extends UniTest:
  private val defs =
    """val t(k, s, n) = [['a', 'x', 1], ['a', 'y', 2], ['b', null, 3], [null, 'z', 4]]
      |val u(k, w) = [['a', 10], ['b', 20]]
      |""".stripMargin

  private val cte =
    "with t(k, s, n) as (values ('a', 'x', 1), ('a', 'y', 2), ('b', null, 3), (null, 'z', 4)), " +
      "u(k, w) as (values ('a', 10), ('b', 20)) "

  /**
    * The rows in order, each with the elements of its lists sorted: equal for groups that hold the
    * same rows. Columns and the fields of a row keep their places
    */
  private def unordered(rows: List[String]): List[String] = rows.map(sortedLists).sorted

  private def sortedLists(text: String): String =
    text.indexOf('[') match
      case -1 =>
        text
      case start =>
        // The elements up to the matching bracket, each with its own lists sorted
        val elements = List.newBuilder[String]
        var depth    = 0
        var from     = start + 1
        var i        = start
        var end      = -1
        while end < 0 do
          text.charAt(i) match
            case '[' | '{' =>
              depth += 1
            case ']' | '}' =>
              depth -= 1
              if depth == 0 then
                elements += text.substring(from, i)
                end = i
            case ',' if depth == 1 =>
              elements += text.substring(from, i)
              from = i + 1
            case _ =>
          i += 1
        elements
          .result()
          .map(e => sortedLists(e.trim))
          .sorted
          .mkString(
            s"${text.substring(0, start)}[",
            ", ",
            s"]${sortedLists(text.substring(end + 1))}"
          )

  test("tell apart columns and the fields of a group's rows, but not the order of its rows") {
    unordered(List("a,[{s: y, n: 2}, {s: x, n: 1}]", "2")) shouldBe
      unordered(List("2", "a,[{s: x, n: 1}, {s: y, n: 2}]"))
    unordered(List("a,[{l: [2, 1]}],3")) shouldBe unordered(List("a,[{l: [1, 2]}],3"))
    unordered(List("2,a,[1]")) shouldNotBe unordered(List("a,[1],2"))
    unordered(List("[{s: x, n: 1}, {s: y, n: 2}]")) shouldNotBe
      unordered(List("[{s: y, n: 1}, {s: x, n: 2}]"))
  }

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
        "read the rows of a group inside an expression",
        "from t\ngroup by k\nselect k, _.count + array_length(_) as c",
        "select k, count(*) + count(*) from t group by k"
      ),
      (
        "read a column list inside an expression",
        "from t\ngroup by k\nselect k, array_length(s) as c, n.sum + array_length(array_distinct(s)) as d",
        "select k, count(*), sum(n) + count(distinct s) from t group by k"
      ),
      (
        "read a column list under a lambda",
        "from t\ngroup by k\nselect k, array_transform(n, x -> x + 1) as p",
        "select k, list(n + 1) from t group by k"
      ),
      (
        "read a column list in a condition",
        "from t\ngroup by k\nselect k, (if _.count > 1 then s else null) as p",
        "select k, case when count(*) > 1 then list(s) end from t group by k"
      ),
      (
        "filter groups by an expression over their rows",
        "from t\ngroup by k\nwhere array_length(_) > 1\nselect k, array_length(n) as c",
        "select 'a', 2"
      ),
      (
        "add the size of each group",
        "from t\ngroup by k\nadd _.count as c, n.sum + 1 as total",
        "select k, list({k: k, s: s, n: n}), count(*), sum(n) + 1 from t group by k"
      ),
      (
        "add a column list",
        "from t\ngroup by k\nadd s as names",
        "select k, list({k: k, s: s, n: n}), list(s) from t group by k"
      ),
      (
        "add a value of each group to the left",
        "from t\ngroup by k\nadd to left _.count as c",
        "select count(*), k, list({k: k, s: s, n: n}) from t group by k"
      ),
      (
        "add a value of each group above a limit",
        "from t\ngroup by k\nlimit 9\nadd _.count as c",
        "select k, list({k: k, s: s, n: n}), count(*) from t group by k"
      ),
      (
        "aggregate the grouping sets of a rollup",
        "from t\ngroup by rollup(k, s)\nagg n.sum as total",
        "select k, s, sum(n) from t group by rollup(k, s)"
      ),
      (
        "aggregate the grouping sets of a cube",
        "from t\ngroup by cube(k, s)\nagg _.count as c",
        "select k, s, count(*) from t group by cube(k, s)"
      ),
      (
        "aggregate groups above a limit",
        "from t\ngroup by k\nlimit 9\nagg _.count as c, n.sum as total",
        "select k, count(*), sum(n) from t group by k"
      ),
      (
        "join groups by the name of the grouped table",
        "from t\ngroup by k\njoin u on t.k = u.k",
        "select g.k, r, u.k, w from (select k, list({k: k, s: s, n: n}) as r from t group by k) g join u on g.k = u.k"
      ),
      (
        "join aggregated groups by the name of the grouped table",
        "from t\ngroup by k\nagg n.sum as x\njoin u on t.k = u.k",
        "select g.k, x, u.k, w from (select k, sum(n) as x from t group by k) g join u on g.k = u.k"
      ),
      (
        "read a column list through an inlined cast",
        "from t\ngroup by k\nselect k, array_length(s).to_string as c",
        "select k, count(*)::varchar from t group by k"
      ),
      (
        "replace a key by an added column of its name",
        "from t\ngroup by k\nadd concat(k, '-', _.count) as k",
        "select concat(k, '-', count(*)), list({k: k, s: s, n: n}) from t group by k"
      ),
      (
        "replace a key by an added column of its name above a limit",
        "from t\ngroup by k\nlimit 9\nadd concat(k, '-', _.count) as k",
        "select concat(k, '-', count(*)), list({k: k, s: s, n: n}) from t group by k"
      ),
      (
        "tell apart a grouped table and the same table in a later join",
        "from t\ngroup by k\nleft join u on u.k = 'a'\nleft join t on t.k = u.k",
        "select g.k, r, u.k, w, t.k, t.s, t.n from (select k, list({k: k, s: s, n: n}) as r from t group by k) g left join u on u.k = 'a' left join t on t.k = u.k"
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
      ),
      (
        "read a qualified key and an aggregate above a limit",
        "from t as a\njoin u as b on a.k = b.k\ngroup by a.k\nlimit 10\nselect a.k, a.n.sum as total",
        "select a.k, sum(a.n) from t as a join u as b on a.k = b.k group by a.k"
      ),
      (
        "filter and sort by a qualified key above a limit",
        "from t as a\njoin u as b on a.k = b.k\ngroup by a.k\nlimit 10\nwhere a.k = 'a'\norder by a.k\nselect a.k, a.n.sum as total",
        "select 'a', 3"
      ),
      (
        "filter groups by an aggregate that follows the order of the input",
        "from t\norder by n desc\ngroup by k\nwhere s.first = 'y'\nselect k, s.last as l",
        "select 'a', 'x'"
      ),
      (
        "read the other table's column of the key's name as a list",
        "from t as a\nleft join u as b on a.k = b.k\ngroup by a.k\nselect a.k, b.k as bk",
        "select a.k, list(b.k) from t as a left join u as b on a.k = b.k group by a.k"
      ),
      (
        "read the other table's column of the key's name above a limit",
        "from t as a\nleft join u as b on a.k = b.k\ngroup by a.k\nlimit 10\nselect b.k as bk, a.n.sum as x",
        "select list(b.k), sum(a.n) from t as a left join u as b on a.k = b.k group by a.k"
      ),
      (
        "name a list as a key",
        "from t\ngroup by k\nselect s as k",
        "select list(s) from t group by k"
      ),
      (
        "read an ordered aggregate over a window without the order of the input",
        "from t\norder by n desc\ngroup by k\nselect k, k.last over (order by k) as l",
        "select k, k from t group by k"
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
      ),
      (
        "a select that drops the sort key",
        "order by n desc\nselect k, s\ngroup by k\nselect k, _ as items, s",
        "select k, list({k: k, s: s} order by n desc), list(s order by n desc)"
      ),
      (
        "a select that renames the sort key",
        "order by n desc\nselect k, n as m\ngroup by k",
        "select k, list({k: k, m: n} order by n desc)"
      ),
      (
        "a dropped expression",
        "order by 0 - n\nselect k, s\ngroup by k",
        "select k, list({k: k, s: s} order by n desc)"
      ),
      (
        "an added column",
        "order by n desc\nadd n + 1 as m\ngroup by k",
        "select k, list({k: k, s: s, n: n, m: n + 1} order by n desc)"
      ),
      (
        "an added column that replaces the sort key",
        "order by n desc\nadd 5 as n\ngroup by k",
        "select k, list({k: k, s: s, n: 5} order by n desc)"
      ),
      (
        "an excluded sort key",
        "order by n desc\nexclude n\ngroup by k",
        "select k, list({k: k, s: s} order by n desc)"
      ),
      (
        "a renamed sort key",
        "order by n desc\nrename n as m\ngroup by k",
        "select k, list({k: k, s: s, m: n} order by n desc)"
      ),
      (
        "several operators and a limit",
        "order by n desc\nexclude n\nrename s as r\nadd 1 as one\nlimit 10\ngroup by k",
        "select k, list({k: k, r: s, one: 1} order by n desc)"
      ),
      (
        "aggregates that depend on the order",
        "order by n desc\ngroup by k\nagg s.first as f, s.last as l, s.string_agg(',') as j, n.to_array as a",
        "select k, first(s order by n desc), last(s order by n desc), " +
          "string_agg(s, ',' order by n desc), list(n order by n desc)"
      ),
      (
        "such an aggregate after the sort key is dropped",
        "order by n desc\nexclude n\ngroup by k\nagg s.first as f",
        "select k, first(s order by n desc)"
      ),
      (
        "values read after a limit on the groups",
        "order by n desc\ngroup by k\nlimit 10\nselect k, _ as items, s, s.first as f",
        s"select k, list(${row} order by n desc), list(s order by n desc), first(s order by n desc)"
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

  private val aStruct = "a: {k: a.k, s: a.s, n: a.n}"
  private val bStruct = "b: {k: b.k, w: b.w}"

  for (name, flow, rows) <- List(
      ("limit", "limit 10\ngroup by a.k", s"{${aStruct}, ${bStruct}}"),
      (
        "a filter after a limit",
        "limit 10\nwhere a.n > 0\ngroup by a.k",
        s"{${aStruct}, ${bStruct}}"
      ),
      ("add", "add n + 1 as m\ngroup by a.k", s"{${aStruct}, ${bStruct}, m: a.n + 1}"),
      (
        "a replaced column",
        "add n + 1 as n\ngroup by a.k",
        s"{a: {k: a.k, s: a.s}, ${bStruct}, n: a.n + 1}"
      ),
      ("exclude", "exclude w\ngroup by a.k", s"{${aStruct}, b: {k: b.k}}"),
      ("rename", "rename a.n as m\ngroup by a.k", s"{a: {k: a.k, s: a.s, m: a.n}, ${bStruct}}"),
      (
        "exclude after a limit",
        "limit 10\nexclude s\ngroup by a.k",
        s"{a: {k: a.k, n: a.n}, ${bStruct}}"
      )
    )
  do
    test(s"keep the structs of a join, and the order of its rows, through ${name}") {
      for order <- List("", "order by a.n desc\n") do
        val flowText = s"${defs}from t as a\njoin u as b on a.k = b.k\n${order}${flow}"
        val expected = FlowRows.duckdb(
          s"${cte}select a.k, list(${rows} order by a.n desc) " +
            "from t as a join u as b on a.k = b.k group by a.k"
        )
        if order.isEmpty then
          unordered(FlowRows.engine(flowText)) shouldBe unordered(expected)
          unordered(FlowRows.generated(flowText)) shouldBe unordered(expected)
        else
          FlowRows.engine(flowText) shouldBe expected
          FlowRows.generated(flowText) shouldBe expected
    }

  end for

  for (name, select) <- List(
      ("a column of the field's name", "select k, f"),
      ("the struct left out", "exclude s"),
      ("the struct kept", "select k, s, f")
    )
  do
    test(s"keep the order by a field of a struct, with ${name}") {
      val flow =
        "from [['a', {f: 2}, 1], ['a', {f: 1}, 2]] as t(k, s, f)\norder by s.f\n" +
          s"${select}\ngroup by k\nagg f.to_array as fs\nselect fs"
      FlowRows.engine(flow) shouldBe FlowRows.engine("select [2, 1] as fs")
      FlowRows.generated(flow) shouldBe FlowRows.engine("select [2, 1] as fs")
    }

  test("keep the structs of a join whose input has the name of a column") {
    val flow =
      s"${defs}from t as k\njoin u as b on k.k = b.k\norder by k.n desc\nexclude n\ngroup by w"
    val expected = FlowRows.duckdb(
      s"${cte}select b.w, list({k: {k: a.k, s: a.s}, ${bStruct}} order by a.n desc) " +
        "from t as a join u as b on a.k = b.k group by b.w"
    )
    FlowRows.engine(flow) shouldBe expected
    FlowRows.generated(flow) shouldBe expected
  }

  test("reject a column that has the name of a join input, unless the rows are not read") {
    val flow = s"${defs}from t as a\njoin u as b on a.k = b.k\nadd 1 as b\ngroup by s"
    for run <- List[String => List[String]](FlowRows.engine(_), FlowRows.generated(_)) do
      intercept[Exception](run(flow)).getMessage shouldContain "two fields named b"
      run(s"${flow}\nagg n.sum as total").size shouldBe 3
  }

  for key <- List("k as _", "_") do
    test(s"reject a key named _: ${key}") {
      intercept[Exception] {
        FlowRows.sql(s"${defs}from t\ngroup by k\ngroup by ${key}")
      }.getMessage shouldContain "can't have the name _"
    }

  for (name, flow, sql) <- List(
      ("a star", "group by k\nselect *", s"select k, list(${row}) from t group by k"),
      (
        "a star after a sort",
        "group by k\norder by k\nselect *, _.count as c",
        s"select k, list(${row}), count(*) from t group by k"
      ),
      (
        "an aggregate in a sort and a filter after a limit",
        "group by k\nlimit 10\nwhere n.sum > 2\norder by n.sum desc, k\nselect k, n.sum as x",
        "select k, sum(n) from t group by k having sum(n) > 2"
      )
    )
  do
    test(s"read the groups through later operators: ${name}") {
      val expected = unordered(FlowRows.duckdb(cte + sql))
      unordered(FlowRows.engine(s"${defs}from t\n${flow}")) shouldBe expected
      unordered(FlowRows.generated(s"${defs}from t\n${flow}")) shouldBe expected
    }

  end for

  private def sqlFor(dbType: DBType, flow: String): String = FlowRows
    .compiled(CompilationUnit.fromWvletString(defs + flow), dbType)((u, c) =>
      GenSQL.generateSQL(u)(using c)
    )
    .replaceAll("\\s+", " ")

  private val withoutRows = List(DBType.Snowflake, DBType.Hive, DBType.BigQuery)

  for dbType <- withoutRows do
    for flow <- List(
        "from t\ngroup by k",
        "from t\ngroup by k\nselect k, n",
        "from t\ngroup by k\nselect k, _ as items",
        "from t\ngroup by k\norder by k\nlimit 3",
        "from t\ngroup by k\nlimit 3\nselect k, n",
        "from t\ngroup by k\nselect *"
      )
    do
      test(s"reject reading the rows of a group on ${dbType}: ${flow.replace("\n", " | ")}") {
        val e = intercept[WvletLangException](sqlFor(dbType, flow))
        e.statusCode shouldBe StatusCode.NOT_IMPLEMENTED
        e.getMessage shouldContain "add agg after the group by"
      }

    for flow <- List(
        "from t\ngroup by k\nselect k",
        "from t\ngroup by k\ncount",
        "from t\ngroup by k\norder by k\nlimit 3\nselect k",
        "from t\ngroup by k\nwhere _.count > 1\norder by k\nlimit 3\ncount",
        "from t\ngroup by k\nagg _.count as c, n.sum as total",
        "from t\ngroup by k\nlimit 3\nselect k, n.sum as total"
      )
    do
      test(s"compile what reads no rows of a group on ${dbType}: ${flow.replace("\n", " | ")}") {
        sqlFor(dbType, flow) shouldContain "group by"
      }
  end for

  test("return the rows of each group on Trino as rows with named fields") {
    sqlFor(DBType.Trino, "from t\norder by n desc\ngroup by k") shouldContain
      """array_agg(row(k as "k", s as "s", n as "n") order by n desc) as "_""""
    sqlFor(DBType.Trino, "from t\ngroup by k\nselect k, n") shouldContain "array_agg(n) as n"
  }

  test("sort the input of an aggregation without a group by inside the calls") {
    sqlFor(DBType.Trino, "from t\norder by n desc\nagg s.first as f") shouldContain
      "element_at(array_agg(s order by n desc), 1)"
  }

  test("sort the groups of an inner grouping without sorting the rows of the outer one") {
    val expected = unordered(
      FlowRows.duckdb(
        cte + "select k, list({k: k, s: s, _: r}) from " +
          "(select k, s, list({k: k, s: s, n: n}) as r from t group by k, s) group by k"
      )
    )
    unordered(FlowRows.engine(s"${defs}from t\ngroup by k, s\norder by s\ngroup by k")) shouldBe
      expected
    // The engine doesn't sort a bare grouping by an aggregate
    unordered(
      FlowRows.generated(s"${defs}from t\ngroup by k, s\norder by _.count\ngroup by k")
    ) shouldBe expected
  }

  test("return the rows of a column without a name") {
    val flow = s"${defs}from { from t | select k, n + 1 }\ngroup by k"
    FlowRows.sql(flow) shouldContain "list(input1)"
    // The name of the column is each target's own, and rows are printed with their fields by name
    def unnamed(rows: List[String]): List[String] = unordered(
      rows.map { r =>
        "\\{([^{}]*)\\}"
          .r
          .replaceAllIn(
            r.replaceAll("'[^']*'=", ""),
            m => m.group(1).split(", ").sorted.mkString("{", ", ", "}")
          )
      }
    )
    val expected = unnamed(
      FlowRows.duckdb(s"${cte}select k, list({k: k, v: n + 1}) from t group by k")
    )
    unnamed(FlowRows.engine(flow)) shouldBe expected
    unnamed(FlowRows.generated(flow)) shouldBe expected
  }

  test("name the tables of a join by the names that the query reads them with") {
    val tables = "table orders = {\n  id: int\n  item: int\n}\ntable items = {\n  id: int\n}\n"
    val sql    = FlowRows.sql(
      s"${tables}from orders as o, items\nwhere o.item = items.id\ngroup by items.id"
    )
    sql.replaceAll("\\s+", " ") shouldContain
      "list( struct_pack( o => struct_pack(id => o.id, item => o.item), items => struct_pack(id => items.id) ) ) as \"_\" from orders as o, items where"
  }

  for cond <- List("n > 1", "s = 'x'", "s in ('x', 'y')", "n between 1 and 2") do
    test(s"reject a filter that compares a column list with a value: ${cond}") {
      val e = intercept[Exception] {
        FlowRows.engine(s"${defs}from t\ngroup by k\nwhere ${cond}\nselect k")
      }
      e.getMessage shouldContain "aggregate it first"
    }

  test("filter groups by an aggregate or by a key") {
    FlowRows.engine(s"${defs}from t\ngroup by k\nwhere n.max > 2 and k = 'b'\nselect k") shouldBe
      FlowRows.duckdb("select 'b'")
  }

  test("don't build the rows for an aggregation") {
    FlowRows.sql(s"${defs}from t\ngroup by k\nagg n.sum as total") shouldNotContain "list("
    FlowRows.sql(s"${defs}from t\ngroup by k\nselect k") shouldNotContain "list("
  }

  test("keep the order through a select with a star") {
    val flow =
      s"${defs}from t\norder by n desc\nselect k, s\nselect *, 1 as one\ngroup by k\nwhere k = 'a'"
    val rows = FlowRows.duckdb(
      s"${cte}select k, list({k: k, s: s, one: 1} order by n desc) from t where k = 'a' group by k"
    )
    FlowRows.engine(flow) shouldBe rows
    FlowRows.generated(flow) shouldBe rows
  }

  test("sort within the group on Snowflake") {
    val sql = sqlFor(
      DBType.Snowflake,
      "from t\norder by n\ngroup by k\nagg array_agg(s) as a, string_agg(s, ',') as b"
    )
    sql shouldContain "array_agg(s) within group (order by n)"
    sql shouldContain "string_agg(s, ',') within group (order by n)"
  }

  test("read first and last of a table without a known schema as its columns") {
    val sql = FlowRows.sql("from people as p\nselect p.first, p.last")
    sql shouldNotContain "first("
    sql shouldNotContain "last("
  }

  for (op, columns) <- List(
      ""                  -> "a.k, b.k, list({a: {k: a.k, s: a.s, n: a.n}, b: {k: b.k, w: b.w}})",
      "select *"          -> "a.k, b.k, list({a: {k: a.k, s: a.s, n: a.n}, b: {k: b.k, w: b.w}})",
      "limit 9\nselect *" -> "a.k, b.k, list({a: {k: a.k, s: a.s, n: a.n}, b: {k: b.k, w: b.w}})",
      "limit 9\nselect a.k, b.k"                             -> "a.k, b.k",
      "limit 9\nselect b.k, a.n.sum as x"                    -> "b.k, sum(a.n)",
      "order by b.k\nselect a.k, b.k"                        -> "a.k, b.k",
      "limit 9\nwhere b.k is null\nselect a.k, a.n.sum as x" -> ""
    )
  do
    test(s"tell apart two keys of the same name: ${op.replace("\n", " | ")}") {
      val flow =
        s"""${defs}from t as a
           |left join { from u | where w = 10 } as b on a.k = b.k
           |where a.k is not null
           |group by a.k, b.k
           |${op}""".stripMargin
      val expected =
        if columns.isEmpty then
          FlowRows.duckdb("select 'b', 3")
        else
          FlowRows.duckdb(
            s"${cte}select ${columns} from t as a left join (select * from u where w = 10) as b " +
              "on a.k = b.k where a.k is not null group by a.k, b.k"
          )
      unordered(FlowRows.engine(flow)) shouldBe unordered(expected)
      unordered(FlowRows.generated(flow)) shouldBe unordered(expected)
    }

  /** The names of the columns that `flow` returns, and its rows without the grouped ones */
  private def columnsOf(
      flow: String,
      dbType: DBType,
      isPreview: Boolean
  ): (List[String], List[List[String]]) =
    FlowRows.compiled(CompilationUnit.fromWvletString(flow), dbType) { (unit, context) =>
      given Context = context
      val written   = EngineTPCHBench.queryOf(unit).get
      val query     =
        if isPreview then
          GroupedRows.preview(written).asInstanceOf[Relation]
        else
          written
      val (names, rows) =
        if dbType == DBType.Wvlet then
          val result = WvletEngine().execute(GenSQL.expand(query, context))
          (
            result.schema.fields.map(_.name).toList,
            result.rows.map(r => r.indices.map(i => String.valueOf(r(i))).toList).toList
          )
        else
          val conn = DuckDB.connect()
          try
            val rs = conn
              .createStatement()
              .executeQuery(GenSQL.generateSQLFromRelation(query, addHeader = false).sql)
            val indexes = (1 to rs.getMetaData.getColumnCount).toList
            val rows    = List.newBuilder[List[String]]
            while rs.next() do
              rows += indexes.map(rs.getString(_))
            (indexes.map(rs.getMetaData.getColumnLabel(_)), rows.result())
          finally
            conn.close()
      val shown = names.indices.filter(names(_) != GroupedRows.ColumnName).toList
      (names, rows.map(r => shown.map(r(_))))
    }

  private val oneRow     = "from [[1, 10]] as a(id, k)\n"
  private val joinedRows = s"${oneRow}join [[7, 20]] as b(id, v) on a.id < b.id\n"

  for (flow, names, row) <- List(
      (s"${oneRow}group by a.id", "id, _", "1"),
      (s"${oneRow}group by a.id as x\nexclude id", "x, _", "1"),
      (s"${joinedRows}group by a.id", "id, _", "1"),
      (s"${joinedRows}group by b.id", "id, _", "7"),
      (s"${joinedRows}group by a.id, b.id", "id, id, _", "1, 7"),
      (s"${joinedRows}group by b.id, a.id", "id, id, _", "7, 1"),
      (s"${joinedRows}group by a.id, b.id as y", "id, y, _", "1, 7"),
      (s"${joinedRows}group by a.id, b.id\nselect a.id, b.id", "id, id", "1, 7"),
      (s"${joinedRows}group by a.id, b.id, v\nexclude id", "v, _", "20"),
      (s"${joinedRows}group by a.id, b.id, v\nlimit 5\nexclude id", "v, _", "20"),
      (s"${joinedRows}group by a.id, b.id, v\nlimit 5\nrename v as z", "id, id, z, _", "1, 7, 20"),
      (s"${joinedRows}group by a.id, b.id, v\norder by b.id\nshift v", "v, id, id, _", "20, 1, 7"),
      (s"${joinedRows}group by a.id, v\nrename a.id as z", "z, v, _", "1, 20"),
      (s"${oneRow}group by a.id, a.k\norder by a.k\nexclude k", "id, _", "1"),
      (s"${oneRow}group by a.id + 1 as x, k\nlimit 5\nexclude k", "x, _", "2")
    )
  do
    test(s"name qualified keys by their columns: ${flow.replace("\n", " | ")}") {
      for dbType <- List(DBType.Wvlet, DBType.DuckDB) do
        columnsOf(flow, dbType, isPreview = false) shouldBe
          (names.split(", ").toList, List(row.split(", ").toList))
    }

  private val aggregated = s"${joinedRows}group by a.id, b.id\nagg _.count as c"

  for (flow, names, row) <- List(
      (aggregated, "id, id, c", "1, 7, 1"),
      (s"${joinedRows}group by b.id, a.id\nagg _.count as c", "id, id, c", "7, 1, 1"),
      (s"${joinedRows}group by a.id, b.id\nselect _1, _2, _.count as c", "id, id, c", "1, 7, 1"),
      (s"${joinedRows}group by a.id as id, b.id\nagg _.count as c", "id, id, c", "1, 7, 1"),
      (s"${joinedRows}group by a.id, b.id\nagg a.id + b.id as s", "id, id, s", "1, 7, 8"),
      (s"${joinedRows}group by a.id\nagg _.count as c", "id, c", "1, 1"),
      (s"${joinedRows}group by a.id, v\nagg _.count as c", "id, v, c", "1, 20, 1"),
      (s"${joinedRows}group by a.id, b.id as y\nagg _.count as c", "id, y, c", "1, 7, 1"),
      (
        s"${joinedRows}group by a.id as a_id, b.id as b_id\nagg _.count as c\nselect b_id, c",
        "b_id, c",
        "7, 1"
      ),
      (s"${aggregated}\nexclude id", "c", "1"),
      (s"${aggregated}\norder by b.id", "id, id, c", "1, 7, 1"),
      (s"${aggregated}\nselect c", "c", "1"),
      (s"from {\n${aggregated}\n} as g(x, y, c)\nselect x, y", "x, y", "1, 7"),
      (
        s"${aggregated}\nadd array_transform([1], id -> id + 1)[1] as z\nselect c, z",
        "c, z",
        "1, 2"
      ),
      (
        "from [[{x: 1}, {x: 2}]] as t(p, q)\ngroup by p.x, q.x\nagg _.count as c",
        "x, x, c",
        "1, 2, 1"
      )
    )
  do
    test(s"name qualified keys before an agg by their columns: ${flow.replace("\n", " | ")}") {
      for dbType <- List(DBType.Wvlet, DBType.DuckDB) do
        columnsOf(flow, dbType, isPreview = false) shouldBe
          (names.split(", ").toList, List(row.split(", ").toList))
    }

  end for

  for flow <- List(
      s"${aggregated}\nselect id",
      s"${aggregated}\nselect ID as x",
      s"${aggregated}\nwhere id = 1",
      s"${aggregated}\norder by id",
      s"${aggregated}\nadd id + 1 as x",
      s"${aggregated}\nadd c + 1 as d\nlimit 5\nselect id",
      s"${aggregated}\nselect *\nselect id",
      s"${aggregated}\ngroup by id\nselect id, _.count as d",
      s"${aggregated}\ngroup by c\nagg id.max as m",
      s"${aggregated}\npivot on id\nagg c.sum",
      s"${aggregated}\njoin [[7, 5]] as d(id, w) on id",
      s"${aggregated}\njoin [[7, 5]] as d(z, w) on c < d.z\nselect id",
      s"${aggregated}\nconcat { from [['x', 3, 4]] as z(x, y, w) }\nselect id",
      s"${aggregated}\nselect c, (from [[1]] as t(q) where q = id select q) as z",
      s"from {\n${aggregated}\n}\nselect id",
      s"from {\n${aggregated}\n} as g\nselect g.id",
      s"with g as {\n${aggregated}\n}\nfrom g\nselect id",
      s"model m = {\n${aggregated}\n}\nfrom m\nselect id",
      s"${joinedRows.replace("join", "full join")}group by a.id, b.id\nagg _.count as c\nselect id"
    )
  do
    test(s"reject the name of two keys of an agg: ${flow.replace("\n", " | ")}") {
      for dbType <- List(DBType.Wvlet, DBType.DuckDB, DBType.Trino) do
        val e = intercept[WvletLangException](columnsOf(flow, dbType, isPreview = false))
        e.getMessage shouldContain
          "Ambiguous column reference: id. Name the grouping keys: group by a.id as a_id, b.id as b_id"
    }

  // The first key is NULL in an unmatched row, or the condition doesn't equate the two keys
  for flow <- List(
      s"${oneRow}left join [[2, 20]] as b(id, v) on a.id = b.id\ngroup by b.id, a.id",
      s"${joinedRows}left join [[10, 0]] as c(x, y) on a.id = b.id and c.x = a.k\ngroup by a.id, b.id"
    )
  do
    test(
      s"reject the name of keys that a left join doesn't make equal: ${flow.replace("\n", " | ")}"
    ) {
      for dbType <- List(DBType.Wvlet, DBType.DuckDB) do
        intercept[WvletLangException](
          columnsOf(s"${flow}\nagg _.count as c\nselect id", dbType, isPreview = false)
        ).getMessage shouldContain "Ambiguous column reference: id"
    }

  test("reject a field and a method of the name of two keys") {
    val structs = "from [[{x: 1}, 1]] as a(id, k)\njoin [[{x: 2}, 1]] as b(id, v) on a.k = b.v\n"
    for read <- List("id.x", "id.to_string") do
      intercept[WvletLangException](
        columnsOf(
          s"${structs}group by a.id, b.id\nagg _.count as c\nselect ${read} as r",
          DBType.DuckDB,
          isPreview = false
        )
      ).getMessage shouldContain "Ambiguous column reference: id"
  }

  test("check the names of keys once for each query of a chain of self-joins") {
    val chain = (1 to 40)
      .map(i =>
        s"t${i} as {\nfrom t${i - 1} as a\njoin t${i - 1} as b on a.k = b.k\nselect a.k as k\n}"
      )
      .mkString("with t0 as {\nfrom [[1]] as t(k)\n}\nwith ", "\nwith ", "\nfrom t40\nselect k")
    FlowRows.sql(chain) shouldContain "t40"
  }

  for (op, error) <- List(
      "rename b.id as z" -> "Column not found: b.id",
      "rename id as z"   -> "Ambiguous column reference: id",
      "shift id"         -> "Ambiguous column reference: id",
      "select `a.id`"    -> "a.id"
    )
  do
    test(s"reject a name that isn't one key of an agg: ${op}") {
      for dbType <- List(DBType.Wvlet, DBType.DuckDB) do
        intercept[Exception](columnsOf(s"${aggregated}\n${op}", dbType, isPreview = false))
          .getMessage shouldContain error
    }

  for (join, keys) <- List(
      "join [[1, 20]] as b(id, v) on a.id = b.id"           -> "a.id, b.id",
      "left join [[1, 20]] as b(id, v) on a.id = b.id"      -> "a.id, b.id",
      "join [[1, 20]] as b(id, v) on id"                    -> "a.id, b.id",
      "join [[1, 20]] as b(id, v) on a.id = b.id and v > k" -> "a.id, a.id",
      "join [[1, 20]] as b(id, v) on id"                    -> "id, b.id",
      "join [[1, 20]] as b(id, v) on id"                    -> "id, id"
    )
  do
    test(s"read keys that are one column by their name: ${join} | group by ${keys}") {
      val flow = s"${oneRow}${join}\ngroup by ${keys}\nagg _.count as c\nselect id"
      for dbType <- List(DBType.Wvlet, DBType.DuckDB) do
        columnsOf(flow, dbType, isPreview = false) shouldBe (List("id"), List(List("1")))
    }

  for (flow, names, row) <- List(
      (s"${oneRow}group by a.id", "id, arbitrary(id), arbitrary(k)", "1, 1, 10"),
      (
        s"${joinedRows}group by a.id, b.id",
        "id, id, arbitrary(a.id), arbitrary(k), arbitrary(b.id), arbitrary(v)",
        "1, 7, 1, 10, 7, 20"
      )
    )
  do
    test(s"show samples next to qualified keys: ${flow.replace("\n", " | ")}") {
      for dbType <- List(DBType.Wvlet, DBType.DuckDB) do
        columnsOf(flow, dbType, isPreview = true) shouldBe
          (names.split(", ").toList, List(row.split(", ").toList))
    }

  // The keys k = 1 and n = 10, each of one group
  private val twoColumns = "from [[1, 10]] as t(k, n)\n"

  for (flow, names, row) <- List(
      ("group by k as x\nlimit 5\nrename x as y", "y, _", "1"),
      ("group by k as x, n\nlimit 5\nexclude n", "x, _", "1"),
      ("group by k as x, n\nlimit 5\nshift n", "n, x, _", "10, 1"),
      ("group by k + 1 as k, k as orig, n\nlimit 5\nexclude n", "k, orig, _", "2, 1"),
      ("group by k as n, n as k\nlimit 5\nshift k", "k, n, _", "10, 1"),
      ("group by k as x, n\norder by x\nexclude n", "x, _", "1"),
      ("group by k as x, n\nlimit 5\nwhere x = 1\norder by x\nexclude x", "n, _", "10"),
      ("group by k, n\nlimit 5\nexclude n, `_`", "k", "1")
    )
  do
    test(s"edit the columns of limited groups by their new names: ${flow.replace("\n", " | ")}") {
      for dbType <- List(DBType.Wvlet, DBType.DuckDB) do
        columnsOf(s"${twoColumns}${flow}", dbType, isPreview = false) shouldBe
          (names.split(", ").toList, List(row.split(", ").toList))
    }

  for op <- List("rename id as z", "limit 5\nrename id as z", "limit 5\nshift id") do
    test(s"reject the name of two keys: ${op.replace("\n", " | ")}") {
      val flow = s"${joinedRows}group by a.id, b.id\n${op}"
      for dbType <- List(DBType.Wvlet, DBType.DuckDB) do
        intercept[WvletLangException](columnsOf(flow, dbType, isPreview = false))
          .getMessage shouldContain "Ambiguous column reference: id"
    }

  test("exclude a key after a limit on Trino without reading the rows in the SELECT of the keys") {
    val sql = sqlFor(DBType.Trino, "from t\ngroup by k, s\nlimit 5\nexclude s")
    sql shouldContain
      """select k, __wv_value1 as "_" from ( select k, s, array_agg(row(k as "k", s as "s", n as "n")) as __wv_value1 from"""
  }

  for q <- List(
      "select * from t group by s, k, n",
      "select distinct * from t group by s, k, n",
      "select *, count(*) as c from t group by s, k, n",
      "select k, first(s) as f from (select * from t order by n desc) group by k"
    )
  do
    test(s"read a group by of SQL as SQL does: ${q}") {
      val sql      = cte + q
      val expected = FlowRows.duckdb(sql).sorted
      FlowRows.engineSql(sql).sorted shouldBe expected
      FlowRows.duckdb(FlowRows.sqlFromSql(sql)).sorted shouldBe expected
    }

  test("don't read a column of a SQL query that isn't a key as a list") {
    val sql = s"${cte}select k, s from t group by k"
    FlowRows.sqlFromSql(sql) shouldNotContain "list("
    intercept[WvletLangException](FlowRows.engineSql(sql)).getMessage shouldContain
      "must appear in the GROUP BY clause"
  }

  for (key, sqlKey) <- List(
      "_.count desc"         -> "count(*) desc",
      "n.max"                -> "max(n)",
      "t.k"                  -> "t.k",
      "array_length(n) desc" -> "count(*) desc",
      "array_length(_) desc" -> "count(*) desc",
      "n desc"               -> "list(n) desc"
    )
  do
    test(s"sort groups by a value of the group: ${key}") {
      // One row per group, so that the order of the rows doesn't matter
      val flow     = s"${defs}from t\nwhere s is not null\ngroup by k\norder by ${key}, k\nselect k"
      val expected = FlowRows.duckdb(
        s"${cte}select k from t where s is not null group by k order by ${sqlKey}, k"
      )
      FlowRows.engine(flow) shouldBe expected
      FlowRows.generated(flow) shouldBe expected
      val bare = FlowRows.engine(flow.stripSuffix("\nselect k"))
      bare.size shouldBe expected.size
      bare.zip(expected).forall((r, k) => r.startsWith(k)) shouldBe true
    }

  test("sort groups with an added column by a value of the group") {
    val flow =
      s"${defs}from t\ngroup by k\nwhere n.sum != 4\nadd array_length(s) as c\norder by n.min desc"
    val expected = FlowRows.duckdb(
      s"${cte}select k, list({k: k, s: s, n: n}), count(*) from t group by k having sum(n) <> 4 order by min(n) desc"
    )
    unordered(FlowRows.engine(flow)) shouldBe unordered(expected)
    unordered(FlowRows.generated(flow)) shouldBe unordered(expected)
  }

  test("leave the column of a function that may be an aggregate of the target") {
    val sql = FlowRows.sql(
      s"${defs}from t\ngroup by k\nagg st_union_agg(n) as x, coalesce(st_union_agg(n), 0) as y"
    )
    sql shouldContain "st_union_agg(n) as x"
    sql shouldContain "coalesce(st_union_agg(n), 0) as y"
    sql shouldNotContain "list("
  }

  test("run the SQL of grouped rows on the engine") {
    val flow = s"${defs}from t\ngroup by k"
    unordered(FlowRows.engineSql(FlowRows.sql(flow))) shouldBe unordered(FlowRows.engine(flow))
  }

end GroupedRowsTest
