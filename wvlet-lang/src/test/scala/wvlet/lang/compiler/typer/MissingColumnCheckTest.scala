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
package wvlet.lang.compiler.typer

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.CompiledText
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.uni.test.UniTest

/** Reports a column that the input of an operator is known not to have */
class MissingColumnCheckTest extends UniTest:

  private val nation =
    """table nation = {
      |  n_name: string
      |  n_code: int
      |}
      |""".stripMargin

  private val values = "from [[1, 'x']] as t(id, name)\n"

  private def compile(
      wv: String,
      strict: Boolean = true,
      dbType: DBType = DBType.DuckDB,
      others: List[String] = Nil
  ): Unit =
    val compiler = Compiler(
      CompilerOptions(workEnv = WorkEnv("spec/empty"), dbType = dbType).withFailOnTypeErrors(strict)
    )
    compiler
      .compileMultipleUnits(
        others.map(CompilationUnit.fromWvletString(_)),
        CompilationUnit.fromWvletString(wv)
      )
      .reportAllErrors

  private def failure(wv: String, others: List[String] = Nil): WvletLangException =
    val errors = List(DBType.DuckDB, DBType.Wvlet).map { t =>
      intercept[WvletLangException](compile(wv, dbType = t, others = others))
    }
    // The generated names of the sources differ
    errors.map(_.getMessage.replaceAll("[0-9a-z]{26}", "q")).distinct.size shouldBe 1
    errors.head

  private def missing(wv: String, message: String, line: Int, column: Int): Unit =
    val e = failure(wv)
    e.statusCode shouldBe StatusCode.COLUMN_NOT_FOUND
    e.getMessage shouldContain message
    (e.sourceLocation.position.line, e.sourceLocation.position.column) shouldBe (line, column)

  test("report names of exclude, rename, and shift that aren't columns") {
    missing(s"${values}exclude name, nope", "nope", 2, 15)
    missing(s"${values}rename nope as x", "nope", 2, 8)
    missing(s"${values}shift nope", "nope", 2, 7)
    missing(s"${values}shift to right nope", "nope", 2, 16)
    // After an earlier operator took the column away
    missing(s"${values}exclude name\nexclude name", "name", 3, 9)
    missing(s"${values}rename name as n\nshift name", "name", 3, 7)
    for op <- List("exclude ID", "rename Name as n, id as name", "shift name, id", "shift t.name")
    do
      compile(s"${values}${op}")
    val join = "from [[1, 10]] as a(id, k) join [[7, 20]] as b(id, v) on a.id < b.id\n"
    for op <- List("exclude id", "rename a.id as x", "shift b.id", "exclude k\nshift v") do
      compile(s"${join}${op}")
    // Every column of a shared name goes
    compile(s"${join}group by a.id, b.id\nagg _.count as c\nexclude id")
    // The other side of a join has the column
    missing(
      "from [[1, 10]] as a(id, k)\njoin {\n  from [[1, 20]] as b(id, v)\n  exclude k\n} on a.id = b.id",
      "k",
      4,
      11
    )
    // Of unknown columns, and a warning without --strict
    compile("from unknown_table\nexclude nope\nrename nope2 as x\nshift nope3")
    compile(s"${values}exclude nope\nrename nope as x\nshift nope", strict = false)
  }

  test("report a set operation over different numbers of columns, also without --strict") {
    for op <- List("concat", "intersect all", "except all") do
      val e = intercept[WvletLangException](
        compile(s"${values}${op} {\n  from [[2]] as u(id)\n}", strict = false)
      )
      e.statusCode shouldBe StatusCode.TYPE_ERROR
      e.getMessage shouldContain
        s"${op} needs the same number of columns on both sides, but got 2 and 1"
  }

  test("count the columns of select, agg, and nested set operations") {
    val one = "from [[2]] as u(a)"
    List(
      s"${values}select *, id + 1 as c\nwhere id > 0\norder by id\nconcat { ${one} }",
      s"${values}group by id\nagg _.count as c, name.max as m\nconcat { ${one} }",
      s"${values}concat { ${values} }\nconcat { ${one} }"
    ).foreach { wv =>
      try
        compile(wv, strict = false)
        fail(s"Compiled without an error: ${wv}")
      catch
        case e: WvletLangException =>
          e.statusCode shouldBe StatusCode.TYPE_ERROR
    }
  }

  test("accept set operations of equal or unknown numbers of columns") {
    List(
      s"${values}concat { from [[2, 'y']] as u(a, b) }",
      s"${values}concat { from unknown_table }",
      s"${values}concat { from sql\"select 1, 'z'\" }",
      s"${values}select * concat { from [[2, 'y']] as u(a, b) select *, 1 as c | exclude c }",
      s"${values}group by id | agg _.count as c\nconcat { from [[2, 3]] as u(a, b) }",
      s"${values}group by id\nconcat { from [[2, 'y']] as u(id, name) | group by id }",
      s"${values}join { from [[1, 2]] as u(id, v) } on id\nconcat { from [[1, 'x', 3]] as w(a, b, c) }",
      s"from { ${values}select * } as u(a, b)\nconcat { from [[2, 'y']] as v(a, b) }",
      s"${values}select columns('.*')\nconcat { from [[2, 'y']] as v(a, b) }",
      s"${values}select sql\"id, name\"\nconcat { from [[2, 'y']] as v(a, b) }",
      "from unnest([1, 2], ['a', 'b']) as t(n, s)\nconcat { from [[2, 'y']] as v(a, b) }",
      "from [[1, 10, 20]] as t(id, Jan, Feb)\nunpivot v for m in (jan, feb)\n" +
        "concat { from [[2, 'Jan', 5]] as u(id, m, v) }"
    ).foreach(wv => compile(wv, strict = false))
  }

  test("report a missing column of a declared table at its position") {
    missing(
      s"${nation}from nation\nwhere c_mktsegment = 'A'",
      "Column not found: c_mktsegment (available: n_name, n_code)",
      6,
      7
    )
    missing(s"${nation}from nation\nselect no_col", "Column not found: no_col", 6, 8)
  }

  test("report a missing column of inline values") {
    missing(
      s"${values}where c_mktsegment = 'A'",
      "Column not found: c_mktsegment (available: id, name)",
      2,
      7
    )
  }

  private def warnings(wv: String, others: List[String] = Nil): List[TyperError] =
    val unit     = CompilationUnit.fromWvletString(wv)
    val compiler = Compiler(CompilerOptions(workEnv = WorkEnv("spec/empty")))
    compiler
      .compileMultipleUnits(others.map(CompilationUnit.fromWvletString(_)), unit)
      .reportAllErrors
    unit.typerErrors

  test("warn of a missing column without --strict") {
    val query   = s"${values}where c_mktsegment = 'A'"
    val List(w) = warnings(query): @unchecked
    w.severity shouldBe TyperError.Severity.Warning
    w.message shouldBe "Column not found: c_mktsegment (available: id, name)"
    query.substring(w.span.start, w.span.end) shouldBe "c_mktsegment"
    warnings(s"${values}where name = 'A'") shouldBe Nil
  }

  test("mark the apply in the query's file for a fragment of another file") {
    val query    = s"${values}apply other_fragment"
    val fragment =
      "-- A comment that moves the definition\ndef other_fragment = where missing_name = 1"
    val List(w) = warnings(query, List(fragment)): @unchecked
    query.substring(w.span.start, w.span.end) shouldContain "apply other_fragment"
  }

  test("name the fragment and the apply for a missing column in a fragment") {
    val fragment = "def in_segment(segment: string) =\n  where c_mktsegment = segment\n"
    missing(
      s"${fragment}${values}apply in_segment('A')",
      "Column not found: c_mktsegment in 'in_segment' applied at",
      2,
      9
    )
    val e = failure(s"${fragment}${values}apply in_segment('A')")
    e.getMessage shouldContain ":4:"
  }

  test("name only the apply that fails when a fragment is applied twice") {
    val e = failure(
      "def positive = where amount > 0\n" + "from [[1]] as t(amount)\napply positive\n" +
        "select amount as total\napply positive"
    )
    e.getMessage shouldContain "in 'positive' applied at"
    e.getMessage shouldContain ":5:"
    e.getMessage shouldContain "(available: total)"
  }

  test("report a missing column in a model body") {
    missing(s"model m = {\n  ${values}  select no_col\n}\nfrom m", "no_col", 3, 10)
  }

  test("report a column that an operator removed") {
    missing(s"${values}select id\nwhere name = 'x'", "name (available: id)", 3, 7)
    missing(s"${values}exclude name\nwhere name = 'x'", "name (available: id)", 3, 7)
    missing(
      s"${values}group by id\nagg _.count as c\nwhere name = 'x'",
      "name (available: id, c)",
      4,
      7
    )
  }

  test("report missing columns in each operator") {
    List(
      "add no_col + 1 as x",
      "group by no_col",
      "group by id | agg no_col.sum as s",
      "order by no_col",
      "select no_col.upper() as u",
      "select no_col.upper as u",
      "select no_col.trim.upper as u",
      "select no_col.substring(1, 2) as u",
      "where no_col.upper = 'X'",
      "add no_col.upper as u",
      "group by no_col.upper as u",
      "agg no_col.upper.max as u",
      "select id\norder by no_col.upper",
      "select t.no_col",
      "select if no_col > 1 then 1 else 0 as x",
      "select s\"${no_col}\" as x",
      "select sum(no_col) over (partition by id) as s",
      "select sum(id) over (partition by no_col) as s",
      "join { from [[1]] as u(k) } on t.id = no_col",
      "where id in (from [[1]] as u(k) | select no_col)"
    ).foreach { op =>
      val code =
        try
          compile(s"${values}${op}")
          None
        catch
          case e: WvletLangException =>
            e.getMessage shouldContain "no_col"
            Some(e.statusCode)
      (op, code) shouldBe (op, Some(StatusCode.COLUMN_NOT_FOUND))
    }
  }

  test("accept queries over inputs of unknown columns") {
    List(
      "from unknown_table\nwhere a = 1",
      "from unknown_table\nadd 1 as x\nwhere a = 1",
      "from unknown_table as t(a)\nwhere b = 1",
      "from sql\"select 1 as a\"\nwhere a = 1",
      "model m = {\n  from unknown_table\n}\nfrom m\nwhere a = 1",
      "model m = {\n  from unknown_table\n  add 1 as x\n}\nfrom m\nwhere a = 1",
      "model m = {\n  from unknown_table\n}\nfrom m\nadd 1 as x\nwhere a = 1",
      s"${values}join unknown_table on id = a\nadd 1 as x\nexclude id\nwhere b = 1",
      "with u as { from unknown_table }\nfrom u\nwhere a = 1",
      s"${values}join unknown_table on id = a\nwhere b = 1",
      "from unknown_table\nunpivot v for k in (a, b)\nwhere c = 1",
      s"${values}pivot on name\nwhere x > 0\nwhere x > 1",
      s"with p as { ${values}pivot on name }\nfrom p\nwhere x > 0",
      s"${values}pivot on name\ngroup by id\nagg _.count\nwhere x > 0",
      s"model p = {\n  ${values}  pivot on name\n  group by id\n  agg _.count as c\n}\nfrom p\nwhere x > 0"
    ).foreach(compile(_))
  }

  test("accept names that are not columns of the direct input") {
    List(
      // The engines run the sort before the projection
      "select id\norder by name",
      "select id as k\norder by k, name",
      "exclude name\norder by name",
      "rename name as n\norder by name",
      "select id\nwhere id > 1\norder by name",
      // Units of time are words in some targets
      "select datediff(day, id, id) as d",
      // The name of a relation is its row
      "select t",
      "select to_json(t) as j",
      // Some engines read earlier aliases
      "select id as a, a + 1 as b",
      // Engines ignore the case
      "where NAME = 'x'",
      "where current_date > '2020-01-01':date",
      "where exists { from [[1]] as u(k) | where k = id }",
      "where t.id = 1",
      "select [1, 2].transform(x -> x + id) as xs",
      "select {a: id} as s\nselect s.a",
      "group by id\nagg name.max as m\nwhere m = 'x'",
      "group by id\nselect _1, name.max as m",
      // A key naming an item of the select
      "group by k\nselect k = id, n = _.count",
      "select id + 1 as x, *\nwhere name = 'x'",
      "join { from [[1, 2]] as r(k, v) | select k + 1 as x, * } as s on t.id = s.k\nwhere v = 2",
      // The SQL text binds x
      "select sql\"list_transform([1], lambda x: ${x})\" as xs",
      "join { from [[1, 'y']] } as r(id, name) on t.id = r.id\nselect t.name, r.name as r_name"
    ).foreach(op => compile(s"${values}${op}"))
    compile(s"val limit_id = 3\n${values}where id < limit_id")
    compile(s"model m(x: int) = {\n  ${values}  where id = x\n}\nfrom m(1)")
    compile(s"for x in [1, 2] {\n  ${values}  where id = x\n}")
    compile(s"def f(x: int) = where id = x\n${values}apply f(1)")
  }

  test("accept a qualifier of a method's name that is not a missing column") {
    List(
      // Columns named like a method
      "from [[1, 'x']] as t(id, lower)\nselect t.lower",
      "from [[1, 'x']] as t(id, lower)\nselect id\nwhere t.lower = 'x'",
      "from [[1, 'x']] as t(id, lower)\njoin { from [[1, 'y']] } as r(id, upper) on t.id = r.id\n" +
        "select t.lower, r.upper",
      "model m = {\n  from [[1, 'x']] as t(id, lower)\n}\nfrom m\njoin m as o on m.id = o.id\n" +
        "select m.lower, o.lower as l2",
      "from [[1]] as t(id)\nselect {lower: 'x', b: id} as s\nselect s.lower",
      s"${values}where exists { from [[1]] as u(k) | where t.name.upper = 'X' }",
      s"${values}select [name].transform(x -> x.upper) as xs",
      s"${values}select name as n, n.upper as u",
      s"val label = 'x'\n${values}add label.upper as u",
      // The name of a relation is its row
      s"${values}select t.to_json as j",
      // The columns of the source aren't known
      "from unknown_table\nselect no_col.upper as u",
      "from unknown_table as u\nselect u.upper",
      // A function of a schema, and a value that only the engine knows
      s"${values}select my_schema.clean(name) as c",
      s"${values}select my_schema.trim(name) as c",
      // A stage's name
      "flow f = {\n  stage src = from [[1, 2]] as t(id, day)\n  stage out = from src | select src.day\n}",
      s"${values}select my_sequence.nextval as v"
    ).foreach(compile(_))
  }

  test("not check the plan of an imported query file") {
    // Some engines let `where` read an alias of the select list
    val sql = CompilationUnit.fromSqlString(
      "select id + 1 as k from (values (1)) as t(id) where k > 1"
    )
    val query = CompilationUnit.fromWvletString(s"from '${sql.sourceFile.fileName}'\nwhere k = 2")
    Compiler(CompilerOptions(workEnv = WorkEnv("spec/empty")).withFailOnTypeErrors(true))
      .compileMultipleUnits(List(sql), query)
      .reportAllErrors
    query.typerErrors shouldBe Nil
  }

  test("accept the columns that a short list of aliases leaves out") {
    compile(s"${nation}from nation as t(a)\nwhere n_code = 1 and a = 'x'")
  }

  test("check models that join themselves in time") {
    val models = (1 to 30).map { i =>
      s"model m${i} = {\n  from m${i - 1} as a\n  join m${i - 1} as b on a.id = b.id\n" +
        "  select a.id, b.v\n}\n"
    }
    val start = System.nanoTime()
    compile(
      s"model m0 = {\n  from [[1, 2]] as t(id, v)\n}\n${models.mkString}from m30\nwhere v > 1"
    )
    val millis = (System.nanoTime() - start) / 1000000
    debug(s"compiled in ${millis} ms")
    (millis < CompiledText.slowInputMillis) shouldBe true
  }

  test("report the file of a fragment defined in another file") {
    val e = failure(
      s"${values}apply other_fragment",
      others = List("def other_fragment =\n  where missing_name = 1")
    )
    e.getMessage shouldContain "missing_name in 'other_fragment' applied at"
    e.sourceLocation.codeLineAt shouldContain "where missing_name = 1"
  }

end MissingColumnCheckTest
