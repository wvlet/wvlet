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
  * Vals, functions, query fragments, grouping keys, and join aliases of flow queries return the
  * rows of hand-written SQL, on the engine and as generated SQL
  */
class FlowDefinitionsTest extends UniTest:

  private val defs =
    """val t(id, k, s) = [[1, 5, '10'], [2, 4, '9'], [3, null, 'b']]
      |val u(id, k, b) = [[1, 7, true], [2, 8, false], [4, 9, null]]
      |""".stripMargin

  private val cte =
    """with t(id, k, s) as (values (1, 5, '10'), (2, 4, '9'), (3, null, 'b')),
      |u(id, k, b) as (values (1, 7, true), (2, 8, false), (4, 9, null)) """.stripMargin

  for (name, flow, sql) <- List(
      (
        "a val that reads another val",
        "val g = 1 + 1\nval h = g * 3\nfrom t\nselect id, h - g as x",
        "select id, 4 from t"
      ),
      (
        "a val that joins strings",
        "val a = 'x' + 1\nval b = s\"${a}y\"\nfrom t\nselect id, a as d, b as c",
        "select id, 'x1', 'x1y' from t"
      ),
      (
        "a val that calls a function",
        "def f(x: int, y: int) = x + y\nval h = f(7, 2)\nfrom t\nselect id, h as x",
        "select id, 9 from t"
      ),
      (
        "a val with a method call, and a method of the val",
        "val a = 'ab'.upper\nval b = a.lower\nfrom t\nselect id, a as x, b.length as y",
        "select id, 'AB', 2 from t"
      ),
      (
        "a method of a function without a declared type",
        "def f(x: string) = x.lower\nfrom t\nselect id, f(s).upper as x",
        "select id, upper(s) from t"
      ),
      (
        "a string interpolation in a function with a parameter s",
        "def f(s: string) = s\"p${s}\"\nfrom t\nselect f(s\"q${s}\") as x",
        "select 'pq' || s from t"
      ),
      (
        "a method of an if expression",
        "from t\nselect id, (if k > 4 then s else 'x').upper as x",
        "select id, case when k > 4 then s else 'X' end from t"
      ),
      (
        "a query fragment after shift",
        "def p = where id > 1\nfrom t\nshift s\napply p",
        "select s, id, k from t where id > 1"
      ),
      (
        "a query fragment after exclude",
        "def p(n: int) = add id * n as x\nfrom t\nexclude s, k\napply p(3)",
        "select id, id * 3 from t"
      ),
      (
        "a query fragment after group by",
        "def p = select id\nfrom t\ngroup by id, (k + 1) as x\napply p",
        "select id from t"
      ),
      (
        "grouping keys that start with a parenthesis, a literal, and if",
        "from t\ngroup by (id + 1) as x, true as y, if k > 4 then 1 else 2 as z\nagg _.count as n",
        "select id + 1, true, case when k > 4 then 1 else 2 end, 1 from t"
      ),
      (
        "an integer literal as a named grouping key",
        "from t\ngroup by 2 as x\nagg _.count as n",
        "select 2, count(*) from t"
      ),
      (
        "an integer val as a grouping key",
        "val g = -2\nfrom t\ngroup by g as x\nagg _.count as n",
        "select -2, count(*) from t"
      ),
      (
        "the declared type of a function as a grouping key",
        "def f(x: int): string = x * 2\nfrom t\ngroup by x = f(k)\nagg _.count as n\nwhere x >= '8'",
        "select '8', 1"
      ),
      (
        "the declared type of a function in an aggregation after group by",
        "def f(x: string): int = x\nfrom t\nwhere id < 3\ngroup by id > 0 as x\nagg f(s).max as y, s.max as z",
        "select true, 10, '9'"
      ),
      (
        "a grouping key named like an input column of another type",
        "from t\ngroup by s.upper as k\nagg (k + id).sum as x",
        "select upper(s), sum(k + id) from t group by upper(s)"
      ),
      (
        "the name of a left join input after where",
        "from t\nwhere t.id > 1\nleft join u as b on b.id = t.id\nselect t.id, b.k",
        "select t.id, b.k from t left join u b on b.id = t.id where t.id > 1"
      ),
      (
        "an alias of a right join input after dedup",
        "from t as a\ndedup\nright join u as b on b.id = a.id\nselect a.id, b.k",
        "select a.id, b.k from t a right join u b on b.id = a.id"
      ),
      (
        "a join input without an alias beside one of the same name",
        "from t\nwhere id > 1\njoin t on true\nselect 1 as x",
        "select 1 from t a, t b where a.id > 1"
      ),
      (
        "a join input without an alias beside a later one of the same name",
        "from t\nwhere id > 1\njoin u as b on b.k = 7\njoin t on true\nselect 1 as x",
        "select 1 from t a, t b where a.id > 1"
      ),
      (
        "a sample as a join input",
        "from t as a\nsample 100\njoin u as b on b.id = a.id\nselect b.k",
        "select u.k from t join u on u.id = t.id"
      ),
      (
        "a join input named like a column of the other one",
        "from u as a\njoin t as b on a.id = b.id\nwhere b.k >= 4\nselect a.id, a.b, b.k",
        "select a.id, a.b, t.k from u a join t on a.id = t.id where t.k >= 4"
      ),
      (
        "a left join input named like a column of the other one",
        "from u as a\nleft join t as b on a.id = b.id\nwhere b.k > 4\nselect a.id, b.k",
        "select a.id, t.k from u a join t on a.id = t.id where t.k > 4"
      ),
      (
        "a join input named like a struct column of the other one",
        "from [[1, {id: 2}], [2, {id: 9}]] as a(id, b)\njoin t as b on a.id = b.id\nselect a.id, b.k",
        "select id, k from t where id < 3"
      )
    )
  do
    test(s"${name}") {
      val expected = FlowRows.duckdb(cte + sql)
      FlowRows.engine(defs + flow) shouldBe expected
      FlowRows.generated(defs + flow) shouldBe expected
    }

  end for

  test("evaluate a native function in a function that a val calls once") {
    val rows = FlowRows.generated(
      defs + "def f(p: string) = p + ulid_string\nval v = f('x')\nfrom t\nselect v as x\ndedup"
    )
    rows.size shouldBe 1
  }

  test("reject a renamed column with the name of a val") {
    intercept[Exception] {
      FlowRows.engine(defs + "val v = 3\nfrom t\nrename k as v")
    }.getMessage shouldContain "Column name 'v' is also the name of a val"
  }

  for (name, define, use) <- List(
      ("function", "def f(x: int) = x + lo", "select f(id) as x"),
      ("query fragment", "def f = where id > lo", "apply f")
    )
  do
    test(s"reject a ${name} that reads a val hidden by a parameter of the calling model") {
      val flow = s"val lo = 3\n${define}\nmodel m(lo: int) = {\n  from t\n  ${use}\n}\nfrom m(100)"
      intercept[Exception] {
        FlowRows.engine(defs + flow)
      }.getMessage shouldContain "'f' reads the val 'lo'"
    }

end FlowDefinitionsTest
