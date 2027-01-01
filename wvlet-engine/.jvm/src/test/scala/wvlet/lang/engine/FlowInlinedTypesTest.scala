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
  * Flow queries whose rows depend on the type of an inlined def, val, model, or alias, on the
  * engine and as SQL on DuckDB
  */
class FlowInlinedTypesTest extends UniTest:
  private val cte = "with t(id, s, b) as (values (1, 'x', true), (2, 'Y', false)) "

  for (name, defs, flow, sql) <- List(
      (
        "choose the methods of a chain in a def by the type of each call",
        "def f(x: int) = 'A'.or_else('b').or_else('c')",
        "from t\nselect f(id).lower as x",
        "select 'a' from t"
      ),
      (
        "truncate an if of an integer and a decimal",
        "",
        "from t\nselect (if id = 1 then 1 else 2.7).to_int as x",
        "select id from t"
      ),
      (
        "truncate a case of decimals with different scales",
        "",
        "from t\nselect (case when id = 1 then 1.5 else 2.75).to_int as x",
        "select id from t"
      ),
      (
        "truncate an if of a decimal and a double",
        "",
        "from t\nselect (if id = 1 then 1.7 else 2.7e0).to_int as x",
        "select id from t"
      ),
      (
        "truncate the sum of a small integer and a float",
        "",
        "from t\nselect ((id::smallint) + (0.7::float)).to_int as x",
        "select id from t"
      ),
      (
        "truncate the sum of a small integer and a decimal",
        "",
        "from t\nselect ((id::smallint) + 0.7).to_int as x",
        "select id from t"
      ),
      (
        "cast a chain over a val to the declared type of a def",
        "val q = 0\ndef f(x: int): string = (q).or_else(2)",
        "from t\nselect if id = 1 then f(id) else s as x",
        "select if(id = 1, '0', s) from t"
      ),
      (
        "cast a def over a val that names another val",
        "val p = 2\nval q = p\ndef f(x: int): string = q.or_else(0)",
        "from t\nselect replace(f(id), '2', 'b') as x",
        "select 'b' from t"
      ),
      (
        "cast a def over a val that negates another val",
        "val p = 2\nval q = -p\ndef f(x: int): string = q",
        "from t\nselect replace(f(id), '2', 'b') as x",
        "select '-b' from t"
      ),
      (
        "cast a def that calls a def over a val",
        "val q = 0\ndef g(x: int) = q.or_else(0)\ndef f(x: int): string = g(g(x))",
        "from t\nselect f(id) as x",
        "select '0' from t"
      ),
      (
        "read a val with a subquery of a table",
        "val k = 2\nval n = (from t where id = k select id)",
        "from t\nselect id + n as x",
        "select id + 2 from t"
      ),
      (
        "read a val with a subquery of a model",
        "model m = {\nfrom t\nwhere id = 1\n}\nval n = (from m select s)",
        "from t\nselect n as x",
        "select 'x' from t"
      ),
      (
        "read a val that looks a value up in a table and a model",
        "model m = {\nfrom t\nwhere id = 1\n}\nval n = 1 in (from m select id)\nval k = 1 not in (from t select id)",
        "from t\nselect n as x, k as y",
        "select true, false from t"
      ),
      (
        "read a val that tests whether a subquery has rows",
        "val n = exists { from t where id = 3 }",
        "from t\nselect n as x",
        "select false from t"
      ),
      (
        "call a method on a column that a def returning an if computes",
        "def f(k: string) = if k = 'Y' then k.lower else k",
        "from t\nselect f(s) as v\nselect v.upper as x",
        "select upper(s) from t"
      ),
      (
        "call a method on a column that a def returning an interpolated string computes",
        "def f(k: int) = s\"P${(k * 2).to_string}\"",
        "from t\nselect f(id) as v\nselect v.lower as x",
        "select 'p' || (id * 2) from t"
      ),
      (
        "call methods in several aggregates of a model",
        "model m = {\nfrom t\ngroup by b\nagg id.min as n, s.upper.min as q, s.lower.max as r\n}",
        "from m\nselect n, q, r",
        "select id, upper(s), lower(s) from t"
      ),
      (
        "call methods in several aggregates of a model with parameters",
        "model m(p: int) = {\nfrom t\ngroup by b\nagg id.sum + p as n, s = (s.upper).min\n}",
        "from m(3)\nselect n, s",
        "select id + 3, upper(s) from t"
      ),
      (
        "read a model's parameter with the name of a val",
        "val p = ''\nmodel m(p: int) = {\nfrom t\nwhere 1 >= (id + p)\nselect id + p as x\n}",
        "from m(-1)",
        "select id - 1 from t"
      ),
      (
        "call methods in a chain on a model's parameter",
        "model m(p: string, n: int) = {\nfrom t\nwhere p.or_else('x').lower = 'ab'\n" +
          "select p.or_else(s).upper as v, n.or_else(id).abs as w\n}",
        "from m('Ab', -3)\nselect v.lower as x, w",
        "select 'ab', 3 from t"
      ),
      (
        "call methods on a model's parameter with the name of a function",
        "def f(k: string) = k.upper\nmodel m(f: string, lower: string) = {\nfrom t\n" +
          "select f.or_else('x').lower as v, f(s) as w, lower.or_else('k').upper as x, s.lower as y\n}",
        "from m('Ab', 'c')",
        "select 'ab', upper(s), 'C', lower(s) from t"
      ),
      (
        "read a model's parameter with the name of a def without arguments",
        "def k = 1\nmodel m(k: any) = {\nfrom t\nselect id + k as v, k as w\n}",
        "from m(5)",
        "select id + 5, 5 from t"
      ),
      (
        "call a method on the declared array of a def",
        "def f(k: int): array[double] = [k, 2.5]",
        "from t\nselect f(id).transform(v -> v.round(0)) as x",
        "select list_transform([id, 2.5], lambda v: round(v, 0)) from t"
      ),
      (
        "call a method on a column of an alias that is also a column",
        "",
        "from t as b\nwhere b.s.lower = 'y' or b.b\nselect b.s.upper as x, b.id + 1 as y, b.b as z",
        "select upper(s), id + 1, b from t"
      ),
      (
        "read a lambda's parameter with the name of a val",
        "val x = 5\ndef f(k: int) = [k, x].transform(x -> x * 2)",
        "from t\nselect [id, x].transform(x -> x + 1) as v, f(id) as w, x as z",
        "select [id + 1, 6], [id * 2, 10], 5 from t"
      ),
      (
        "read a lambda's parameter with the name of a model's parameter",
        "model m(x: int) = {\nfrom t\nselect [id, x].transform(x -> x + 1) as v, id + x as w\n}",
        "from m(7)",
        "select [id + 1, 8], id + 7 from t"
      ),
      (
        "sort by a def's constant result, not by the column at that position",
        "def f(x: int): int = 1",
        "from t\norder by f(id), id desc\nlimit 1",
        "select * from t where id = 2"
      ),
      (
        "sort by the constant result of a def without a return type",
        "val c = 1\ndef f(x: int) = c\ndef g(x: int) = -2",
        "from t\norder by f(id), g(id), id desc\nlimit 1",
        "select * from t where id = 2"
      ),
      (
        "sort by a val that a def returns",
        "val c = 1\ndef f(x: int) = x",
        "from t\norder by f(c), id desc\nlimit 1",
        "select * from t where id = 2"
      ),
      (
        "sort by a def without parameters",
        "def one = 1",
        "from t\norder by one, id desc\nlimit 1",
        "select * from t where id = 2"
      ),
      (
        "sort by the negated result of a def",
        "def f(x: int) = 1",
        "from t\norder by -f(id), (f(id)), id desc\nlimit 1",
        "select * from t where id = 2"
      ),
      (
        "sort by the column at the position in a val that a def computes",
        "def f(x: int): int = 1\nval v = f(0)",
        "from t\norder by v, id desc\nlimit 1",
        "select * from t where id = 1"
      ),
      (
        "group by a def's constant result without a name",
        "def f(x: int) = 3",
        "from t\ngroup by f(id)\nagg id.sum as n",
        "select 3, sum(id) from t"
      ),
      (
        "group by a def's constant result",
        "def f(x: int): int = 3",
        "from t\ngroup by f(id) as k\nagg id.sum as n",
        "select 3, sum(id) from t"
      ),
      (
        "call a method on the body of a def inside with",
        "def f(x: int) = (if x = 1 then 'é' else 'b').upper",
        "with c as {\nfrom t\nadd v = f(id)\n}\nfrom c\nselect f(id) as x, v",
        "select if(id = 1, 'É', 'B') as x, x from t"
      ),
      (
        "call a method on a column that a def computes inside with",
        "def f(x: int) = (if x = 1 then 'A' else 'b').lower",
        "with c as {\nfrom t\nselect f(id) as v\n}\nwith d as {\nfrom c\nselect v.upper as u\n}\nfrom d\nselect u.lower as x, u",
        "select if(id = 1, 'a', 'b') as x, upper(x) from t"
      ),
      (
        "call methods in a def on a val with a computed value",
        "val q = 'ab'.upper\ndef f(x: int) = (q.or_else('c')).lower",
        "from t\nselect f(id) as x",
        "select 'ab' from t"
      ),
      (
        "truncate an if in a def when a method makes it an integer",
        "def f(x: double) = (if x > 0 then x else 0.0).to_int",
        "from t\nselect f(id + 0.7) as x",
        "select id from t"
      ),
      (
        "truncate a case in a def when a method makes it an integer",
        "def f(x: double) = (case when x > 0 then x else 0.0).to_long",
        "from t\nselect f(id + 0.7) as x",
        "select id from t"
      ),
      (
        "truncate an if in a def whose branches differ in type",
        "def f(x: double) = (if x > 2 then 1 else x).to_int",
        "from t\nselect f((id + 0.7)::double) as x",
        "select 1 from t"
      ),
      (
        "truncate arithmetic over an if in a def",
        "def f(x: double) = ((if x > 0 then x else 0.0) + 1).to_int",
        "from t\nselect f(id + 0.7) as x",
        "select id + 1 from t"
      ),
      (
        "truncate an if over a val in a def",
        "val p = 1.7\ndef f(x: int) = (if x = 1 then p else p).to_int",
        "from t\nselect f(id) as x",
        "select 1 from t"
      ),
      (
        "read the val, not the column of its name, in an if of a def",
        "val b = 1.7\ndef f(x: int) = (if x = 1 then b else b).to_int",
        "from t\nselect f(id) as x",
        "select 1 from t"
      ),
      (
        "truncate an if in an argument of a def that calls another def",
        "def g(x: double) = x.to_int\ndef f(x: double) = g(if x > 0 then x else 0.0)",
        "from t\nselect f(id + 0.7) as x",
        "select id from t"
      ),
      (
        "truncate an if over a list function in a def",
        "def f(x: double) = (if x > 9 then x else [x].transform(e -> e)[1]).to_int",
        "from t\nselect f(id + 0.7) as x",
        "select id from t"
      ),
      (
        "truncate an if inside a lambda of a def",
        "def f(x: double) = [x].transform(e -> (if e > 0 then e else 0.0).to_int)",
        "from t\nselect f(id + 0.7).mk_string(',') as x",
        "select id::varchar from t"
      ),
      (
        "call a method on an if in a def after replacing its NULL",
        "def f(k: string) = (if true then k else k).or_else('b')",
        "from t\nselect f(s).lower as x",
        "select lower(s) from t"
      ),
      (
        "call a method on a nested case in a def after replacing its NULL",
        "def f(k: string) = (case when true then (if k = 'Y' then k else k) else k).or_else('b')",
        "from t\nselect f(s).upper as x",
        "select upper(s) from t"
      ),
      (
        "truncate a list element that a lambda in a def computes",
        "def f(x: double) = ([x].transform(e -> e)[1]).to_int",
        "from t\nselect f(id + 0.7) as x",
        "select id from t"
      ),
      (
        "truncate the result of a def that returns an if",
        "def f(x: double) = if x > 0 then x else 0.0",
        "from t\nselect f((id + 0.7)::double).to_int as x, f((id + 0.7)::double).to_int() as y",
        "select id, id from t"
      ),
      (
        "truncate the result of a def that returns an if inside a lambda",
        "def f(x: double) = if x > 0 then x else 0.0",
        "from t\nselect [id + 0.7e0].transform(e -> f(e).to_int)[1] as x",
        "select id from t"
      ),
      (
        "truncate the result of a def that returns a list element",
        "def f(x: double) = [x].transform(e -> e)[1]",
        "from t\nselect f((id + 0.7)::double).to_int as x",
        "select id from t"
      ),
      (
        "call a method on the result of a def after replacing its NULL",
        "def f(k: string) = if k = 'Y' then k else k",
        "from t\nselect f(s).or_else('b').lower as x",
        "select lower(s) from t"
      ),
      (
        "truncate the result of a def in parentheses",
        "def f(x: double) = if x > 0 then x else 0.0",
        "from t\nselect (f((id + 0.7)::double)).to_int as x",
        "select id from t"
      ),
      (
        "truncate an if and a case over the result of a def",
        "def f(x: double) = if x > 0 then x else 0.0",
        "from t\nselect (if id > 0 then f((id + 0.7)::double) else 0.0).to_int as x, (case when id > 0 then f((id + 0.7)::double) else 0.0).to_int as y",
        "select id, id from t"
      ),
      (
        "truncate arithmetic over an if with the result of a def",
        "def f(x: double) = if x > 0 then x else 0.0",
        "from t\nselect ((if id > 0 then f((id + 0.7)::double) else 0.0) + 1).to_int as x",
        "select id + 1 from t"
      ),
      (
        "truncate an if with an argument of any type in a method",
        "type string = {\ndef m(k: any): int = (if this = 'a' then k else 0.0).to_int\n}",
        "from t\nselect 'a'.m((id + 0.7)::double) as x",
        "select id from t"
      ),
      (
        "truncate an if of an integer and a decimal in a def",
        "def f(x: int) = (if x = 1 then x else 2.7).to_int",
        "from t\nselect f(id) as x",
        "select id from t"
      )
    )
  do
    test(name) {
      val text     = s"val t(id, s, b) = [[1, 'x', true], [2, 'Y', false]]\n${defs}\n${flow}"
      val expected = FlowRows.duckdb(cte + sql)
      FlowRows.engine(text) shouldBe expected
      FlowRows.generated(text) shouldBe expected
    }

  end for

  for returnType <- List("", ": int") do
    test(s"read a table named by the result of a def${returnType}") {
      FlowRows.sql(s"def f(x: int)${returnType} = 2\nval v = f(0)\nfrom s`t_$${v}`") shouldContain
        "t_2"
    }

end FlowInlinedTypesTest
