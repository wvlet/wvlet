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

/** Flow queries that the generated programs found to fail, on the engine and as SQL on DuckDB */
class FlowQueryRowsTest extends UniTest:
  // The largest int overflows when it is doubled
  private val defs =
    """val t(i, n, s, b) = [[1, 5, 'a', true], [2, 4, 'B', false], [3, 4, 'c', true]]
      |val big(k, i) = [[0, 2147483647], [1, 5], [7, 0]]
      |""".stripMargin

  private val cte =
    "with t(i, n, s, b) as (values (1, 5, 'a', true), (2, 4, 'B', false), (3, 4, 'c', true)), " +
      "big(k, i) as (values (0, 2147483647), (1, 5), (7, 0)) "

  for (name, flow, sql) <- List(
      (
        "read a column renamed over a with",
        "with c as {\nfrom t\nselect i, n\n}\nfrom c\nrename n as total\nwhere total > 4",
        "select i, n from t where n > 4"
      ),
      (
        "read a column renamed over a with in an order by",
        "with c as {\nfrom t\nselect i, n\n}\nfrom c\nrename n as total\norder by total\nlimit 5",
        "select i, n from t"
      ),
      (
        "correlate a subquery whose rows have a column with the outer alias's name",
        "from t as b\nwhere exists { from t as w\nwhere w.b = b.b and w.i > b.i }",
        "select * from t as x where exists (select * from t as w where w.b = x.b and w.i > x.i)"
      ),
      (
        "correlate not exists the same way",
        "from t as b\nwhere not exists { from t as w\nwhere w.b = b.b and w.i > b.i }",
        "select * from t as x where not exists (select * from t as w where w.b = x.b and w.i > x.i)"
      ),
      (
        "filter by a product of a key, which overflows on rows of the other input",
        "from big\nwhere k * -2 = 0 and k in (from big | select i)",
        "select * from big where k = 0"
      ),
      (
        "filter by a product of a key that a row matches",
        "from big\nwhere k * 2 = 0 or k = 7\nwhere k * 3 < 9\nwhere k in (from t | select i - 1)",
        "select * from big where k = 0"
      ),
      (
        "use a grouping key in a second group by",
        "group by s\nagg i.sum as total\ngroup by total\nagg s.upper.max as m",
        "select i, upper(s) from t"
      )
    )
  do
    val text =
      if flow.startsWith("group") then
        s"from t\n${flow}"
      else
        flow
    test(name) {
      val expected = FlowRows.duckdb(cte + sql)
      FlowRows.engine(defs + text) shouldBe expected
      FlowRows.generated(defs + text) shouldBe expected
    }

  end for

  for (name, body, rows) <- List(
      ("a call of a method", "k.or_else(0)", "select i::varchar from t"),
      ("an if", "if k = 1 then k else k + 1", "select (if(i = 1, i, i + 1))::varchar from t"),
      ("a val that holds an if", "choice", "select '6' from t")
    )
  do
    test(s"cast ${name} to the declared type of a def") {
      val flow =
        s"${defs}val choice = if 1 > 2 then 3 else 6\ndef f(k: int): string = ${body}\n" +
          "from t\nselect f(i).lower as x"
      val expected = FlowRows.duckdb(cte + rows)
      FlowRows.engine(flow) shouldBe expected
      FlowRows.generated(flow) shouldBe expected
    }

end FlowQueryRowsTest
