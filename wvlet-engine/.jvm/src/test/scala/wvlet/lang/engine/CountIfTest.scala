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

/** count_if of a flow counts 0 over no rows, on the engine and as SQL on DuckDB, which has NULL */
class CountIfTest extends UniTest:
  private val defs = "val t(id, k) = [[1, 5], [2, 4], [3, null]]\n"
  private val cte  = "with t(id, k) as (values (1, 5), (2, 4), (3, null)) "

  for (flow, sql) <- List(
      ("where id > 9\nagg count_if(k > 1) as n", "select 0"),
      ("where id > 9\nagg k.count_if(k > 1) as n", "select 0"),
      ("where id > 9\nagg countif(k > 1) as n", "select 0"),
      ("agg count_if(k > 4) as n, k.count_if(k < 9) as m", "select 1, 2"),
      (
        "group by id\nagg count_if(k > 4) as n",
        "select id, case when k > 4 then 1 else 0 end from t"
      ),
      ("select id, count_if(k > 4) over (order by id rows[1, 1]) as n", "select id, 0 from t")
    )
  do
    test(s"flow: ${flow.replace("\n", " | ")}") {
      val expected = FlowRows.duckdb(cte + sql)
      FlowRows.engine(s"${defs}from t\n${flow}") shouldBe expected
      FlowRows.generated(s"${defs}from t\n${flow}") shouldBe expected
    }

end CountIfTest
