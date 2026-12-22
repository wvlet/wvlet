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

/** `string_agg(DISTINCT x)` compares the texts of the values, as DuckDB does */
class DistinctStringAggTest extends UniTest:
  for (name, sql) <- List(
      "values of a VARIANT with one text" ->
        "select string_agg(distinct v, ',') from (values ('1'::VARIANT), (1::VARIANT)) t(v)",
      "values of a VARIANT with one text, apart by the sort key" ->
        "select string_agg(distinct v, ',' order by v) from (values ('1'::VARIANT), (1::VARIANT)) t(v)",
      "values of a VARIANT with one text and one sort key" ->
        "select string_agg(distinct v, ',' order by v::varchar) from (values ('1'::VARIANT), (1::VARIANT)) t(v)",
      "equal numbers of a VARIANT with different texts" ->
        "select string_agg(distinct v, ',' order by v) from (values (1::VARIANT), (1.0::double::VARIANT)) t(v)",
      "a sort key that is equal for different texts" ->
        "select string_agg(distinct v, ',' order by abs(v)) from (values (1), (-1), (1)) t(v)",
      "positive and negative zero" ->
        "select string_agg(distinct v, ',' order by v) from (values (0.0::double), (-0.0::double), (0.0::double)) t(v)",
      "integers in groups" ->
        "select g, string_agg(distinct v, '-' order by v desc) from (values (1, 2), (1, 10), (1, 2), (2, null)) t(g, v) group by g"
    )
  do
    test(name) {
      FlowRows.engineSql(sql) shouldBe FlowRows.duckdb(sql)
    }
