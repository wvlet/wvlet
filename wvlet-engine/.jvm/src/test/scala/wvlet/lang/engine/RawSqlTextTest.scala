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

import wvlet.uni.test.UniTest

/** SQL text in a flow query returns the rows that DuckDB returns for the SQL */
class RawSqlTextTest extends UniTest:

  private val rows = "select x from (values ('open'), ('it''s')) t(x)"

  for (name, flow, sql) <- Seq(
      ("a quote", s"from sql\"${rows} where x = 'open'\"", s"${rows} where x = 'open'"),
      ("a doubled quote", s"from sql\"${rows} where x = 'it''s'\"", s"${rows} where x = 'it''s'"),
      (
        "a quote before three double quotes",
        s"from sql\"\"\"${rows} where x = 'open'\"\"\"",
        s"${rows} where x = 'open'"
      ),
      (
        "a string of a val",
        s"val s = 'open'\nfrom sql\"${rows} where x = $${s}\"",
        s"${rows} where x = 'open'"
      ),
      ("a number", s"from sql\"${rows} order by x limit 1\"", s"${rows} order by x limit 1")
    )
  do
    test(s"should run SQL text that ends with ${name}") {
      val expected = FlowRows.duckdb(sql)
      expected.size shouldBe 1
      FlowRows.engine(flow) shouldBe expected
      FlowRows.generated(flow) shouldBe expected
    }

end RawSqlTextTest
