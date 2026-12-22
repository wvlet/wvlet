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

class BlobTextTest extends UniTest:
  test("cast a binary value of every byte to text as DuckDB does") {
    val hex = (0 to 255).map(b => f"${b}%02x").mkString
    val sql = s"select from_hex('${hex}')::varchar as s"
    FlowRows.engineSql(sql) shouldBe FlowRows.duckdb(sql)
  }

  test("quote a binary value in the text of a list as DuckDB does") {
    val sql =
      "select [encode('it''s'), encode('ab'), encode('a b,c')]::varchar as l, [[encode('ü')]]::varchar as n"
    FlowRows.engineSql(sql) shouldBe FlowRows.duckdb(sql)
  }
