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
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.SqlPrinting
import wvlet.uni.test.UniTest

/** A date or a timestamp takes a duration or days, not a string to concatenate */
class DateStringOperandTest extends UniTest, SqlPrinting:

  private def error(query: String, dbType: DBType = DBType.DuckDB): WvletLangException =
    intercept[WvletLangException](generateSQL(query, dbType))

  private val dates = "from [['2024-01-01']] as t(s)\n"

  test("reject a string added to a date or a timestamp") {
    for
      t <- Seq(DBType.DuckDB, DBType.Trino, DBType.Wvlet)
      q <- Seq(
        "select s::date + 'x' as v",
        "select 'x' + s::date as v",
        "select s::timestamp + '1 day' as v"
      )
    do
      val e = error(dates + q, t)
      e.statusCode shouldBe StatusCode.TYPE_ERROR
      e.getMessage shouldContain "1.days"
      e.getMessage shouldContain "d::string + 'x'"
  }

  test("leave an error inside the operand to --strict, not blame the string added to it") {
    generateSQL(dates + "select (s::date + s::date) + 'x' as v") shouldContain "'x'"
  }

  test("accept a duration, days, or a date converted to a string") {
    generateSQL(dates + "select s::date + 1 as v") shouldContain "+ 1"
    generateSQL(dates + "select s::date + '1 day':duration as v") shouldContain "interval"
    generateSQL(dates + "select s::date::string + 'x' as v") shouldContain "'x'"
    generateSQL(dates + "select s + 'x' as v") shouldContain "'x'"
  }

  test("reject a string added to a date below the last operator of a subquery") {
    val e = error(
      dates + "where s in (from [['2024-01-01']] as u(d) | where d::date + '1' > '2024' | select d)"
    )
    e.statusCode shouldBe StatusCode.TYPE_ERROR
    e.getMessage shouldContain "1.days"
  }

  test("accept methods of lists in the subquery of a type's def") {
    generateSQL("""type rows = {
        |  def big: int = (from [[1, [1, 2]]] as t(id, xs) | where xs.max > 1 | select id)
        |  def sums: int = (from [[1, 2]] as t(k, v) | group by k | agg v.sum as s | select s)
        |}
        |select 1 as x""".stripMargin) shouldContain "1 as x"
  }

end DateStringOperandTest
