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

import wvlet.lang.engine.generated.DifferentialRunner
import wvlet.lang.engine.generated.KnownDifferences
import wvlet.uni.test.UniTest

/** VARIANT values of different kinds compare as unequal, as in DuckDB */
class EngineVariantTest extends UniTest:
  private val runner = DifferentialRunner()

  private def check(queries: String*): Unit =
    val failures = queries.flatMap { q =>
      val (d, e) = runner.results(
        KnownDifferences.Entry(q, "", KnownDifferences.Language.Sql, q, "", "")
      )
      Option.when(d != e)(s"${q}\n  duckdb: ${d}\n  engine: ${e}")
    }
    failures shouldBe Seq.empty

  test("a number and a string are unequal") {
    check(
      "select 1::TINYINT::VARIANT = '1'::VARIANT, 1::VARIANT <> '1'::VARIANT",
      "select x::VARIANT = '1'::VARIANT from (values (1), (null)) t(x) order by 1"
    )
  }

  test("integers and decimals compare by value, but not with DOUBLE") {
    check(
      "select 1::TINYINT::VARIANT = 1::BIGINT::VARIANT, 1::DECIMAL(3,0)::VARIANT = 1::VARIANT",
      "select 1.0::DOUBLE::VARIANT = 1::INT::VARIANT, true::VARIANT = 1::VARIANT"
    )
  }

  test("lists compare by the kinds of their elements") {
    check(
      "select [1]::VARIANT = ['1']::VARIANT, [1]::VARIANT = [1::BIGINT]::VARIANT, [1]::VARIANT = 1::VARIANT"
    )
  }

  test("list_contains finds no value of another kind") {
    check(
      "select list_contains([1::TINYINT::VARIANT], '1'::VARIANT), list_contains([1::VARIANT], 1::VARIANT)",
      "select list_contains([x::VARIANT], 'a'::VARIANT) from (values (1), (null)) t(x) order by 1"
    )
  }

end EngineVariantTest
