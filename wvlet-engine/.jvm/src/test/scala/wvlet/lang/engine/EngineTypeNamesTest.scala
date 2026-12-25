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

/**
  * Casts and literals of SQL input read DuckDB's type names, and fail on a name DuckDB doesn't
  * know, as DuckDB does
  */
class EngineTypeNamesTest extends UniTest:
  private val runner = DifferentialRunner()

  private def check(queries: String*): Unit =
    val failures = queries.flatMap { q =>
      val (d, e) = runner.results(
        KnownDifferences.Entry(q, "", KnownDifferences.Language.Sql, q, "", "")
      )
      def same =
        if d.startsWith("error:") then
          e.startsWith("error:")
        else
          d == e
      Option.when(!same)(s"${q}\n  duckdb: ${d}\n  engine: ${e}")
    }
    if failures.nonEmpty then
      fail(failures.mkString("\n"))

  test("other names of the same types") {
    check(
      "select cast(null as float8) as x",
      "select 2 * cast(1 as float8) as x",
      "select 2 * cast(1 as float4) as x",
      "select cast(1 as int8) + cast(2 as int4) + cast(3 as int2) + cast(4 as int1) as x",
      "select cast(1 as signed) as x",
      "select cast(1 as bool) as x, cast(0 as logical) as y",
      "select cast(1 as text) as x, cast(2 as bpchar) as y",
      "select cast('2020-01-01 10:00:00' as datetime) as x",
      "select cast(1 as int16) as x, cast(2 as integral) as y, cast(3 as oid) as z",
      "select cast(1 as long) as x, cast(2 as short) as y",
      "select cast(x as decimal(10, 2)) as y, cast(x as varchar(3)) as z from (values (1)) t(x)"
    )
  }

  test("an unknown type name fails") {
    check(
      "select cast('1' as intege) as x",
      "select try_cast('1' as intege) as x",
      "select dat '1970-01-01' as x",
      "select cast(a as foo) as x from (values (1)) t(a)",
      "select cast(1 as t) as x",
      "select try_cast('1' as e) as x",
      "select cast([1] as intege[]) as x",
      "select cast('1.2.3.4' as ipaddress) as x",
      "select cast('1' as tdigest) as x",
      "select cast(1 as record) as x",
      "select cast(null as any) as x",
      "select hash(null::any) as x",
      "select [1]::any[] as x",
      "select hash(null::pointer) as x"
    )
  }

end EngineTypeNamesTest
