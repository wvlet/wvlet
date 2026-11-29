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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.*
import wvlet.uni.test.UniTest

class EngineNumericCastTest extends UniTest:
  private val compiler = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))

  private def run(unit: CompilationUnit): Seq[Any] =
    val r              = compiler.compileSingleUnit(unit)
    given ctx: Context = r.context
    WvletEngine()
      .execute(EngineTPCHBench.queryOf(unit).getOrElse(fail("No query")))
      .rows
      .map(_.head)
      .toSeq

  private def sql(q: String): Seq[Any] = run(CompilationUnit.fromSqlString(q))

  private def statusOf(q: String): StatusCode = intercept[WvletLangException](sql(q)).statusCode

  private val types = Seq(
    ("tinyint", -128L, 127L),
    ("smallint", -32768L, 32767L),
    ("utinyint", 0L, 255L),
    ("usmallint", 0L, 65535L),
    ("uinteger", 0L, 4294967295L)
  )

  for (t, min, max) <- types do
    // Constants, columns, and NULLs
    test(s"should keep the values in the range of ${t}") {
      sql(s"select cast(${max} as ${t}) x").map(_.toString) shouldBe Seq(max.toString)
      sql(s"select cast(x as ${t}) y from (values (${min}), (${max}), (null)) t(x)").map(
        String.valueOf
      ) shouldBe Seq(min.toString, max.toString, "null")
      sql(s"select cast('${max}' as ${t}) x").map(_.toString) shouldBe Seq(max.toString)
    }

    test(s"should reject the values out of the range of ${t}") {
      for v <- Seq(min - 1, max + 1) do
        statusOf(s"select cast(${v} as ${t}) x") shouldBe StatusCode.INVALID_ARGUMENT
        statusOf(s"select cast(x as ${t}) y from (values (${v})) t(x)") shouldBe
          StatusCode.INVALID_ARGUMENT
        sql(s"select try_cast(${v} as ${t}) x") shouldBe Seq(null)
        sql(s"select try_cast(x as ${t}) y from (values (${v})) t(x)") shouldBe Seq(null)
    }

    test(s"should return NULL for a try_cast of text to ${t}") {
      sql(s"select try_cast(x as ${t}) y from (values ('abc')) t(x)") shouldBe Seq(null)
    }

  test("should check the range in a filter and not unwrap the cast") {
    sql("select x from (values (1), (2)) t(x) where cast(x as tinyint) = 2").map(
      _.toString
    ) shouldBe Seq("2")
    statusOf("select x from (values (1), (300)) t(x) where cast(x as tinyint) = 1") shouldBe
      StatusCode.INVALID_ARGUMENT
  }

  test("should round as the wider casts do") {
    sql("select cast(2.5 as tinyint) x").map(_.toString) shouldBe Seq("3")
  }

  test("should read integer literals past 64 bits as decimals") {
    for v <- Seq("9223372036854775808", "12345678901234567890123456789012345678") do
      sql(s"select ${v} x").map(_.toString) shouldBe Seq(v)
      run(CompilationUnit.fromWvletString(s"select ${v} as x")).map(_.toString) shouldBe Seq(v)
    sql("select -9223372036854775808 x").map(_.toString) shouldBe Seq("-9223372036854775808")
    statusOf("select 123456789012345678901234567890123456789 x") shouldBe
      StatusCode.INVALID_ARGUMENT
  }

  for q <- Seq(
      "select sum(x) s from (values (9223372036854775807), (1)) t(x)",
      "select x + 1 s from (values (9223372036854775807)) t(x)",
      "select x * 2 s from (values (9223372036854775807)) t(x)",
      "select 9223372036854775807 + 1 s",
      "select sum(x) over (order by x rows between 1 preceding and current row) s from (values (9223372036854775807), (9223372036854775806)) t(x)"
    )
  do
    test(s"should report an overflow: ${q}") {
      statusOf(q) shouldBe StatusCode.INVALID_ARGUMENT
    }

  for q <- Seq(
      "select cast('10:00:00' as time) x",
      "select cast(timestamp '2024-01-01 10:00:00' as time) x",
      "select time '10:00:00' x"
    )
  do
    test(s"should report TIME as unsupported: ${q}") {
      statusOf(q) shouldBe StatusCode.NOT_IMPLEMENTED
    }

end EngineNumericCastTest
