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
import wvlet.lang.compiler.codegen.CodeFormatterConfig
import wvlet.lang.compiler.codegen.SqlGenerator
import wvlet.lang.compiler.parser.SqlParser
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
      "select cast('10:00:00+01' as timetz) x",
      "select cast('10:00:00' as time_ns) x",
      "select timetz '10:00:00+01' x"
    )
  do
    test(s"should report TIMETZ and TIME_NS as unsupported: ${q}") {
      statusOf(q) shouldBe StatusCode.NOT_IMPLEMENTED
    }

  for v <-
      Seq("0.5", "1.5", "2.5", "-0.5", "-2.5").map(x => s"cast(${x} as double)") ++
        Seq(
          "2.5",
          "-1.5",
          "true",
          "false",
          "'7'",
          "' 8 '",
          "'2.5'",
          "'1e2'",
          "''",
          "'x'",
          "cast('NaN' as double)"
        )
  do
    test(s"should convert ${v} as the cast to integer does") {
      def result(q: String): String =
        try
          sql(q).map(String.valueOf).mkString
        catch
          case e: WvletLangException =>
            e.statusCode.toString
      val types = Seq("tinyint", "smallint") ++ Option.when(!v.contains("-"))("ubigint")
      for t <- types do
        result(s"select cast(${v} as ${t}) x") shouldBe result(s"select cast(${v} as integer) x")
        result(s"select cast(x as ${t}) y from (values (${v})) t(x)") shouldBe
          result(s"select cast(x as integer) y from (values (${v})) t(x)")
        result(s"select try_cast(x as ${t}) y from (values (${v})) t(x)") shouldBe
          result(s"select try_cast(x as integer) y from (values (${v})) t(x)")
    }

  end for

  test("should return NULL for a try_cast of a number past 64 bits") {
    for v <- Seq(
        "'99999999999999999999'",
        "12345678901234567890",
        "cast(12345678901234567890 as decimal(38,0))"
      )
    do
      sql(s"select try_cast(${v} as tinyint) x") shouldBe Seq(null)
      sql(s"select try_cast(x as tinyint) y from (values (${v})) t(x)") shouldBe Seq(null)
  }

  test("should hold the whole range of ubigint") {
    val max = "18446744073709551615"
    sql(s"select cast(${max} as ubigint) x").map(_.toString) shouldBe Seq(max)
    sql(s"select cast('${max}' as ubigint) x").map(_.toString) shouldBe Seq(max)
    sql("select cast(x as ubigint) y from (values (0), (5)) t(x)").map(_.toString) shouldBe
      Seq("0", "5")
    sql(
      "select cast(hash(x) as ubigint) = hash(x) y from (values (1), (2), (3), (4), (5)) t(x)"
    ) shouldBe Seq.fill(5)(true)
    statusOf("select cast(-1 as ubigint) x") shouldBe StatusCode.INVALID_ARGUMENT
    statusOf("select cast(18446744073709551616 as ubigint) x") shouldBe StatusCode.INVALID_ARGUMENT
    sql("select try_cast(-1 as ubigint) x") shouldBe Seq(null)
  }

  test("should fail only when an out-of-range constant is evaluated") {
    sql(
      "select case when x < 128 then cast(x as tinyint) else cast(300 as tinyint) end y from (values (1)) t(x)"
    ).map(_.toString) shouldBe Seq("1")
    sql("select cast(300 as tinyint) y from (values (1)) t(x) where x > 1") shouldBe Nil
  }

  test("should keep long fractional literals") {
    sql("select 3.14159265358979323846264338327950288419716 > 3 x") shouldBe Seq(true)
  }

  test("should read 0xFF as 0 aliased xFF, as DuckDB does") {
    sql("select 0xFF") shouldBe Seq(0)
    intercept[WvletLangException](SqlParser(CompilationUnit.fromSqlString("select 0xFF x")).parse())
    intercept[WvletLangException](run(CompilationUnit.fromWvletString("select 0xFF as x")))
  }

  test("should print wide literals without underscores") {
    val unit      = CompilationUnit.fromWvletString("select 12_345_678_901_234_567_890 as x")
    val r         = compiler.compileSingleUnit(unit)
    given Context = r.context
    val rel       = EngineTPCHBench.queryOf(unit).getOrElse(fail("No query"))
    SqlGenerator(CodeFormatterConfig(sqlDBType = DBType.Hive)).print(rel) shouldContain
      "12345678901234567890"
  }

end EngineNumericCastTest
