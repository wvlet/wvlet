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
package wvlet.lang.engine.fuzz

import wvlet.lang.engine.plan.EngineFunctions
import wvlet.uni.test.check.Gen

/**
  * SQL queries over the tables of [[QuerySurvival]] that call functions and operators with values
  * of any type and size, most of which make no sense. Unlike changed texts, they all parse
  */
object OddQueries:
  private val functions = EngineFunctions.allNames.toIndexedSeq.sorted

  private val columns = Gen.oneOf(
    "id k i l f d z p m n s t u b ks ss mp st kss bin nil".split(" ").toIndexedSeq
  )

  private val literals = Gen.oneOf(
    IndexedSeq(
      "null",
      "true",
      "0",
      "1",
      "-1",
      "2",
      "31",
      "64",
      "1000000",
      "2147483647",
      "-2147483648",
      "2147483648",
      "9223372036854775807",
      "-9223372036854775808",
      "99999999999999999999",
      "99999999999999999999999999999999999999",
      "0.0",
      "-0.5",
      "1.005",
      "1e308",
      "1e-320",
      "1e400",
      "cast('NaN' as double)",
      "cast('Infinity' as double)",
      "cast('-Infinity' as double)",
      "''",
      "' '",
      "'a'",
      "'%'",
      "'\\'",
      "'日本'",
      "'😀'",
      "'day'",
      "'month'",
      "'%Y-%m-%d'",
      "'%s%d%'",
      "'('",
      "'[a-z]+'",
      "'(a*)*b'",
      "'$.a'",
      "'{\"a\":[1,null]}'",
      "'[1'",
      "'2024-02-29'",
      "date '0001-01-01'",
      "date '9999-12-31'",
      "timestamp '9999-12-31 23:59:59'",
      "timestamp '1970-01-01 00:00:00'",
      "interval '1' day",
      "interval '999999999' year",
      "interval '-1' month",
      "array[]",
      "array[1, null, 3]",
      "array['a', '']",
      "array[array[1], null]",
      "cast(null as int)",
      "cast('1' as decimal(38, 37))",
      "cast(1 as decimal(1, 0))"
    )
  )

  private val types = Gen.oneOf(
    IndexedSeq(
      "int",
      "bigint",
      "smallint",
      "tinyint",
      "double",
      "float",
      "boolean",
      "varchar",
      "date",
      "timestamp",
      "timestamp with time zone",
      "time",
      "decimal(38, 10)",
      "decimal(38, 38)",
      "decimal(3, 2)",
      "varbinary",
      "int[]",
      "varchar[]",
      "interval"
    )
  )

  private val operators = Gen.oneOf(
    IndexedSeq(
      "+",
      "-",
      "*",
      "/",
      "%",
      "=",
      "<>",
      "<",
      ">=",
      "and",
      "or",
      "like",
      "||",
      "is distinct from"
    )
  )

  private def args(depth: Int): Gen[String] = Gen
    .frequency(
      1 -> Gen.const(0),
      4 -> Gen.const(1),
      5 -> Gen.const(2),
      3 -> Gen.const(3),
      1 -> Gen.const(5)
    )
    .flatMap(n => Gen.listOfN(n, argument(depth)))
    .map(_.mkString(", "))

  // Functions of dates take a unit first, and refuse every other text
  private val unitFunctions = Set(
    "date_add",
    "date_sub",
    "date_diff",
    "datediff",
    "date_trunc",
    "datetrunc",
    "date_part"
  )

  private val units = Gen.oneOf(
    "'day'",
    "'month'",
    "'quarter'",
    "'week'",
    "'hour'",
    "'second'",
    "'millisecond'",
    "'epoch'",
    "'century'"
  )

  private def argsOf(function: String, depth: Int): Gen[String] =
    if unitFunctions.contains(function) then
      for
        unit <- units
        n    <- Gen.chooseNum(1, 2)
        rest <- Gen.listOfN(n, argument(depth))
      yield (unit +: rest).mkString(", ")
    else
      args(depth)

  private def argument(depth: Int): Gen[String] = Gen.frequency(
    12 -> expression(depth),
    1  -> expression(depth).map(e => s"x -> ${e}"),
    1  -> expression(depth).map(e => s"(x, y) -> x + ${e}")
  )

  private val frames = Gen.oneOf(
    "",
    " rows between 1 preceding and 1 following",
    " rows between unbounded preceding and current row",
    " rows between 9223372036854775807 preceding and 9223372036854775807 following",
    " rows between 2 following and 1 following",
    " range between unbounded preceding and unbounded following",
    " range between 1 preceding and 1 following"
  )

  private def call(depth: Int): Gen[String] =
    for
      f    <- Gen.oneOf(functions)
      a    <- argsOf(f, depth)
      form <- Gen.chooseNum(0, 11)
      e    <- expression(0)
      r    <- frames
    yield form match
      case 0 =>
        s"${f}(${a}) over (partition by ${e} order by k${r})"
      case 1 =>
        s"${f}(${a}) over (order by ${e}${r})"
      case 2 =>
        s"${f}(distinct ${a})"
      case 3 =>
        s"${f}(${a}) filter (where ${e})"
      case _ =>
        s"${f}(${a})"

  def expression(depth: Int): Gen[String] =
    val leaf = Gen.frequency(3 -> columns, 2 -> literals)
    if depth <= 0 then
      leaf
    else
      // By name, so that a level builds only the generators it needs
      Gen
        .chooseNum(0, 13)
        .flatMap {
          case 0 | 1 | 2 | 3 =>
            leaf
          case 4 | 5 | 6 | 7 | 8 =>
            call(depth - 1)
          case 9 =>
            for
              e <- expression(depth - 1)
              t <- types
              c <- Gen.oneOf("cast", "try_cast")
            yield s"${c}(${e} as ${t})"
          case 10 | 11 =>
            for
              a  <- expression(depth - 1)
              op <- operators
              b  <- expression(depth - 1)
            yield s"(${a} ${op} ${b})"
          case 12 =>
            for
              c <- expression(depth - 1)
              a <- expression(depth - 1)
              b <- expression(depth - 1)
            yield s"case when ${c} then ${a} else ${b} end"
          case _ =>
            for
              a <- expression(depth - 1)
              i <- expression(0)
            yield s"(${a})[${i}]"
        }
    end if

  end expression

  val query: Gen[String] =
    for
      e     <- expression(3)
      other <- expression(1)
      table <- Gen.frequency(4 -> Gen.const("edge"), 1 -> Gen.const("none"))
      shape <- Gen.chooseNum(0, 13)
    yield shape match
      case 0 =>
        s"select ${other}, ${e} as x from ${table} group by ${other}"
      case 1 =>
        s"select k from ${table} where ${e}"
      case 2 =>
        s"select k from ${table} order by ${e}, ${other} desc limit 5"
      case 3 =>
        s"select a.k from ${table} a join edge b on a.k = b.k and ${e.replaceAll("\\bk\\b", "a.k")}"
      case 4 =>
        s"select ${e} as x"
      case 5 =>
        s"select * from ${e} as r(x)"
      case 6 =>
        s"select distinct ${e} as x from ${table}"
      case 7 =>
        s"select ${e} as x from ${table} union all select ${other} from edge"
      case 8 =>
        s"select k from ${table} limit ${e}"
      case _ =>
        s"select ${e} as x from ${table}"

end OddQueries
