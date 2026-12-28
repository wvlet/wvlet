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
package wvlet.lang.compiler.parser

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.CompilationUnit
import wvlet.uni.test.UniTest

class PlanShapeTest extends UniTest:

  private def shapeOf(sql: String): String = PlanShape.of(
    ParserPhase.parseOnly(CompilationUnit.fromSqlString(sql))
  )

  private val exists = "exists (select 1 from r where l.x = r.x)"

  test("should read a semi join beside other tables as the filter that it prints") {
    for (table, on) <- Seq("t as l" -> "l.x = c.x", "t as l(x, y)" -> "l.x = c.x", "l" -> "true") do
      shapeOf(s"select * from ${table} semi join r on l.x = r.x left join c on ${on}") shouldBe
        shapeOf(s"select * from (select * from ${table} where ${exists}) as l left join c on ${on}")
    shapeOf("select * from a, b, t as l semi join r on l.x = y anti join s on l.x = z, d") shouldBe
      shapeOf(
        "select * from a, b, (select * from t as l where exists (select 1 from r where l.x = y) " +
          "and not exists (select 1 from s where l.x = z)) as l, d"
      )
  }

  test("should tell a semi join from queries that are not the same") {
    val semiJoin = shapeOf("select * from t as l semi join r on l.x = r.x left join c on l.x = c.x")
    def joined(l: String): String = s"select * from ${l} left join c on l.x = c.x"
    semiJoin shouldBe shapeOf(joined(s"(select * from t as l where ${exists}) as l"))
    for other <- Seq(
        joined("t as l"),
        joined(s"(select * from t as l where not ${exists}) as l"),
        joined(s"(select * from u as l where ${exists}) as l"),
        joined(s"(select * from t as l where ${exists}) as m"),
        joined(s"(select * from t as l where ${exists}) as l(x, y)"),
        joined(s"(select * from t as l(y, x) where ${exists}) as l"),
        joined(s"(select x from t as l where ${exists}) as l"),
        joined(s"(select distinct * from t as l where ${exists}) as l"),
        joined(s"(select * from t as l where ${exists} limit 1) as l"),
        joined(s"(select * from t as l, u where ${exists}) as l"),
        joined(s"(select * from t as l where ${exists} and l.y > 1) as l"),
        s"${joined("t as l")} where ${exists}"
      )
    do
      (other, shapeOf(other)) shouldNotBe (other, semiJoin)
  }

  test("should tell a recursive query from one that reads another table") {
    for (defs, isRecursive) <- Seq(
        "t as (select 1 as n union all select n + 1 from t where n < 5)" -> true,
        "t as (select 1 as n union all select n from u join T on true)"  -> true,
        "t as (select 1 as n where exists (select 1 from t))"            -> true,
        "t as (select * from u), u as (select 1 as n)"                   -> true,
        "t as (select 1 as n)"                                           -> false,
        "t as (select * from s.t)"                                       -> false,
        "u as (select 1 as n), t as (select * from u)"                   -> false
      )
    do
      val recursive = shapeOf(s"with recursive ${defs} select * from t")
      (defs, recursive != shapeOf(s"with ${defs} select * from t")) shouldBe (defs, isRecursive)
  }

  test("should tell a map of two lists from a map of one pair") {
    def shape(item: String): String = shapeOf(s"select ${item} from t")
    shape("map(a, b)") shouldNotBe shape("map {a: b}")
    shape("map(array[1, 2], array[3])") shouldNotBe shape("map {1: 3}")
    shape("map(array[a], array[b])") shouldBe shape("map {a: b}")
    shape("map('k', b)") shouldBe shape("map {'k': b}")
  }

  test("should apply AT TIME ZONE before the operators after it") {
    def shape(item: String): String = shapeOf(s"select ${item} from t")
    for (sql, meaning) <- Seq(
        "a at time zone 'UTC' + b"                       -> "(a at time zone 'UTC') + b",
        "a at time zone 'UTC' not rlike 'c'"             -> "(a at time zone 'UTC') not rlike 'c'",
        "a at time zone 'UTC' = b"                       -> "(a at time zone 'UTC') = b",
        "a at time zone 'UTC' at time zone 'Asia/Tokyo'" ->
          "(a at time zone 'UTC') at time zone 'Asia/Tokyo'",
        "a at time zone -b * c" -> "(a at time zone (-b)) * c"
      )
    do
      (sql, shape(sql)) shouldBe (sql, shape(meaning))
  }

  test("should read a limit after a WITH query in parentheses as its last step") {
    val query = "with c as (select * from t) select * from c"
    shapeOf(s"(${query}) limit 1") shouldBe shapeOf(s"${query} limit 1")
    shapeOf(s"(${query} limit 2) limit 1") shouldNotBe shapeOf(s"${query} limit 1")
    for other <- Seq(
        query,
        s"${query} limit 2",
        "with c as (select * from t limit 1) select * from c"
      )
    do
      shapeOf(s"(${query}) limit 1") shouldNotBe shapeOf(other)
  }

  test("should refuse OVER after an expression that isn't a function call") {
    for e <- Seq("case when a then 1 end", "(1)", "a::int", "[a]") do
      val code =
        try
          shapeOf(s"select ${e} over (order by b) from t")
        catch
          case error: WvletLangException =>
            error.statusCode
      (e, code) shouldBe (e, StatusCode.SYNTAX_ERROR)
    for call <- Seq(
        "sum(a)",
        "sum(a) filter (where b)",
        "listagg(a, ',') within group (order by a)"
      )
    do
      shapeOf(s"select ${call} over (order by b) from t") shouldContain "Window"
  }

end PlanShapeTest
