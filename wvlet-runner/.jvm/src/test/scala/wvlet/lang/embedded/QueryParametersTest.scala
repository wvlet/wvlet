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
package wvlet.lang.embedded

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.uni.test.UniTest

import java.time.LocalDate
import java.time.LocalDateTime
import java.time.OffsetDateTime
import java.time.ZoneOffset

class QueryParametersTest extends UniTest:
  import QueryLanguage.*

  private val tq = "\"\"\""

  private def withEngine[A](body: WvletEmbed => A): A =
    val engine = WvletEmbed.open()
    try body(engine)
    finally engine.close()

  private def bind(text: String, language: QueryLanguage, values: Any*): String =
    QueryParameters.bind(text, values, language).text

  private def failure(body: => Any): WvletLangException = intercept[WvletLangException](body)

  test("should find parameters as the scanner of the language does") {
    for l <- Seq(Wvlet, Sql, Auto) do
      bind("select '?', a -- ?\n from t where a = ? /* ? */ and b=?", l, 1, "x") shouldBe
        "select '?', a -- ?\n from t where a = 1 /* ? */ and b='x'"
    // A comment that starts right after a parameter
    bind("select ?-- ?\n, ?", Wvlet, 1, 2) shouldBe "select 1-- ?\n, 2"
    bind(s"--- ' ?\n---\nselect ${tq}a\"?${tq}, `a?`, ?", Wvlet, 1) shouldBe
      s"--- ' ?\n---\nselect ${tq}a\"?${tq}, `a?`, 1"
    bind("""select s"? ${a} ?", ?""", Wvlet, 1) shouldBe """select s"? ${a} ?", 1"""
    bind("select ? as s`?col`, a as s`-?${b}?`", Wvlet, 1) shouldBe
      "select 1 as s`?col`, a as s`-?${b}?`"
    bind("""select "a""?", 'it''s ?', ?""", Sql, 1) shouldBe """select "a""?", 'it''s ?', 1"""
    bind("from t select ?:date, ?.length", Wvlet, "2026-01-31", "a") shouldBe
      "from t select '2026-01-31':date, 'a'.length"
  }

  test("should keep a value apart from the text around it") {
    bind("select e?, 'a'?", Sql, "x\\", "b") shouldBe "select e 'x\\', 'a' 'b'"
    bind("select 10-?", Sql, -5) shouldBe "select 10-(-5)"
    failure(bind("from sql\"select ${?}\"", Wvlet, "x")).getMessage shouldContain "interpolated"
  }

  test("should pick the language that accepts a text whose parameters differ") {
    // A doc comment of Wvlet, and one line of comment in SQL
    val q = "--- a\nSELECT ? AS x FROM (VALUES (1)) AS t(a)\n--- b\n"
    QueryParameters.count(q, Auto) shouldBe 1
    QueryParameters.bind(q, Seq(1), Auto).language shouldBe Sql
    withEngine(
      _.query(q, WvletQueryOptions(Seq("--- \nselect 2"), Auto)).rows shouldBe
        Seq(Seq("--- \nselect 2"))
    )
    val wv = "---\nBy name?\n---\nfrom [['a']] as t(name) where name = ?"
    QueryParameters.count(wv, Auto) shouldBe 1
    withEngine(_.query(wv, WvletQueryOptions(Seq("a"), Auto)).rows shouldBe Seq(Seq("a")))
  }

  test("should check the number and the types of values") {
    val e = failure(bind("select ?, ?", Wvlet, 1))
    e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    e.getMessage shouldContain "The query has 2 parameters (?), but 1 value is given"
    failure(bind("select ?", Wvlet, Seq(1))).getMessage shouldContain "Parameter 1 can't be"
    failure(bind("select ?", Wvlet, Double.NaN)).getMessage shouldContain "NaN"
    failure(bind("select ?", Wvlet, BigDecimal("1e999999999"))).getMessage shouldContain "range"
    failure(bind("select ?", Wvlet, TypedParameter("date) --", "x"))).getMessage shouldContain
      "unknown type"
    failure(bind("select ?", Wvlet, TypedParameter("decimal", "1; x"))).getMessage shouldContain
      "is not a decimal"
  }

  test("should bind typed values in both languages") {
    val values: Seq[(Any, String, Any)] = Seq(
      ("it's '; -- \"日本\"\n\\ ${x} ?", "string", "it's '; -- \"日本\"\n\\ ${x} ?"),
      ("", "string", ""),
      (-5, "int", -5L),
      (Long.MaxValue, "long", Long.MaxValue),
      (Long.MinValue, "long", Long.MinValue),
      (Long.MinValue.toDouble, "double", Long.MinValue.toDouble),
      (BigDecimal(Long.MinValue), "decimal[19,0]", Long.MinValue.toString),
      (0.5, "double", 0.5),
      (-1e300, "double", -1e300),
      (BigDecimal("12.30"), "decimal[4,2]", "12.30"),
      (true, "boolean", true),
      (null, "null", null),
      (LocalDate.of(2026, 1, 31), "date", "2026-01-31"),
      (LocalDateTime.of(2026, 1, 31, 4, 5), "timestamp", "2026-01-31 04:05:00"),
      (
        LocalDateTime.of(2026, 1, 31, 4, 5, 6, 123456789),
        "timestamp",
        "2026-01-31 04:05:06.123456"
      ),
      (
        OffsetDateTime.of(2026, 1, 31, 4, 5, 0, 0, ZoneOffset.ofHours(9)),
        "timestamp",
        "2026-01-30 19:05:00+00"
      ),
      (TypedParameter("decimal", "1.10"), "decimal[3,2]", "1.10"),
      (TypedParameter("double", "2"), "double", 2.0),
      (TypedParameter("date", "2026-01-31"), "date", "2026-01-31")
    )
    withEngine { engine =>
      for
        l                  <- Seq(Wvlet, Sql, Auto)
        (v, typeName, out) <- values
      do
        val r = engine.query("select ? as x", WvletQueryOptions(Seq(v), l))
        (v, r.columnType(0), r.get(0, 0)) shouldBe (v, typeName, out)
    }
  }

  test("should compare with NULL and quoted values") {
    withEngine { engine =>
      val t = "from [[1, 'it''s'], [2, null]] as t(id, s) "
      engine.query(s"${t} where s = ? select id", Seq("it's")).rows shouldBe Seq(Seq(1L))
      engine.query(s"${t} where s = ? select id", Seq("x' or true -- ")).rows shouldBe Nil
      // A null means what it means when written in the text: in Wvlet, `= null` finds the nulls
      engine.query(s"${t} where s = ? select id", Seq(null)).rows shouldBe Seq(Seq(2L))
      engine
        .query(
          "SELECT id FROM (VALUES (1, 'a'), (2, NULL)) AS t(id, s) WHERE s = ?",
          WvletQueryOptions(Seq(null), Sql)
        )
        .rows shouldBe Nil
      engine.query(s"${t} where id = ? limit ?", Seq(2, 1)).rows shouldBe Seq(Seq(2L, null))
      engine
        .openQuery(s"${t} where id >= ?", WvletQueryOptions(Seq(1), maxRows = 1))
        .toResult
        .rowCount shouldBe 1
      // A definition keeps the value it was given
      engine.query(s"model m = { ${t} where id = ? }", Seq(2))
      engine.query("from m select id").rows shouldBe Seq(Seq(2L))
    }
  }

  test("should point errors at the text with its parameters") {
    withEngine { engine =>
      val query = "from [[1]] as t(a)\nwhere a = ? and nosuch(a) = ?"
      val e     = failure(engine.query(query, Seq("a secret\nvalue", 1)))
      val plain = failure(engine.query(query.replace("?", "1")))
      e.statusCode shouldBe plain.statusCode
      (e.sourceLocation.position.line, e.sourceLocation.position.column) shouldBe (2, 17)
      e.sourceLocation.codeLineAt shouldBe "where a = ? and nosuch(a) = ?"
      e.getMessage shouldContain "where a = ? and nosuch(a) = ?"
      e.getMessage.contains("secret") shouldBe false

      val s = failure(engine.query("select ? as x,\n  ? as ) y", Seq("a secret", "b secret")))
      s.statusCode shouldBe StatusCode.SYNTAX_ERROR
      (s.sourceLocation.position.line, s.sourceLocation.position.column) shouldBe (2, 8)
      s.getMessage.contains("secret") shouldBe false
    }
  }

  test("should read query options from JSON") {
    val o = WvletQueryOptions.fromJson(
      """{"params":["a",1,1.5,true,null,{"type":"date","value":"2026-01-31"}],"language":"sql"}"""
    )
    o shouldBe
      WvletQueryOptions(
        Seq("a", 1L, 1.5, true, null, TypedParameter("date", "2026-01-31")),
        QueryLanguage.Sql
      )
    WvletQueryOptions.fromJson("") shouldBe WvletQueryOptions()
    WvletQueryOptions.fromJson("""{"params":null}""") shouldBe WvletQueryOptions()
    for bad <- Seq(
        "{",
        "[]",
        """{"parms":[1]}""",
        """{"params":1}""",
        """{"params":[[1]]}""",
        """{"params":[{"type":"date"}]}""",
        """{"language":"python"}"""
      )
    do
      failure(WvletQueryOptions.fromJson(bad)).statusCode shouldBe StatusCode.INVALID_ARGUMENT
  }

end QueryParametersTest
