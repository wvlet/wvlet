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
import wvlet.lang.compiler.CompiledText
import wvlet.lang.compiler.SmallStack
import wvlet.lang.compiler.TextMutator
import wvlet.uni.test.UniTest

/**
  * Any text must parse or end in a syntax error, soon. A fixed seed keeps this run the same for
  * every pull request; `.github/workflows/fuzz.yml` runs longer with fresh seeds. See
  * design/testing.md
  */
class ParserFuzzTest extends UniTest:

  override protected def fuzzConfig = super
    .fuzzConfig
    .withSeed(1)
    .withSlowInputMillis(CompiledText.slowInputMillis)
    .withCorpusDir("wvlet-lang/src/test/resources/fuzz")

  private def specs(extension: String, maxSize: Long = 3000): List[String] =
    TextMutator.specs(extension, List("spec"), maxSize).toList

  private lazy val wvSpecs  = specs(".wv")
  private lazy val sqlSpecs = specs(".sql")

  /** The most frequent words of the texts, and what a scanner treats in a special way */
  private def dictionary(texts: List[String]): List[String] =
    val words = texts
      .flatMap(_.split("[^A-Za-z_]+"))
      .filter(_.length > 1)
      .groupBy(identity)
      .toList
      .sortBy((w, uses) => (-uses.size, w))
      .take(300)
      .map(_._1)
    words ++ List("(", ")", "[", "]", "{", "}", "'", "\"", "`", "${", "s\"", "sql\"", "\"\"\"") ++
      List("--", "---", "/*", "*/", "->", "=>", ":", "::", ";", ",", ".", "..", "|", "||", "\\") ++
      List(
        "\n",
        "\r",
        "\u0000",
        "\u001a",
        "\u3000",
        "😀",
        "1e",
        "0x",
        "1_0",
        "99999999999999999999"
      )

  /** Reads the text as an editor does, then as a run does */
  private def parse(unit: => CompilationUnit): Unit =
    ParserPhase.parseIntact(unit).errors.filterNot(PrintedSql.isUserError).foreach(e => throw e)
    ParserPhase.parseOnly(unit)

  test("should end any .wv text in a plan or a syntax error") {
    fuzzString("wv-parse")
      .withSeeds(wvSpecs*)
      .withDictionary(dictionary(wvSpecs)*)
      .withExpectedCases {
        case e if PrintedSql.isUserError(e) =>
      } { s =>
        parse(CompilationUnit.fromWvletString(s))
      }
  }

  test("should end any SQL text in a plan or a syntax error") {
    fuzzString("sql-parse")
      .withSeeds(sqlSpecs*)
      .withDictionary(dictionary(sqlSpecs)*)
      .withExpectedCases {
        case e if PrintedSql.isUserError(e) =>
      } { s =>
        parse(CompilationUnit.fromSqlString(s))
      }
  }

  test("should end any type name in a type or a syntax error") {
    val types = List(
      "array(map(varchar,decimal(10,2)))",
      "row(a int, \"b c\" string)",
      "struct<a:int>",
      "timestamp(3) with time zone",
      "int[][3]"
    )
    fuzzString("type-parse")
      .withSeeds(types*)
      .withDictionary(dictionary(types)*)
      .withExpectedCases {
        case e if PrintedSql.isUserError(e) =>
      } { s =>
        DataTypeParser.parse(s)
      }
  }

  test("should read any text as Markdown") {
    val doc =
      """# a
        |
        |- b
        |  - c
        |
        |```sql
        |select
        |```
        |
        || a | b |
        ||---|---|
        || 1 | 2 |
        |
        |> q *e* **s** [l](u) ![i](u)
        |1. x
        |""".stripMargin
    fuzzString("markdown-parse")
      .withSeeds(doc)
      .withDictionary("#", "```", "|", "- ", "1. ", "> ", "**", "[", "](", "![", "\n", "\t") { s =>
        MarkdownParser(CompilationUnit.fromWvletString(s)).parse()
      }
  }

  private def failOn(result: PrintedSql.Result): Unit =
    result match
      case PrintedSql.Problem(kind, detail) =>
        fail(s"${kind}\nin the printed text:\n${detail}")
      case _ =>

  test("should print a .wv text so that it reads as the same query, with its comments") {
    fuzzString("wv-print")
      .withSeeds(wvSpecs*)
      .withDictionary(dictionary(wvSpecs)*) { s =>
        failOn(PrintedWvlet.problemOf(CompilationUnit.fromWvletString(s)))
      }
  }

  test("should convert SQL to Wvlet that reads as the same query, with its comments") {
    fuzzString("sql-convert")
      .withSeeds(sqlSpecs*)
      .withDictionary(dictionary(sqlSpecs)*) { s =>
        failOn(PrintedWvlet.problemOf(CompilationUnit.fromSqlString(s)))
      }
  }

  test("should print SQL so that it reads as the same query") {
    fuzzString("sql-print")
      .withSeeds(sqlSpecs*)
      .withDictionary(dictionary(sqlSpecs)*) { s =>
        failOn(PrintedSql.problemOf(s))
      }
  }

  private def printsSpecs(extension: String, atLeast: Int)(
      problemOf: String => PrintedSql.Result
  ): Unit =
    val results = specs(extension, maxSize = Long.MaxValue).map(problemOf)
    results.collect { case p: PrintedSql.Problem =>
      s"${p.kind}\n${p.detail}"
    } shouldBe Nil
    // The others are rejected, or have no form in Wvlet
    results.count(_ == PrintedSql.Fine) >= atLeast shouldBe true

  test("should print the SQL specs so that they read as the same queries") {
    printsSpecs(".sql", atLeast = 230)(PrintedSql.problemOf)
  }

  test("should format the .wv specs so that they read as the same queries, and the same twice") {
    printsSpecs(".wv", atLeast = 650) { s =>
      PrintedWvlet.problemOf(CompilationUnit.fromWvletString(s), isStrict = true)
    }
  }

  test("should convert the SQL specs to Wvlet that reads as the same queries") {
    printsSpecs(".sql", atLeast = 225) { s =>
      PrintedWvlet.problemOf(CompilationUnit.fromSqlString(s))
    }
  }

  private def errorOf(text: String, unit: String => CompilationUnit): Throwable =
    SmallStack.errorOf(text)(parse(unit(text)))

  private def nested(open: String, inner: String, close: String): Int => String =
    n => s"${open * n}${inner}${close * n}"

  private val levels = 20000

  private def rejectsDeep(unit: String => CompilationUnit)(texts: (Int => String)*): Unit = texts
    .foreach { text =>
      errorOf(text(50), unit) match
        case null =>
        case e    =>
          fail(s"50 levels of ${text(1)} should parse: ${e.getMessage}")
      errorOf(text(levels), unit) match
        case e: WvletLangException =>
          e.statusCode shouldBe StatusCode.SYNTAX_ERROR
          e.getMessage shouldContain "Max expression depth limit"
        case other =>
          fail(s"${levels} levels of ${text(1)} should be a syntax error, not ${other}")
    }

  private def acceptsLong(unit: String => CompilationUnit)(texts: String*): Unit = texts.foreach {
    text =>
      val e = errorOf(text, unit)
      if e != null && !CompiledText.needsMoreStack(e) then
        fail(s"${text.take(40)}... should parse, but: ${e}")
  }

  test("should reject a .wv text nested too deeply") {
    rejectsDeep(CompilationUnit.fromWvletString(_))(
      n => s"select ${nested("(", "1", ")")(n)}",
      n => s"select ${nested("[", "1", "]")(n)}",
      n => s"select ${nested("{a:", "1", "}")(n)}",
      n => s"select ${nested("f(", "1", ")")(n)}",
      n => s"select ${"case when a then " * n}1",
      n => s"select ${nested("s\"${", "1", "}\"")(n)}",
      n => s"select ${"- " * n}1",
      n => s"select ${"if a then 1 else " * n}1",
      n => s"select f(${"x -> " * n}1)",
      n => s"def f(x: ${nested("array[", "int", "]")(n)}): int = 1",
      n => s"flow f = { stage a = from t stage b if ${nested("(", "a.done", ")")(n)} = from a }",
      n => s"from t ${nested("debug { ", "count", " }")(n)}",
      nested("from {", "from t", "}"),
      nested("for x in t { ", "from t", " }")
    )
  }

  test("should reject a SQL text nested too deeply") {
    rejectsDeep(CompilationUnit.fromSqlString(_))(
      n => s"select ${nested("(", "1", ")")(n)}",
      n => s"select ${nested("array[", "1", "]")(n)}",
      n => s"select ${nested("f(", "1", ")")(n)}",
      n => s"select ${nested("case when a then ", "1", " end")(n)}",
      n => s"select ${"- " * n}1",
      n => s"select ${"not " * n}true",
      n => s"select * from ${nested("(", "t join u on a = b", ")")(n)}",
      nested("select * from (", "select 1", ")"),
      nested("(", "select 1", ")"),
      nested("with a as (", "select 1", ") select 1")
    )
  }

  test("should reject a type nested too deeply") {
    val e = intercept[WvletLangException] {
      DataTypeParser.parse(nested("array(", "int", ")")(levels))
    }
    e.getMessage shouldContain "nested deeper than 1000 levels"
  }

  test("should accept a long text without deep nesting") {
    acceptsLong(CompilationUnit.fromWvletString(_))(
      s"select 1${", 1" * levels}",
      s"select 1${" + 1" * levels}",
      s"-- comment\nselect 1${" + 1" * levels} -- comment",
      s"select f(1${", 1" * levels})",
      s"select [1${", 1" * levels}]",
      s"from t select a${".b" * levels}",
      s"from t select a${"[1]" * levels}",
      s"from t where a${" and a" * levels}",
      s"from t where a${" = a" * levels}",
      s"from t where a in (1${", 1" * levels})",
      s"from t${"\nwhere a" * levels}",
      s"from t${"\njoin u on a = b" * levels}",
      s"${"with a as { from t }\n" * levels}from a",
      s"table t = {\n${"  a: int\n" * levels}}",
      s"${"-- a\n" * levels}select 1",
      s"from t order by a${", a" * levels}",
      s"from t group by a${", a" * levels}",
      s"from t exclude a${", a" * levels}",
      s"from t rename a as b${", a as b" * levels}",
      s"from t unpivot v for m in (a${", a" * levels})",
      s"from t select sum(a) over (partition by a${", a" * levels})",
      s"from t as u(a${", a" * levels})",
      s"def f(a: int${", a: int" * levels}): int = 1"
    )
    acceptsLong(CompilationUnit.fromSqlString(_))(
      s"select a from t group by a${", a" * levels}",
      s"select a from t group by rollup (a${", a" * levels})",
      s"select a from t group by grouping sets (a${", (a)" * levels})",
      s"select a from t order by a${", a" * levels}",
      s"select a from t as u(a${", a" * levels})",
      s"insert into t (a${", a" * levels}) select 1",
      s"select * from t join u using (a${", a" * levels})",
      s"update t set a = 1${", a = 1" * levels}",
      s"create table t (a int${", a int" * levels})",
      s"select 1${", 1" * levels}",
      s"select a in (1${", 1" * levels})",
      s"-- comment\nselect 1${" + 1" * levels} -- comment",
      s"select 1${" union all select 1" * levels}",
      s"values (1)${", (1)" * levels}",
      s"${"-- a\n" * levels}select 1"
    )
  }

  test("should find an error in a long line soon") {
    // Would take minutes if each token searched the rest of the line
    val e = errorOf(s"from (${"from (" * 100000}", CompilationUnit.fromWvletString(_))
    e.getMessage shouldContain "SYNTAX_ERROR"
  }

end ParserFuzzTest
