package wvlet.lang.compiler.codegen

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.parser.SqlParser
import wvlet.uni.test.UniTest

/** A name of SQL with a backquote and a double quote, which no quotes of Wvlet can hold */
class NameWithBothQuotesTest extends UniTest:
  private def toWvlet(sql: String): String =
    val unit      = CompilationUnit.fromSqlString(sql)
    given Context = Context.testGlobalContext(".").getContextOf(unit)
    WvletGenerator(CodeFormatterConfig(), fromSQL = true).print(SqlParser(unit).parse())

  private val name = "\"x`\"\"y\""

  for (place, sql) <- List(
      "a column"            -> s"select ${name} from t",
      "a column of a table" -> s"select t.${name} from t",
      "a field of a column" -> s"select a.${name}.c from t",
      "a table"             -> s"select * from ${name}",
      "a table of a schema" -> s"select * from s.${name}",
      "an alias"            -> s"select a as ${name} from t",
      "a type in a type"    -> "select cast(a as f(row(x t\"`\"))) from t",
      "a map key"           -> s"select map {${name}: 1}",
      "a named argument"    -> s"select f(${name} => 1)",
      "a with query"        -> s"with ${name} as (select 1) select * from ${name}"
    )
  do
    test(s"should refuse to convert ${place} with both quotes in its name") {
      val e = intercept[WvletLangException](toWvlet(sql))
      e.statusCode shouldBe StatusCode.NOT_IMPLEMENTED
      e.getMessage shouldContain "which has a backquote"
    }

  for (place, sql) <- List(
      // In quotes, it would be a string
      "a map key"        -> "select map {\"a`b\": 1} from t",
      "a named argument" -> "select f(\"a`b\" => 1)"
    )
  do
    test(s"should refuse to convert ${place} with a backquote in its name") {
      intercept[WvletLangException](toWvlet(sql)).statusCode shouldBe StatusCode.NOT_IMPLEMENTED
    }

  test("should convert names with one kind of quotes") {
    toWvlet("select t.\"x\"\"y\" from t") shouldContain "t.`x\"y`"
  }

end NameWithBothQuotesTest
