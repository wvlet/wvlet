package wvlet.lang.compiler.typer

import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.uni.test.UniTest

/** Names of columns are read in any case, as the engines do */
class ColumnNameCaseTest extends UniTest:
  private def sqlOf(wv: String): String =
    val compiler = Compiler(CompilerOptions(workEnv = WorkEnv(".")))
    val unit     = CompilationUnit.fromWvletString(wv)
    val result   = compiler.compileSingleUnit(unit)
    GenSQL.generateSQL(unit)(using result.context).replaceAll("\\s+", " ")

  test("give a column its type in another case") {
    sqlOf("from [['a', 'b']] as t(Name, Suffix) select name + suffix as x") shouldContain "concat("
    sqlOf("from [[1.7::double]] as t(X) select x.to_int as y") shouldContain "trunc(x)"
  }

  test("give a column of a relation or a struct its type in another case") {
    sqlOf("from [[1.7::double]] as t(X) select t.x.to_int as y") shouldContain "trunc(t.x)"
    sqlOf("from [[1.7::double]] as t(X) select _.x.to_int as y") shouldContain "trunc("
    sqlOf("from [[{X: 1.7::double}]] as t(s) select s.x.to_int as y") shouldContain "trunc(s.x)"
  }

  test("prefer the column with the same case") {
    sqlOf("from [['a', 1.7::double]] as t(X, x) select x.to_int as y") shouldContain "trunc(x)"
  }

  test("read grouped columns and keys in another case") {
    // The key x is a string, and the aggregate reads the column X
    sqlOf(
      "from [[1.7::double]] as t(X) group by X::string as x agg X.max.to_int as m"
    ) shouldContain "trunc(max(X))"
    sqlOf("from [['a']] as t(Name) group by t.name select t.name + 'b' as n") shouldContain
      "concat("
  }

  test("prefer a model's parameter to a column in another case") {
    sqlOf("""model m(limit_of: double) = {
        |  from [['a']] as t(Limit_Of) select limit_of.to_int as x
        |}
        |from m(1.7::double)""".stripMargin) shouldContain "trunc("
  }

  test("read a field of a struct instead of calling a function of the name") {
    sqlOf("from [[{Max: 1.7::double}]] as t(s) select s.max.to_int as y") shouldContain
      "trunc(s.max)"
  }

end ColumnNameCaseTest
