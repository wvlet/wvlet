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

end ColumnNameCaseTest
