package wvlet.lang.compiler

import wvlet.lang.compiler.codegen.CodeFormatterConfig
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.compiler.codegen.SqlGenerator
import wvlet.lang.compiler.parser.WvletParser

/** Turns the queries of a test class into SQL */
trait SqlPrinting:
  /** The SQL of a compiled query. An error of the compilation fails the test */
  protected def generateSQL(wv: String, dbType: DBType = DBType.DuckDB): String =
    val compiler = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = dbType))
    val unit     = CompilationUnit.fromWvletString(wv)
    val result   = compiler.compileSingleUnit(unit)
    result.reportAllErrors
    GenSQL.generateSQL(unit)(using result.context)

  /** The SQL of a query that is only parsed: names and types stay unresolved */
  protected def printSQL(wv: String, dbType: DBType = DBType.DuckDB): String =
    val plan = WvletParser(CompilationUnit.fromWvletString(wv)).parse()
    SqlGenerator(CodeFormatterConfig(sqlDBType = dbType)).print(plan)

end SqlPrinting
