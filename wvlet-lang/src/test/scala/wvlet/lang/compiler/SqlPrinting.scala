package wvlet.lang.compiler

import wvlet.lang.catalog.Catalog
import wvlet.lang.catalog.InMemoryCatalog
import wvlet.lang.compiler.codegen.CodeFormatterConfig
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.compiler.codegen.SqlGenerator
import wvlet.lang.compiler.parser.WvletParser
import wvlet.lang.model.DataType

/** Turns the queries of a test class into SQL */
trait SqlPrinting:
  /** The context of a compiled unit. An error of the compilation fails the test */
  protected def compile(unit: CompilationUnit, dbType: DBType): Context =
    val compiler = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = dbType))
    val result   = compiler.compileSingleUnit(unit)
    result.reportAllErrors
    result.context

  /** The SQL of a compiled unit */
  protected def generateSQL(unit: CompilationUnit, dbType: DBType): String =
    GenSQL.generateSQL(unit)(using compile(unit, dbType))

  /** The SQL of a compiled query */
  protected def generateSQL(wv: String, dbType: DBType = DBType.DuckDB): String = generateSQL(
    CompilationUnit.fromWvletString(wv),
    dbType
  )

  /** The SQL of a compiled unit in one line, without comments */
  protected def generateLine(unit: CompilationUnit, dbType: DBType): String = generateSQL(
    unit,
    dbType
  ).linesIterator.filterNot(_.startsWith("--")).map(_.trim).mkString(" ")

  /** The SQL of a compiled query in one line, without comments */
  protected def generateLine(wv: String, dbType: DBType): String = generateLine(
    CompilationUnit.fromWvletString(wv),
    dbType
  )

  /** The SQL of a query that is compiled with a file of definitions */
  protected def generateSQL(definitions: String, query: String, dbType: DBType): String =
    val unit     = CompilationUnit.fromWvletString(query)
    val compiler = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = dbType))
    val result   = compiler.compileMultipleUnits(
      List(CompilationUnit.fromWvletString(definitions)),
      unit
    )
    GenSQL.generateSQL(unit)(using result.context)

  /** The SQL of a query whose catalog has a table t of the columns in the default schema */
  protected def generateSQLWithTable(
      wv: String,
      dbType: DBType,
      columns: (String, DataType)*
  ): String =
    val catalog = InMemoryCatalog("c", Nil, dbType)
    catalog.createSchema(Catalog.TableSchema(Some("c"), "s"), Catalog.CreateMode.FAIL_IF_EXISTS)
    catalog.createTable(
      Catalog.TableDef(
        Catalog.TableName(Some("c"), Some("s"), "t"),
        columns.map((name, tpe) => Catalog.TableColumn(name, tpe))
      ),
      Catalog.CreateMode.FAIL_IF_EXISTS
    )
    val compiler = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = dbType))
    compiler.setDefaultCatalog(catalog)
    compiler.setDefaultSchema("s")
    val unit   = CompilationUnit.fromWvletString(wv)
    val result = compiler.compileSingleUnit(unit)
    GenSQL.generateSQL(unit)(using result.context)

  /** The SQL of a query that is only parsed: names and types stay unresolved */
  protected def printSQL(wv: String, dbType: DBType = DBType.DuckDB): String =
    val plan = WvletParser(CompilationUnit.fromWvletString(wv)).parse()
    SqlGenerator(CodeFormatterConfig(sqlDBType = dbType)).print(plan)

end SqlPrinting
