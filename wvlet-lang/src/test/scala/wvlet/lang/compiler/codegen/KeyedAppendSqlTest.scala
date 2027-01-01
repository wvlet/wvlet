package wvlet.lang.compiler.codegen

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.Catalog
import wvlet.lang.catalog.InMemoryCatalog
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.codegen.SqlTemplate.*
import wvlet.lang.model.DataType
import wvlet.uni.test.UniTest

/** The MERGE of `append to <table> on <keys>` */
class KeyedAppendSqlTest extends UniTest:

  private def sqlOf(wv: String, dbType: DBType = DBType.DuckDB): String =
    val catalog = InMemoryCatalog("c", Nil, dbType)
    catalog.createSchema(Catalog.TableSchema(Some("c"), "s"), Catalog.CreateMode.FAIL_IF_EXISTS)
    catalog.createTable(
      Catalog.TableDef(
        Catalog.TableName(Some("c"), Some("s"), "t"),
        Seq(
          Catalog.TableColumn("id", DataType.LongType),
          Catalog.TableColumn("name", DataType.StringType),
          Catalog.TableColumn("z", DataType.LongType)
        )
      ),
      Catalog.CreateMode.FAIL_IF_EXISTS
    )
    val compiler = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = dbType))
    compiler.setDefaultCatalog(catalog)
    compiler.setDefaultSchema("s")
    val unit   = CompilationUnit.fromWvletString(wv)
    val result = compiler.compileSingleUnit(unit)
    GenSQL.generateSQL(unit)(using result.context)

  test("fill the listed columns in order") {
    val sql = sqlOf("from [[1, 'a']] as r(x, y) append to t(id, name) on id")
    sql shouldContain "as src(id, name) on t.id = src.id"
    sql shouldContain "update set name = src.name"
    sql shouldContain "insert (id, name) values (src.id, src.name)"
  }

  test("check a column list") {
    for (wv, message) <- List(
        "from [[1, 'a', 2]] as r(x, y, w) append to t(id, name) on id" ->
          "2 target columns are given but the appended rows have 3",
        "from [['a']] as r(x) append to t(name) on id" -> "not found in the column list"
      )
    do
      intercept[WvletLangException](sqlOf(wv)).getMessage shouldContain message
    // Hive has no column names in the alias of a subquery
    sqlOf("from [[1, 'a']] as r(id, name) append to t(id, name) on id", DBType.Hive) shouldContain
      "as src on t.id = src.id"
    intercept[WvletLangException](
      sqlOf("from [[1, 'a']] as r(x, y) append to t(id, name) on id", DBType.Hive)
    ).getMessage shouldContain "Hive can't rename"
  }

  test("write every column of rows that may have more than their aliases") {
    sqlOf(
      "from sql\"select 1 as a, 'x' as b, 2 as z\" as r(id, name) append to t on id"
    ) shouldContain "insert (id, name, z)"
  }

  test("leave out the columns that the rows don't have") {
    sqlOf("from [[1, 'a']] as r(id, name) append to t on id") shouldContain
      "insert (id, name) values (src.id, src.name)"
  }

  test("report a column that the table doesn't have") {
    for (rows, missing) <- List(
        "[[1, 'a']] as r(id, nme)"                -> "nme",
        "[[1, 'a', 2, 'x']] as r(id, name, z, w)" -> "w"
      )
    do
      val e = intercept[WvletLangException](sqlOf(s"from ${rows} append to t on id"))
      e.statusCode shouldBe StatusCode.COLUMN_NOT_FOUND
      e.getMessage shouldContain s"has no column ${missing} (columns: id, name, z)"
    // The clauses of a merge can read such a column
    sqlOf(
      "from [[1, 'a', 2, 'x']] as r(id, name, z, w) append to t on id " +
        "when matched and new.w = 'x' then delete"
    ) shouldContain "new.w = 'x'"
  }

  test("find a key column in another case") {
    val sql = sqlOf("from [[1, 'a', 2]] as r(id, name, z) append to t on ID")
    sql shouldContain "on t.id = src.id"
    sql shouldContain "update set name = src.name, z = src.z"
    intercept[WvletLangException](sqlOf("from [[1]] as r(id) append to t on ix"))
      .getMessage shouldContain "Key column(s) ix not found"
  }

  test("keep the lines of SQL text that start with a bar") {
    val sql = sqlOf(
      "from sql\"\"\"select 1 as id, 'a'\n  || 'b' as name, 2 as z\"\"\" append to t on id"
    )
    sql shouldContain "\n  || 'b' as name"
    val arg = "1\n|2"
    sql"""a ${arg} | b
         |c""" shouldBe "a 1\n|2 | b\nc"
  }

end KeyedAppendSqlTest
