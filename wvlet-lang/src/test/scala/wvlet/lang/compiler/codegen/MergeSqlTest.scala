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
import wvlet.lang.model.DataType
import wvlet.uni.test.UniTest

/** The MERGE of `append to <table> on <keys> when ...` */
class MergeSqlTest extends UniTest:

  private def sqlOf(wv: String): String =
    val catalog = InMemoryCatalog("c", Nil, DBType.DuckDB)
    catalog.createSchema(Catalog.TableSchema(Some("c"), "s"), Catalog.CreateMode.FAIL_IF_EXISTS)
    catalog.createTable(
      Catalog.TableDef(
        Catalog.TableName(Some("c"), Some("s"), "t"),
        Seq(
          Catalog.TableColumn("id", DataType.LongType),
          Catalog.TableColumn("n", DataType.LongType)
        )
      ),
      Catalog.CreateMode.FAIL_IF_EXISTS
    )
    val compiler = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = DBType.DuckDB))
    compiler.setDefaultCatalog(catalog)
    compiler.setDefaultSchema("s")
    val unit   = CompilationUnit.fromWvletString(wv)
    val result = compiler.compileSingleUnit(unit)
    GenSQL.generateSQL(unit)(using result.context)

  private def merge(value: String, name: String): String =
    s"""val ${name} = ${value}
       |from [[1, 2]] as r(id, n)
       |append to t on id
       |  when matched and new.n < ${name} then delete
       |  when matched then update n = t.n + ${name}""".stripMargin

  test("bind vals in the clauses of a merge") {
    val sql = sqlOf(merge("10", "cutoff"))
    sql shouldContain "__wv_new.n < 10 then delete"
    sql shouldContain "__wv_t.n + 10"
  }

  test("refuse a val with the name of a column of the table") {
    intercept[WvletLangException](sqlOf(merge("10", "n"))).statusCode shouldBe
      StatusCode.INVALID_ARGUMENT
  }

  test("call methods on the columns of both rows") {
    val sql = sqlOf("""from [[1, 'a']] as r(id, n)
        |append to t on id
        |  when matched and new.n.upper = 'B' then update n = t.n.abs
        |  when unmatched then insert id = new.id, n = new.n.length""".stripMargin)
    sql shouldContain "upper(__wv_new.n) = 'B'"
    sql shouldContain "abs(__wv_t.n)"
    sql shouldContain "length(__wv_new.n)"
  }

  test("call methods on the columns of a table with the name of a model in the query") {
    sqlOf("""model t = { from [['x']] as r(n) }
        |from [[1, 2]] as r(id, n)
        |append to s.t on id
        |  when matched then update n = t.n.abs""".stripMargin) shouldContain "abs(__wv_t.n)"
  }

end MergeSqlTest
