package wvlet.lang.connector

import wvlet.lang.catalog.Catalog
import wvlet.lang.catalog.Catalog.TableName
import wvlet.lang.catalog.LazyCatalog
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.connector.trino.TrinoConfig
import wvlet.lang.connector.trino.TrinoConnector
import wvlet.lang.model.DataType
import wvlet.uni.test.UniTest

/** Tables of a catalog of the server other than the active one */
class OtherCatalogTableTest extends UniTest:

  private def table(catalog: String, columns: String*) = Catalog.TableDef(
    TableName(Some(catalog), Some("sales"), "orders"),
    columns.toList.map(Catalog.TableColumn(_, DataType.LongType))
  )

  private val tables = List(table("hive", "a"), table("iceberg", "id", "amount"))

  private val server =
    new TrinoConnector(TrinoConfig("hive", "sales", "localhost"), WorkEnv(".")):
      override def sharedCatalogKey: Option[String]               = None
      override def listTableDefs(catalog: String, schema: String) = tables.filter(t =>
        t.tableName.catalog.contains(catalog) && t.tableName.schema.contains(schema)
      )
      override def getTableDef(catalog: String, schema: String, name: String) =
        if catalog == "down" then
          throw IllegalStateException("not reachable")
        listTableDefs(catalog, schema).find(_.name == name)

  private val catalog = server.getCatalog("hive", "sales")

  private def sqlOf(query: String): String =
    val compiler = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = DBType.Trino))
    compiler.setDefaultCatalog(LazyCatalog("hive", DBType.Trino, () => catalog))
    compiler.setDefaultSchema("sales")
    val unit   = CompilationUnit.fromWvletString(query)
    val result = compiler.compileSingleUnit(unit)
    result.reportAllErrors
    GenSQL.generateSQL(unit)(using result.context)

  private val rows = "from [[1, 2]] as t(id, amount)\n"

  test("append to and merge into a table that exists") {
    for name <- List("iceberg.sales.orders", "HIVE.sales.orders") do
      val sql = sqlOf(s"${rows}append to ${name}")
      sql.toLowerCase shouldContain "insert into"
      sql.toLowerCase.contains("create table") shouldBe false
    val declared =
      """table orders in iceberg.sales = {
        |  id: long
        |  amount: long
        |}
        |""".stripMargin
    for query <- List(
        s"${rows}append to iceberg.sales.orders on id",
        s"${declared}${rows}append to iceberg.sales.orders on id"
      )
    do
      val sql = sqlOf(query)
      sql shouldContain "merge into iceberg.sales.orders"
      sql.contains("create table") shouldBe false
  }

  test("create a new table, but not when its catalog can't be asked") {
    sqlOf(s"${rows}append to iceberg.sales.new_orders") shouldContain "create table"
    intercept[IllegalStateException](sqlOf(s"${rows}append to down.sales.orders"))
    // Its columns are unknown until the query runs
    sqlOf("from down.sales.orders") shouldContain "down.sales.orders"
  }

  test("read the columns of the catalog that the name gives") {
    sqlOf("from iceberg.sales.orders exclude id") shouldContain "amount"
    sqlOf("from hive.sales.orders add a + 1 as b") shouldContain "a + 1"
  }

end OtherCatalogTableTest
