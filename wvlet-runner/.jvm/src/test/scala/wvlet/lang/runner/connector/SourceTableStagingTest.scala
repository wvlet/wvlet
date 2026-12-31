package wvlet.lang.runner.connector

import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.Name
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.connector.duckdb.DuckDBConnector
import wvlet.lang.connector.hive.HiveConfig
import wvlet.lang.connector.hive.HiveConnector
import wvlet.lang.connector.trino.TrinoConfig
import wvlet.lang.connector.trino.TrinoConnector
import wvlet.lang.model.DataType
import wvlet.lang.model.DataType.NamedType
import wvlet.uni.test.UniTest

class SourceTableStagingTest extends UniTest:

  private val table = List("lake", "sales", "orders")

  test("should name a table with its catalog, unless the engine has no names for catalogs") {
    val hive  = HiveConnector(HiveConfig("localhost"), WorkEnv())
    val trino = TrinoConnector(TrinoConfig("lake", "sales", "localhost:1"), WorkEnv())
    SourceTableStaging.selectAll(hive, table) shouldBe "select * from `sales`.`orders`"
    SourceTableStaging.selectAll(hive, List("orders")) shouldBe "select * from `orders`"
    SourceTableStaging.selectAll(trino, table) shouldBe """select * from "lake"."sales"."orders""""
  }

  /** The rows of `sql` over a table `t` in DuckDB, copied from JSON `rows` with these types */
  private def queryCopied(rows: Iterator[String], types: (String, String)*)(
      sql: String
  ): List[List[String]] =
    given QueryProgressMonitor = QueryProgressMonitor.noOp
    val db                     = DuckDBConnector(WorkEnv())
    try
      val fields = types.map((n, t) => NamedType(Name.termName(n), DataType.parse(t)))
      SourceTableStaging.loadJsonRows(db, "duckdb", "t", rows, fields)
      db.runQuery(sql) { rs =>
        val n   = rs.getMetaData.getColumnCount
        val all = List.newBuilder[List[String]]
        while rs.next() do
          all += (1 to n).map(rs.getString).toList
        all.result()
      }
    finally
      db.close()

  test("should copy values with the declared types, from numbers or text") {
    val fields = Seq(
      "price" -> "decimal(10,2)",
      "n"     -> "long",
      "ok"    -> "boolean",
      "day"   -> "string"
    )
    val rows = Seq(
      List(
        """{"price": "9.00", "n": 9, "ok": true, "day": "2024-01-02"}""",
        """{"price": "100.50", "n": 100, "ok": null, "day": "2024-01-03"}"""
      ),
      // As from Trino
      List(
        """{"price": "9.00", "n": "9", "ok": "true", "day": "2024-01-02"}""",
        """{"price": "100.50", "n": "100", "ok": null, "day": "2024-01-03"}"""
      )
    )
    for r <- rows do
      queryCopied(r.iterator, fields*)(
        "select max(price), sum(price), max(n), bool_and(ok), max(day), count(*) filter (day like '2024%') from t"
      ) shouldBe List(List("100.50", "109.50", "100", "true", "2024-01-03", "2"))
  }

  test("should copy text that looks like dates in all but the last row") {
    val dates = Iterator.fill(300000)("""{"day": "2024-01-02"}""")
    queryCopied(dates ++ Iterator("""{"day": "unknown"}"""), "day" -> "string")(
      "select min(day), max(day) from t"
    ) shouldBe List(List("2024-01-02", "unknown"))
  }

  test("should copy columns without a value, and by their names in the rows") {
    queryCopied(
      Iterator("""{"ID": 1, "note": null, "tags": ["a", "b"], "extra": 2}"""),
      "id"      -> "int",
      "note"    -> "string",
      "tags"    -> "array(string)",
      "missing" -> "long"
    )("describe t").map(_.take(2)) shouldBe
      List(
        List("ID", "INTEGER"),
        List("note", "VARCHAR"),
        List("tags", "VARCHAR[]"),
        List("missing", "BIGINT"),
        List("extra", "BIGINT")
      )
  }

  test("should copy integers of 128 bits, and lists of dates in any format") {
    val row =
      """{"h": 99999999999999999999, "us": ["01-02-2024"], "iso": ["2024-01-02"], "z": ["2024-01-02T03:04:05Z"]}"""
    val lists = Seq("us", "iso", "z").map(_ -> "array(string)")
    queryCopied(Iterator(row), (("h" -> "long") +: lists)*)(
      "select h, us[1], typeof(us), typeof(iso), typeof(z) from t"
    ) shouldBe
      List(
        List(
          "99999999999999999999",
          "01-02-2024",
          "VARCHAR[]",
          "DATE[]",
          "TIMESTAMP WITH TIME ZONE[]"
        )
      )
  }

  test("should copy no rows with the declared types") {
    queryCopied(Iterator.empty, "price" -> "decimal(10,2)", "tags" -> "array(string)")("describe t")
      .map(_.take(2)) shouldBe List(List("price", "DECIMAL(10,2)"), List("tags", "VARCHAR"))
  }

end SourceTableStagingTest
