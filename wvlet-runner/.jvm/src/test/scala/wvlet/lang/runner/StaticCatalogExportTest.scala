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
package wvlet.lang.runner

import wvlet.uni.test.UniTest
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.Catalog
import wvlet.lang.catalog.SQLFunction
import wvlet.lang.catalog.StaticCatalogExporter
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.SourceIO
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.model.DataType
import wvlet.lang.connector.duckdb.DuckDBConnector
import wvlet.lang.model.DataType.TimestampField
import wvlet.lang.test.DocBlock

import java.nio.file.Files
import java.nio.file.Path

/**
  * End-to-end check of `wv catalog import`: export table schemas of a live DuckDB database as Wvlet
  * table declarations, then compile a query offline against the generated files
  */
class StaticCatalogExportTest extends UniTest:

  test("export DuckDB table schemas as Wvlet table declarations and compile a query offline") {
    val workEnv = WorkEnv()
    val duckdb  = DuckDBConnector(workEnv)
    Files.createDirectories(Path.of("target"))
    // Simulate a project folder holding queries and the generated catalog/ folder
    val projectDir = Files.createTempDirectory(Path.of("target"), "static-catalog").toString
    val targetDir  = s"${projectDir}/catalog"
    try
      duckdb.executeUpdate("create schema if not exists sales")
      duckdb.executeUpdate("""create table sales.orders (
          |  order_id bigint,
          |  status varchar,
          |  price decimal(10,2),
          |  created_at timestamp,
          |  tags varchar[]
          |)""".stripMargin)
      duckdb.executeUpdate("create table sales.customers (customer_id bigint, name varchar)")

      // Scan the database directly, as `wvlet catalog import` does
      def exportSales(): List[String] = StaticCatalogExporter.exportSchemas(
        "memory",
        List("sales"),
        schema => duckdb.listTableDefs("memory", schema),
        targetDir,
        pruneStale = true
      )
      val written = exportSales()
      written shouldBe List(s"${targetDir}/memory/sales.wv")

      val source = SourceIO.readAsString(written.head)
      source shouldContain "table customers in memory.sales = {"
      source shouldContain "table orders in memory.sales = {"
      source shouldContain "order_id: long"
      source shouldContain "price: decimal[10,2]"
      source shouldContain "tags: array[string]"

      // Re-running the export produces identical output (deterministic sync)
      exportSales()
      SourceIO.readAsString(written.head) shouldBe source

      // A re-export prunes generated files of schemas dropped from the database, but
      // keeps hand-written files
      val staleFile = s"${targetDir}/memory/dropped_schema.wv"
      SourceIO.writeString(
        staleFile,
        s"${StaticCatalogExporter
            .generatedFileHeader}\ntype gone in memory.dropped_schema = {\n  id: int\n}\n"
      )
      val handWrittenFile = s"${targetDir}/memory/my_types.wv"
      SourceIO.writeString(handWrittenFile, "type my_type = {\n  id: int\n}\n")
      exportSales()
      SourceIO.existsFile(staleFile) shouldBe false
      SourceIO.existsFile(handWrittenFile) shouldBe true

      // A query in the project folder compiles offline, without any catalog connection:
      // the compiler discovers catalog/<name>/<schema>.wv through the well-known folder scan
      val compiler = Compiler(
        CompilerOptions(sourceFolders = List(projectDir), workEnv = WorkEnv(projectDir))
      )
      val queryUnit = CompilationUnit.fromWvletString(
        "from sales.orders where status = 'done' select order_id, price\n"
      )
      val result = compiler.compileSingleUnit(queryUnit)
      result.hasFailures shouldBe false
      val sql = GenSQL.generateSQL(queryUnit)(using result.context)
      sql shouldContain "memory.sales.orders"
    finally
      duckdb.close()
    end try
  }

  test("write the files that usage:catalog-import.md shows, and compile its queries offline") {
    val blocks = DocBlock
      .extract(Files.readString(DocBlock.docs.resolve("usage/catalog-import.md")))
      .filter(_.lang == "wvlet")
    val (files, queries) = blocks.partition(_.title.isDefined)
    files.flatMap(_.title) shouldBe List("catalog/mydb/sales.wv", "catalog/mydb/functions.wv")
    val project = Files.createTempDirectory("static-catalog-docs")
    val target  = project.resolve("catalog").toString
    val duckdb  = DuckDBConnector(WorkEnv(project.toString))
    try
      duckdb.executeUpdate("attach ':memory:' as mydb")
      duckdb.executeUpdate("create schema mydb.sales")
      duckdb.executeUpdate(
        "create table mydb.sales.customers as select 1::bigint as customer_id, 'Ann' as name"
      )
      duckdb.executeUpdate("""create table mydb.sales.orders as
          |select 7::bigint as order_id, 'completed' as status, 9.5::decimal(10,2) as price
          |""".stripMargin)
      StaticCatalogExporter.exportSchemas(
        "mydb",
        List("sales"),
        schema => duckdb.listTableDefs("mydb", schema),
        target
      )
      // The import skips these two, since Wvlet has them. The page shows only their form
      val functions = StaticCatalogExporter.generateFunctionsSource(
        "duckdb",
        Seq(
          SQLFunction(
            "date_trunc",
            SQLFunction.FunctionType.SCALAR,
            Seq(DataType.StringType, DataType.TimestampType(TimestampField.TIMESTAMP, false)),
            DataType.TimestampType(TimestampField.TIMESTAMP, false)
          ),
          SQLFunction(
            "regexp_extract",
            SQLFunction.FunctionType.SCALAR,
            Seq(DataType.StringType, DataType.StringType),
            DataType.StringType
          )
        ),
        excludedNames = Set.empty
      )
      s"${files(0).code}\n" shouldBe Files.readString(project.resolve(files(0).title.get))
      s"${files(1).code}\n" shouldBe functions
      Files.writeString(project.resolve(files(1).title.get), functions)

      val answers = queries.map { q =>
        val unit   = CompilationUnit.fromWvletString(q.code)
        val result = Compiler(
          CompilerOptions(
            sourceFolders = List(project.toString),
            workEnv = WorkEnv(project.toString)
          )
        ).compileSingleUnit(unit)
        result.hasFailures shouldBe false
        // The saved schema gives the types, without a database
        unit.resolvedPlan.relationType.isResolved shouldBe true
        val sql = GenSQL.generateSQL(unit)(using result.context)
        duckdb.runQuery(sql) { rs =>
          rs.next() shouldBe true
          rs.getString(1)
        }
      }
      answers shouldBe List("7", "completed")
    finally
      duckdb.close()
    end try
  }

  test("skip schemas that the exported files can't hold") {
    Files.createDirectories(Path.of("target"))
    val dir    = Files.createTempDirectory(Path.of("target"), "static-catalog-names").toString
    val orders = Catalog.TableDef(
      Catalog.TableName(None, None, "orders"),
      Seq(Catalog.TableColumn("id", DataType.LongType))
    )
    val written = StaticCatalogExporter.exportSchemas(
      "memory",
      List("a`b", "a\tb", "sales", "Sales"),
      _ => Seq(orders),
      dir
    )
    written.head shouldBe s"${dir}/memory/sales.wv"
    // Both are kept where the file system tells them apart
    written.foreach { path =>
      val schema = SourceIO.fileName(path).stripSuffix(".wv")
      SourceIO.readAsString(path) shouldContain s"table orders in memory.${schema} = {"
    }
    SourceIO.listFiles(s"${dir}/memory").size shouldBe written.size
    // Also when the file of an earlier import has the other spelling
    val again = Files.createTempDirectory(Path.of("target"), "static-catalog-again").toString
    def exportTo(schemas: String*) = StaticCatalogExporter.exportSchemas(
      "memory",
      schemas.toList,
      _ => Seq(orders),
      again
    )
    exportTo("Sales")
    exportTo("sales", "Sales").size shouldBe written.size
    intercept[WvletLangException] {
      StaticCatalogExporter.exportSchemas("a`b", List("sales"), _ => Seq(orders), dir)
    }.statusCode shouldBe StatusCode.INVALID_ARGUMENT
  }

  test("export DuckDB functions as Wvlet defs and compile a call offline") {
    val workEnv = WorkEnv()
    val duckdb  = DuckDBConnector(workEnv)
    Files.createDirectories(Path.of("target"))
    val projectDir = Files.createTempDirectory(Path.of("target"), "static-functions").toString
    val targetDir  = s"${projectDir}/catalog"
    try
      // The standard library bundles the DuckDB function catalog, so calls to engine
      // functions compile offline into plain SQL calls without any project-level import
      val compiler = Compiler(
        CompilerOptions(sourceFolders = List(projectDir), workEnv = WorkEnv(projectDir))
      )
      val queryUnit = CompilationUnit.fromWvletString(
        "from [['abc123']] as t(x)\nselect regexp_extract(x, '[0-9]+') as digits\n"
      )
      val result = compiler.compileSingleUnit(queryUnit)
      result.hasFailures shouldBe false
      val sql = GenSQL.generateSQL(queryUnit)(using result.context)
      sql shouldContain "regexp_extract(x, '[0-9]+')"

      // Functions covered by the bundled stdlib catalog are not re-exported; only functions
      // unknown to the stdlib (e.g. user-defined engine UDFs) are written
      val customFn = SQLFunction(
        "my_custom_udf",
        SQLFunction.FunctionType.SCALAR,
        Seq(DataType.StringType),
        DataType.StringType
      )
      def exportFunctions(): Option[String] = StaticCatalogExporter.exportFunctions(
        "memory",
        "duckdb",
        duckdb.listFunctions("memory") :+ customFn,
        targetDir
      )
      val written = exportFunctions()
      written shouldBe Some(s"${targetDir}/memory/functions.wv")

      val source = SourceIO.readAsString(written.get)
      source shouldContain "def my_custom_udf(a1: string) in duckdb: string = native"
      // Bundled stdlib functions, builtins, keywords, and table functions are skipped
      source shouldNotContain "def regexp_extract("
      source shouldNotContain "def count("
      source shouldNotContain "def upper("
      source shouldNotContain "def read_csv("

      // Re-running the export produces identical output (deterministic sync)
      exportFunctions()
      SourceIO.readAsString(written.get) shouldBe source

      // A full-catalog re-import keeps functions.wv only when it was re-generated: schema
      // pruning removes it when the import ran with --no-functions
      StaticCatalogExporter.exportSchemas(
        "memory",
        Nil,
        _ => Nil,
        targetDir,
        pruneStale = true,
        keepPaths = written.toList
      )
      SourceIO.existsFile(written.get) shouldBe true
      StaticCatalogExporter.exportSchemas("memory", Nil, _ => Nil, targetDir, pruneStale = true)
      SourceIO.existsFile(written.get) shouldBe false
    finally
      duckdb.close()
    end try
  }

end StaticCatalogExportTest
