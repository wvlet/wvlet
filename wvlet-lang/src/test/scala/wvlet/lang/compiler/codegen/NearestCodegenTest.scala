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
package wvlet.lang.compiler.codegen

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.catalog.Catalog
import wvlet.lang.catalog.Catalog.TableName
import wvlet.lang.catalog.InMemoryCatalog
import wvlet.lang.model.DataType
import wvlet.uni.test.UniTest

/** `nearest` has no SQL form, and is a partial query name that users may define themselves */
class NearestCodegenTest extends UniTest:
  private val docs = "from [[1, [0.5, 1.5]]] as docs(id, embedding)"

  private def compile(wv: String, dbType: DBType): (CompilationUnit, Context) =
    val compiler = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = dbType))
    val unit     = CompilationUnit.fromWvletString(wv)
    val result   = compiler.compileSingleUnit(unit)
    result.reportAllErrors
    (unit, result.context)

  private def sql(wv: String, dbType: DBType): String =
    val (unit, ctx) = compile(wv, dbType)
    GenSQL.generateSQL(unit)(using ctx)

  test("should fail to compile to the SQL of other engines") {
    for dbType <- Seq(DBType.DuckDB, DBType.Trino, DBType.Snowflake, DBType.Hive) do
      val e = intercept[WvletLangException] {
        sql(s"${docs}\napply nearest(embedding, [0.1, 0.2], 1)", dbType)
      }
      e.statusCode shouldBe StatusCode.NOT_IMPLEMENTED
      e.getMessage shouldContain "nearest runs only on the Wvlet engine"
      e.getMessage shouldContain ":2:"
  }

  test("should search a column of arrays of a fixed size") {
    def compileFor(column: String): Unit =
      val catalog = InMemoryCatalog("memory", Nil, DBType.DuckDB)
      catalog.createSchema(
        Catalog.TableSchema(Some("memory"), "main"),
        Catalog.CreateMode.FAIL_IF_EXISTS
      )
      catalog.createTable(
        Catalog.TableDef(
          TableName(Some("memory"), Some("main"), "docs"),
          Seq(
            Catalog.TableColumn("embedding", DataType.FixedSizeArrayType(DataType.FloatType, 2)),
            Catalog.TableColumn("tags", DataType.FixedSizeArrayType(DataType.StringType, 2))
          )
        ),
        Catalog.CreateMode.FAIL_IF_EXISTS
      )
      val compiler = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = DBType.DuckDB))
      compiler.setDefaultCatalog(catalog)
      compiler.setDefaultSchema("main")
      val unit = CompilationUnit.fromWvletString(
        s"from docs apply nearest(${column}, [0.1, 0.2], 1)"
      )
      compiler.compileSingleUnit(unit).reportAllErrors
    compileFor("embedding")
    intercept[WvletLangException](compileFor("tags")).statusCode shouldBe StatusCode.TYPE_ERROR
  }

  test("should run a partial query of the same name instead") {
    sql(
      s"def nearest(n: int) = where id = n\n${docs}\napply nearest(1)",
      DBType.DuckDB
    ) shouldContain "id = 1"
  }

  test("should print a search as Wvlet that compiles to the same search") {
    def print(wv: String): String =
      val (unit, ctx) = compile(wv, DBType.Wvlet)
      WvletGenerator()(using ctx).print(unit.resolvedPlan)
    for metric <- Seq(
        "",
        ", metric = 'euclidean'",
        ", metric = 'inner_product'",
        ", effort = 0.25",
        ", metric = 'euclidean', effort = 0.5, exact = true"
      )
    do
      val printed = print(s"${docs}\napply nearest(embedding, [0.1, 0.2], 3${metric})")
      printed shouldContain s"nearest(embedding, [0.1, 0.2], 3${metric})"
      print(printed) shouldBe printed
    val printed = print(s"${docs}\napply nearest(embedding, (${docs} select embedding), 3)")
    printed shouldContain "select embedding"
    print(printed) shouldBe printed
    print(s"${docs}\napply nearest(embedding, [0.1, 0.2], 3, metric = 'cosine')") shouldBe
      print(s"${docs}\napply nearest(embedding, [0.1, 0.2], 3)")
  }

  test("should explain wrong arguments") {
    def failure(call: String): String =
      val e = intercept[WvletLangException] {
        compile(s"${docs}\napply ${call}", DBType.Wvlet)
      }
      e.getMessage
    failure("nearest(embedding, [0.1, 0.2])") shouldContain "takes a vector column"
    failure("nearest(embedding, [0.1, 0.2], 0)") shouldContain "at least one row, not 0"
    failure("nearest(embedding, [0.1, 0.2], 1, metric = 'l3')") shouldContain
      "use one of 'cosine', 'euclidean', 'inner_product'"
    failure("nearest(embedding, [0.1, 0.2], 1, top = 3)") shouldContain "no argument top"
    for effort <- Seq("0", "1.5", "'high'") do
      failure(s"nearest(embedding, [0.1, 0.2], 1, effort = ${effort})") shouldContain
        "effort must be a number above 0 and up to 1"
    failure("nearest(embedding, [0.1, 0.2], 1, exact = 1)") shouldContain
      "exact must be true or false"
    failure("nearest(id, [0.1, 0.2], 1)") shouldContain "must be an array of numbers"
    failure("nearest(embedding, 'a', 1)") shouldContain
      "The query vector of nearest must be an array"
    failure(s"nearest(embedding, (${docs} select id), 1)") shouldContain
      "The query vector of nearest must be an array"
    val e = intercept[WvletLangException] {
      compile("from [[1, [0.5]]] as d(distance, v)\napply nearest(v, [0.1], 1)", DBType.Wvlet)
    }
    e.getMessage shouldContain "rename distance as old_distance"
  }

end NearestCodegenTest
