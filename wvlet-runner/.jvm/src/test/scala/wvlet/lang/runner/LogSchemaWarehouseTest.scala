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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.catalog.Warehouse
import wvlet.lang.engine.catalog.lstore.LogWarehouse

import java.nio.file.Files
import java.nio.file.Path

/**
  * Tables of a `wvlet` connector with an `lstoreSchemas` folder persist in one L-Store database per
  * schema: the cases of [[WarehouseCases]] in the default schema's database, plus other schemas
  */
class LogSchemaWarehouseTest extends WarehouseCases("lstoreSchemas"):
  override protected def openWarehouse(w: String): Warehouse = LogWarehouse(s"${w}/main")

  override protected def dataFiles(w: String, table: String): Set[String] =
    val wh = LogWarehouse(s"${w}/main")
    wh.parts(table, wh.table(table).schema)._1.map(_.filePath).toSet

  test("keep the tables of another schema in that schema's database across sessions") {
    val w = newWarehouse()
    run(w, "from [[1], [2]] as t(id)\nsave to sales.orders")
    Files.isDirectory(Path.of(w, "sales")) shouldBe true
    LogWarehouse.exists(s"${w}/sales") shouldBe true
    LogWarehouse(s"${w}/main").tables shouldBe Nil
    run(w, "from sales.orders\norder by id\ntest _.rows should be [[1], [2]]")
    run(w, "show schemas\ntest _.rows should contain ['wvlet', 'sales']")
  }

  test("create a schema's database with create schema, and delete it with drop schema") {
    val w = newWarehouse()
    run(w, "create schema marts")
    LogWarehouse.exists(s"${w}/marts") shouldBe true
    run(w, "from [[1]] as t(id)\nsave to marts.k")
    run(w, "drop schema marts with cascade: true")
    Files.exists(Path.of(w, "marts")) shouldBe false
    run(w, "drop schema marts if exists")
    val e = intercept[WvletLangException] {
      run(w, "drop schema marts")
    }
    e.statusCode shouldBe StatusCode.SCHEMA_NOT_FOUND
  }

  test("keep a schema that holds a workspace, unless it is dropped with cascade") {
    val w = newWarehouse()
    run(w, "create schema docs")
    run(w, "create workspace docs.pages")
    val e = intercept[WvletLangException](run(w, "drop schema docs"))
    e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    e.getMessage shouldContain "workspace"
    LogWarehouse(s"${w}/docs").workspaceKeys.size shouldBe 1
    run(w, "drop schema docs with cascade: true")
    Files.exists(Path.of(w, "docs")) shouldBe false
  }

  test("keep a schema whose database has another branch, unless it is dropped with cascade") {
    val w = newWarehouse()
    run(w, "create schema marts")
    // As a session does that imports the schema's folder as a database
    LogWarehouse(s"${w}/marts").catalog.createBranch("dev")
    val e = intercept[WvletLangException](run(w, "drop schema marts"))
    e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    e.getMessage shouldContain "branch dev"
    LogWarehouse.exists(s"${w}/marts") shouldBe true
    run(w, "drop schema marts with cascade: true")
    Files.exists(Path.of(w, "marts")) shouldBe false
  }

  test("discard a failed transaction block's writes to another schema") {
    val w = newWarehouse()
    intercept[WvletLangException](
      run(
        w,
        "transaction {\n  from [[1]] as t(id)\n  save to sales.r\n  from sales.r\n" +
          "  test _.size should be 1\n  test _.size should be 0\n}"
      )
    ).statusCode shouldBe StatusCode.TEST_FAILED
    run(w, "from [[1]] as t(id)\nsave to sales.other")
    val e = intercept[WvletLangException] {
      run(w, "from sales.r")
    }
    e.statusCode shouldBe StatusCode.TABLE_NOT_FOUND
  }

end LogSchemaWarehouseTest
