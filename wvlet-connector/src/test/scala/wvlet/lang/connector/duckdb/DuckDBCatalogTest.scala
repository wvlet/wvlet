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
package wvlet.lang.connector.duckdb

import wvlet.lang.compiler.WorkEnv
import wvlet.uni.test.UniTest

class DuckDBCatalogTest extends UniTest:

  test("should list each DuckDB connector's own tables when two share the memory catalog") {
    val workEnv = WorkEnv()
    val a       = DuckDBConnector(workEnv).withName("catalog_test_a")
    val b       = DuckDBConnector(workEnv).withName("catalog_test_b")
    try
      a.execute("create table t as select 1 as from_a")
      b.execute("create table t as select 2 as from_b")
      def columnsOf(c: DuckDBConnector): Seq[String] = c
        .getCatalog("memory", "main")
        .listTables("main")
        .find(_.name == "t")
        .toSeq
        .flatMap(_.columns.map(_.name))
      columnsOf(a) shouldBe Seq("from_a")
      columnsOf(b) shouldBe Seq("from_b")
    finally
      a.close()
      b.close()
  }

  test("should find a table whatever the case of its name") {
    val c = DuckDBConnector(WorkEnv()).withName("catalog_test_case")
    try
      c.execute("create table Orders as select 1 as id")
      val catalog = c.getCatalog("memory", "main")
      for (schema, table) <- Seq("main" -> "Orders", "main" -> "orders", "MAIN" -> "ORDERS") do
        catalog.findTable(schema, table).map(_.name) shouldBe Some("Orders")
        c.getTableDef("MEMORY", schema, table).map(_.name) shouldBe Some("Orders")
      catalog.schemaExists("MAIN") shouldBe true
      catalog.listCurrentTableNames("MAIN") shouldContain "Orders"
      catalog.findTable("main", "order") shouldBe None
    finally
      c.close()
  }

end DuckDBCatalogTest
