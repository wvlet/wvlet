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
package wvlet.lang.connector

import wvlet.lang.catalog.Catalog
import wvlet.lang.catalog.Catalog.TableName
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.connector.trino.TrinoConfig
import wvlet.lang.connector.trino.TrinoConnector
import wvlet.lang.model.DataType
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path
import scala.jdk.CollectionConverters.*

/** The files that keep the table lists of a connector's schemas */
class ConnectorCatalogCacheTest extends UniTest:

  /** A server with the same table `t` in each schema, whose column tells the host */
  private class Server(host: String, workEnv: WorkEnv)
      extends TrinoConnector(TrinoConfig("lake", "main", host), workEnv):
    override def listTableDefs(catalog: String, schema: String): List[Catalog.TableDef] =
      if schema == "missing" then
        Nil
      else
        List(
          Catalog.TableDef(
            TableName(Some(catalog), Some(schema), "t"),
            List(Catalog.TableColumn(host, DataType.LongType))
          )
        )

    override def getTableDef(catalog: String, schema: String, table: String) = None

  private def withProject(body: (Path, WorkEnv) => Unit): Unit =
    val dir     = Files.createTempDirectory("catalog-cache")
    val project = dir.resolve("a/b/c/d/e/f/g/h/project")
    Files.createDirectories(project)
    Files.writeString(project.resolve("q.wv"), "select 1")
    body(dir, WorkEnv(project.toString))

  private def jsonFiles(dir: Path): List[Path] =
    val files = Files.walk(dir)
    try files.iterator().asScala.filter(_.toString.endsWith(".json")).toList
    finally files.close()

  test("should keep its files in the cache folder for every name of a schema") {
    withProject { (dir, env) =>
      val catalog = Server("one", env).getCatalog("lake", "main")
      // Makes the folder of the catalog
      catalog.listTables("main").size shouldBe 1
      for schema <- List(
          "../../../../../out",
          "/x",
          "a.b",
          "日本",
          "a b",
          "Sales",
          "sales",
          "日本" * 50
        )
      do
        catalog.listTables(schema).size shouldBe 1
      catalog.listTables("missing") shouldBe Nil
      val cached = jsonFiles(dir).filterNot(_.startsWith(Path.of(env.cacheFolder)))
      cached shouldBe Nil
      val names = jsonFiles(dir).map(_.getFileName.toString)
      names.toSet.intersect(Set("a%2Eb.json", "%53ales.json", "sales.json")).size shouldBe 3
      names.exists(_.contains("missing")) shouldBe false
    }
  }

  test("should keep the tables of two servers apart") {
    withProject { (_, env) =>
      def columnsAt(host: String) = Server(host, env)
        .getCatalog("lake", "main")
        .listTables("sales")
        .flatMap(_.columns.map(_.name))
      columnsAt("dev") shouldBe Seq("dev")
      columnsAt("prod") shouldBe Seq("prod")
    }
  }

end ConnectorCatalogCacheTest
