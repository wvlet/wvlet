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
package wvlet.lang.runner.connector.trino

import wvlet.lang.compiler.DBType.Trino
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.connector.trino.TrinoConfig
import wvlet.lang.connector.trino.TrinoConnector
import wvlet.lang.runner.connector.MapQueries
import wvlet.uni.control.Control
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path

/** A Trino server takes the printed `ALTER TABLE ... SET AUTHORIZATION` and `EXECUTE` */
class TrinoAlterTableTest extends UniTest:
  private val base =
    Files
      .createTempDirectory(Files.createDirectories(Path.of("target")), "trino-alter")
      .toAbsolutePath

  private val server    = TestTrinoServer().withIcebergPlugin(base.resolve("metastore"))
  private val connector = TrinoConnector(
    TrinoConfig(
      catalog = "iceberg",
      schema = "s",
      hostAndPort = server.address,
      useSSL = false,
      user = Some("test"),
      password = Some("")
    ),
    WorkEnv(".")
  )

  private val trino = connector.asSqlConnector

  private given QueryProgressMonitor = QueryProgressMonitor.noOp

  override def afterAll: Unit =
    Control.closeResources(trino, connector, server)
    FileSystem.deleteRecursively(IOPath.parse(base.toString))

  test("run the printed statements") {
    trino.execute(s"create schema iceberg.s with (location = 'file://${base}/s')")
    // Iceberg's optimize takes a condition on partition columns only
    trino.execute(
      "create table iceberg.s.t with (partitioning = array['id']) as select 1 as id, 'a' as v"
    )
    trino.execute("insert into iceberg.s.t values (1, 'b')")
    def rewrites: Int =
      trino
        .execute("select count(*) from iceberg.s.\"t$snapshots\" where operation = 'replace'")
        .rows
        .head
        .values
        .head
        .get
        .toString
        .toInt
    rewrites shouldBe 0
    def error(sql: String): String = intercept[Exception](trino.execute(sql)).getMessage
    // The forms with parentheses and `=` are read too, and printed as Trino's
    error("alter table iceberg.s.t set authorization (user alice)") shouldContain "SYNTAX_ERROR"
    for principal <- List("user alice", "bob", "(user alice)") do
      // Trino reads the statement, but this catalog has no owners
      error(
        MapQueries.printed(s"alter table iceberg.s.t set authorization ${principal}", Trino)
      ) shouldContain "NOT_SUPPORTED"
    intercept[Exception](
      trino.execute("alter table iceberg.s.t execute optimize(file_size_threshold = '10MB')")
    )
    trino.execute(
      MapQueries.printed(
        "alter table iceberg.s.t execute optimize(file_size_threshold = '10MB')",
        Trino
      )
    )
    rewrites shouldBe 1
    trino.execute(
      MapQueries.printed(
        "alter table iceberg.s.t execute optimize(file_size_threshold => '10MB') where id = 1",
        Trino
      )
    )
  }

end TrinoAlterTableTest
