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
package wvlet.lang.cli

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.SourceIO
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.uni.control.Control
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path

class WvletCatalogDiffTest extends UniTest:

  test("help") {
    WvletMain.main("catalog diff --help")
  }

  test("exit successfully when no declared table exists in the catalog yet") {
    Files.createDirectories(Path.of("target"))
    val projectDir = Files.createTempDirectory(Path.of("target"), "catalog-diff").toString
    SourceIO.writeString(
      s"${projectDir}/tables.wv",
      """table users = {
        |  id: int
        |  name: string
        |}
        |""".stripMargin
    )
    // The default profile connects to a fresh in-memory DuckDB: the declared table is not
    // created yet, which is not drift (it materializes on the first write)
    WvletMain.main(s"catalog diff -w ${projectDir}")
  }

  test("fail on drift, and migrate the table with --apply") {
    val dir = Files.createTempDirectory("catalog-diff-drift").toString
    SourceIO.writeString(
      s"${dir}/tables.wv",
      """table users in main = {
        |  id: long
        |  name: string
        |}
        |""".stripMargin
    )
    val profile = Profile(
      "duck",
      List(
        ConnectorConfig(
          name = "duckdb",
          `type` = "duckdb",
          schema = Some("main"),
          properties = Map("path" -> s"${dir}/drift.duckdb")
        )
      )
    )
    Control.withResource(ConnectorProvider(WorkEnv(dir))) { provider =>
      provider.getConnector(profile).executeUpdate("create table users (id bigint)")
    }
    val command                    = WvletCatalogCommand(WvletCliGlobalOption())
    def diff(apply: Boolean): Unit = command.diff(
      profile,
      WvletCatalogDiffOption(workFolder = dir, apply = apply)
    )
    def failsOnDrift(): Unit =
      val out = captureStdout {
        intercept[WvletLangException](diff(apply = false)).statusCode shouldBe
          StatusCode.SCHEMA_DRIFT_DETECTED
      }
      out shouldContain "add name: string"
    failsOnDrift()
    // Without --apply, the table stays as it was
    failsOnDrift()
    diff(apply = true)
    diff(apply = false)
  }

end WvletCatalogDiffTest
