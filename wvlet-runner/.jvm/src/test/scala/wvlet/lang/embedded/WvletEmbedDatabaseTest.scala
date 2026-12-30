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
package wvlet.lang.embedded

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.uni.io.FileSystem
import wvlet.uni.test.UniTest

class WvletEmbedDatabaseTest extends UniTest:
  private def tempDir(): String = FileSystem.createTempDirectory("wvlet-embed-db").path

  private def withDb[A](config: WvletEmbedConfig)(body: WvletEmbed => A): A =
    val engine = WvletEmbed.open(config)
    try body(engine)
    finally engine.close()

  test("should create a database, make it current, and open it again") {
    val config = WvletEmbedConfig(tempDir()).withDatabase("it's/mydb")
    withDb(config) { e =>
      e.query("from [[1, 'apple'], [2, 'pear']] as t(id, name) save to items")
      e.query("from items where name = ? select id", Seq("pear")).rows shouldBe Seq(Seq(2L))
    }
    withDb(config) { e =>
      e.query("from mydb.main.items select id order by id").rows shouldBe Seq(Seq(1L), Seq(2L))
      e.query("from items append to items")
    }
    withDb(config)(_.query("from items agg _.count as n").rows shouldBe Seq(Seq(4L)))
  }

  test("should say which database can't open") {
    val dir = tempDir()
    FileSystem.writeString(s"${dir}/data.txt", "a file")
    for (config, path) <- Seq(
        WvletEmbedConfig()                          -> s"${dir}/data.txt",
        WvletEmbedConfig()                          -> "spec/tpch/data/nation.parquet",
        WvletEmbedConfig().withBaseDir("spec/tpch") -> "../tpch/data/nation.parquet",
        WvletEmbedConfig()                          -> s"${dir}/data.txt/db"
      )
    do
      val e = intercept[WvletLangException](WvletEmbed.open(config.withDatabase(path)))
      e.getMessage shouldContain path.split("/").last
  }

  test("should open a folder whose name can't be an alias") {
    val dir = tempDir()
    // Not a name, a keyword, a schema, catalogs, a device, and the name of the engine
    for name <- Seq("my-db", "2026", "select", "main", "memory", "system", "tpch", "gpu", "wvlet")
    do
      val config = WvletEmbedConfig(dir).withDatabase(name)
      withDb(config)(_.query("from [[1]] as t(a) save to items"))
      withDb(config)(_.query("from db.main.items").rows shouldBe Seq(Seq(1L)))
  }

  test("should open a database beside a profile") {
    val profile = Profile(
      "test",
      Seq(ConnectorConfig(name = "mydb", `type` = "duckdb", default = true))
    )
    val config = WvletEmbedConfig(tempDir()).withDatabase("mydb").withProfile(profile)
    withDb(config)(_.query("from [[1]] as t(a) save to items"))
    withDb(config)(_.query("from items where a = ?", Seq(1)).rows shouldBe Seq(Seq(1L)))
  }

  test("should say why a database can't open") {
    val dir                                       = tempDir()
    def message(config: WvletEmbedConfig): String =
      val e = intercept[WvletLangException](withDb(config)(_ => ()))
      e.getMessage
    for d <- Seq("", " ", ":memory:") do
      message(WvletEmbedConfig(dir).withDatabase(d)) shouldContain "Leave it out"
    message(WvletEmbedConfig(".").withDatabase("build.sbt")) shouldContain "build.sbt"
  }

  test("should read open options from JSON") {
    WvletEmbedConfig.fromJson("""{"baseDir":"data","database":"db"}""") shouldBe
      WvletEmbedConfig("data", Some("db"))
    WvletEmbedConfig.fromJson(" ") shouldBe WvletEmbedConfig()
    for bad <- Seq("""{"databse":"db"}""", """{"baseDir":1}""", "{not json") do
      intercept[WvletLangException](WvletEmbedConfig.fromJson(bad)).statusCode shouldBe
        StatusCode.INVALID_ARGUMENT
    intercept[WvletLangException](WvletEmbedConfig.fromJson("""{"profile":"no_such_profile_x"}"""))
      .getMessage shouldContain "no_such_profile_x"
  }

end WvletEmbedDatabaseTest
