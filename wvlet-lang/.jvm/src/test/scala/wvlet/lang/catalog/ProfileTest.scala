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
package wvlet.lang.catalog

import wvlet.uni.test.UniTest
import wvlet.uni.test.defined
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException

import java.nio.file.Files
import java.nio.file.Paths

class ProfileTest extends UniTest:

  // Not by changing user.home, which other projects' tests in the same JVM read
  private def withConfigDir[A](profileFileName: String, profileContent: String)(
      testCode: String => A
  ): A =
    val targetDir = Paths.get("target/test-temp")
    Files.createDirectories(targetDir)
    val configDir = Files.createTempDirectory(targetDir, "profiles")
    Files.writeString(configDir.resolve(profileFileName), profileContent)
    try testCode(configDir.toString)
    finally Files.walk(configDir).sorted(java.util.Comparator.reverseOrder()).forEach(Files.delete)

  test("should handle missing environment variables properly") {
    val profileContent =
      """{
        |  "profiles": [
        |    {
        |      "name": "test",
        |      "connectors": [
        |        { "name": "duckdb", "type": "duckdb", "host": "$MISSING_ENV_VAR", "port": 5432 }
        |      ]
        |    }
        |  ]
        |}""".stripMargin

    withConfigDir("profiles.json", profileContent) { dir =>
      val exception = intercept[WvletLangException] {
        Profile.getProfile("test", dir)
      }

      exception.statusCode shouldBe StatusCode.INVALID_ARGUMENT
      exception.message shouldContain "Environment variable 'MISSING_ENV_VAR' is not set"
      exception.message shouldContain "profile configuration"
    }
  }

  test("should resolve environment variables correctly when they exist") {
    val profileContent =
      """{
        |  "profiles": [
        |    {
        |      "name": "test",
        |      "connectors": [
        |        { "name": "duckdb", "type": "duckdb", "host": "$USER", "port": 5432 }
        |      ]
        |    }
        |  ]
        |}""".stripMargin

    withConfigDir("profiles.json", profileContent) { dir =>
      val profile = Profile.getProfile("test", dir)
      profile shouldBe defined
      profile.get.defaultEngine.host shouldBe sys.env.get("USER")
    }
  }

  test("should handle profiles without environment variables") {
    val profileContent =
      """{
        |  "profiles": [
        |    {
        |      "name": "simple",
        |      "connectors": [
        |        { "name": "duckdb", "type": "duckdb", "host": "localhost", "port": 5432 }
        |      ]
        |    }
        |  ]
        |}""".stripMargin

    withConfigDir("profiles.json", profileContent) { dir =>
      val profile = Profile.getProfile("simple", dir)
      profile shouldBe defined
      profile.get.defaultEngine.host shouldBe Some("localhost")
      profile.get.defaultEngine.port shouldBe Some(5432)
    }
  }

  test("should handle missing environment variables with braces format") {
    val profileContent =
      """{
        |  "profiles": [
        |    {
        |      "name": "test",
        |      "connectors": [
        |        { "name": "duckdb", "type": "duckdb", "host": "${MISSING_BRACES_VAR}", "port": 5432 }
        |      ]
        |    }
        |  ]
        |}""".stripMargin

    withConfigDir("profiles.json", profileContent) { dir =>
      val exception = intercept[WvletLangException] {
        Profile.getProfile("test", dir)
      }

      exception.statusCode shouldBe StatusCode.INVALID_ARGUMENT
      exception.message shouldContain "Environment variable 'MISSING_BRACES_VAR' is not set"
      exception.message shouldContain "profile configuration"
    }
  }

  test("should resolve environment variables with braces format") {
    val profileContent =
      """{
        |  "profiles": [
        |    {
        |      "name": "test",
        |      "connectors": [
        |        { "name": "duckdb", "type": "duckdb", "host": "${USER}", "port": 5432 }
        |      ]
        |    }
        |  ]
        |}""".stripMargin

    withConfigDir("profiles.json", profileContent) { dir =>
      val profile = Profile.getProfile("test", dir)
      profile shouldBe defined
      profile.get.defaultEngine.host shouldBe sys.env.get("USER")
    }
  }

  test("should handle mixed valid and invalid patterns correctly") {
    val profileContent =
      """{
        |  "profiles": [
        |    {
        |      "name": "test",
        |      "connectors": [
        |        { "name": "duckdb", "type": "duckdb", "host": "$USER}_suffix", "port": 5432 }
        |      ]
        |    }
        |  ]
        |}""".stripMargin

    withConfigDir("profiles.json", profileContent) { dir =>
      val profile = Profile.getProfile("test", dir)
      profile shouldBe defined
      // $USER should be substituted; the trailing }_suffix stays literal.
      val expectedHost = sys.env.get("USER").map(_ + "}_suffix")
      profile.get.defaultEngine.host shouldBe expectedHost
    }
  }

  test("should accept JSONC comments and trailing commas") {
    val profileContent =
      """// top-level comment
        |{
        |  /* the profiles array */
        |  "profiles": [
        |    {
        |      "name": "with_comments",
        |      "connectors": [
        |        {
        |          "name": "duckdb",
        |          "type": "duckdb",
        |          "host": "localhost", // trailing comment
        |          "port": 5432, /* trailing comma allowed below */
        |        },
        |      ],
        |    },
        |  ]
        |}""".stripMargin

    withConfigDir("profiles.json", profileContent) { dir =>
      val profile = Profile.getProfile("with_comments", dir)
      profile shouldBe defined
      profile.get.defaultEngine.host shouldBe Some("localhost")
      profile.get.defaultEngine.port shouldBe Some(5432)
    }
  }

  test("should also accept .jsonc extension") {
    val profileContent =
      """{ "profiles": [ { "name": "alt_ext", "connectors": [ { "name": "duckdb", "type": "duckdb", "host": "h" } ] } ] }"""

    withConfigDir("profiles.jsonc", profileContent) { dir =>
      val profile = Profile.getProfile("alt_ext", dir)
      profile shouldBe defined
      profile.get.defaultEngine.host shouldBe Some("h")
    }
  }

  test("should throw INVALID_ARGUMENT when only profiles.yml exists") {
    withConfigDir("profiles.yml", "profiles:\n  - name: legacy\n    type: duckdb\n") { dir =>
      val exception = intercept[WvletLangException] {
        Profile.getProfile("legacy", dir)
      }
      exception.statusCode shouldBe StatusCode.INVALID_ARGUMENT
      exception.message shouldContain "no longer supported"
      exception.message shouldContain "profiles.json"
      exception.message shouldContain "yq -o=json"
    }
  }

  test("should throw INVALID_ARGUMENT when only profiles.yaml (long extension) exists") {
    withConfigDir("profiles.yaml", "profiles:\n  - name: legacy2\n    type: duckdb\n") { dir =>
      val exception = intercept[WvletLangException] {
        Profile.getProfile("legacy2", dir)
      }
      exception.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    }
  }

  test("should ignore env-var syntax inside JSONC comments") {
    val profileContent =
      """{
        |  // example: ${WVLET_NEVER_DEFINED_VAR_42}
        |  /* also: $WVLET_NEVER_DEFINED_VAR_43 */
        |  "profiles": [
        |    {
        |      "name": "no_envs_in_comments",
        |      "connectors": [ { "name": "duckdb", "type": "duckdb", "host": "localhost" } ]
        |    }
        |  ]
        |}""".stripMargin

    withConfigDir("profiles.json", profileContent) { dir =>
      val profile = Profile.getProfile("no_envs_in_comments", dir)
      profile shouldBe defined
      profile.get.defaultEngine.host shouldBe Some("localhost")
    }
  }

  test("should ignore env-var syntax in non-string JSON keys/positions") {
    // A user might use a `$schema` key for editor tooling — must not be interpreted as env lookup.
    val profileContent =
      """{
        |  "$schema": "https://example.com/profiles.schema.json",
        |  "profiles": [
        |    {
        |      "name": "with_schema_key",
        |      "connectors": [ { "name": "duckdb", "type": "duckdb", "host": "localhost" } ]
        |    }
        |  ]
        |}""".stripMargin

    withConfigDir("profiles.json", profileContent) { dir =>
      val profile = Profile.getProfile("with_schema_key", dir)
      profile shouldBe defined
      profile.get.defaultEngine.host shouldBe Some("localhost")
    }
  }

  test("should reject the pre-2026.2.0 flat profile format with a converted example") {
    val profileContent =
      """{
        |  "profiles": [
        |    { "name": "td", "type": "trino", "host": "api.example.com", "password": "${TD_API_KEY}" }
        |  ]
        |}""".stripMargin

    withConfigDir("profiles.json", profileContent) { dir =>
      val exception = intercept[WvletLangException] {
        Profile.getProfile("td", dir)
      }
      exception.statusCode shouldBe StatusCode.INVALID_ARGUMENT
      exception.message shouldContain "pre-2026.2.0 flat profile format"
      // The error prints the converted JSON: the profile wrapping a single connector named
      // after its type
      exception.message shouldContain "\"connectors\""
      exception.message shouldContain "\"name\":\"trino\""
      // Detection runs before env-var expansion: placeholders are preserved and secrets
      // never reach the error message
      exception.message shouldContain "${TD_API_KEY}"
    }
  }

  test("should not print a password written in the flat profile format") {
    val profileContent =
      """{"profiles": [{"name": "td", "type": "trino", "host": "h", "password": "hunter2",
        |  "properties": {"extra": "hunter2"}}]}""".stripMargin
    withConfigDir("profiles.json", profileContent) { dir =>
      val message = intercept[WvletLangException](Profile.getProfile("td", dir)).message
      message shouldContain "\"host\":\"h\""
      message shouldContain "\"password\":\"<your value>\""
      message shouldNotContain "hunter2"
    }
  }

  test("should not print a value that has the wrong type") {
    // A mixed-up variable, and a number that JSON can't hold
    val home = sys.env("HOME")
    for (field, hidden) <- Seq(
        """"port": "${HOME}""""                -> home,
        """"useHttps": "it's hunter2""""       -> "hunter2",
        """"password": 12345678901234567890""" -> "12345678901234567890"
      )
    do
      val content =
        s"""{"profiles": [{"name": "td", "connectors": [{"name": "t", "type": "trino", ${field}}]}]}"""
      withConfigDir("profiles.json", content) { dir =>
        val message = intercept[WvletLangException](Profile.getProfile("td", dir)).message
        message shouldContain "profiles.json"
        message.replace(dir, "") shouldNotContain hidden
      }
    val flat = """{"profiles": [{"name": "td", "type": "trino", "password": 12345678}]}"""
    withConfigDir("profiles.json", flat) { dir =>
      intercept[WvletLangException](Profile.getProfile("td", dir)).message shouldNotContain
        "12345678"
    }
  }

  test("should select the connector marked default: true as the default engine") {
    val profileContent =
      """{
        |  "profiles": [
        |    {
        |      "name": "multi",
        |      "connectors": [
        |        { "name": "local", "type": "duckdb", "catalog": "memory" },
        |        { "name": "td", "type": "trino", "default": true, "host": "api.example.com" }
        |      ]
        |    }
        |  ]
        |}""".stripMargin

    withConfigDir("profiles.json", profileContent) { dir =>
      val profile = Profile.getProfile("multi", dir)
      profile shouldBe defined
      profile.get.connectors.size shouldBe 2
      profile.get.defaultEngine.name shouldBe "td"
      profile.get.defaultEngine.`type` shouldBe "trino"
    }
  }

  test("should default to the first connector when no default flag is set") {
    val profileContent =
      """{
        |  "profiles": [
        |    {
        |      "name": "multi",
        |      "connectors": [
        |        { "name": "local", "type": "duckdb", "catalog": "memory" },
        |        { "name": "td", "type": "trino", "host": "api.example.com" }
        |      ]
        |    }
        |  ]
        |}""".stripMargin

    withConfigDir("profiles.json", profileContent) { dir =>
      val profile = Profile.getProfile("multi", dir)
      profile shouldBe defined
      profile.get.defaultEngine.name shouldBe "local"
      // `default` omitted in JSON decodes to false
      profile.get.connectors.forall(_.default == false) shouldBe true
    }
  }

  test("should apply catalog/schema overrides to the default engine only") {
    val profileContent =
      """{
        |  "profiles": [
        |    {
        |      "name": "multi",
        |      "connectors": [
        |        { "name": "td", "type": "trino", "default": true, "catalog": "td", "schema": "public" },
        |        { "name": "local", "type": "duckdb", "catalog": "memory", "schema": "main" }
        |      ]
        |    }
        |  ]
        |}""".stripMargin

    withConfigDir("profiles.json", profileContent) { dir =>
      val profile = Profile
        .getProfile("multi", dir)
        .get
        .withEngineOverrides(Some("overridden"), Some("s2"))
      profile.defaultEngine.catalog shouldBe Some("overridden")
      profile.defaultEngine.schema shouldBe Some("s2")
      // Non-default connectors are untouched
      val local = profile.connectors.find(_.name == "local").get
      local.catalog shouldBe Some("memory")
      local.schema shouldBe Some("main")
    }
  }

  test("should read connector properties on non-default connectors") {
    val profileContent =
      """{
        |  "profiles": [
        |    {
        |      "name": "multi",
        |      "connectors": [
        |        { "name": "duckdb", "type": "duckdb" },
        |        { "name": "td", "type": "trino", "properties": { "useSSL": false, "retries": 3 } }
        |      ]
        |    }
        |  ]
        |}""".stripMargin

    withConfigDir("profiles.json", profileContent) { dir =>
      val profile = Profile.getProfile("multi", dir)
      profile shouldBe defined
      val td = profile.get.connectors.find(_.name == "td").get
      td.properties.get("useSSL") shouldBe Some(false)
      td.properties.get("retries") shouldBe Some(3)
    }
  }

  test("should fail with INVALID_ARGUMENT when a profile has no connectors") {
    val profile   = Profile(name = "empty", connectors = Seq.empty)
    val exception = intercept[WvletLangException] {
      profile.defaultEngine
    }
    exception.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    exception.message shouldContain "no connectors"
  }

  test("should reject a profile whose connector uses a reserved catalog name") {
    val profileContent =
      """{
        |  "profiles": [
        |    {
        |      "name": "test",
        |      "connectors": [
        |        { "name": "local", "type": "wvlet", "default": true },
        |        { "name": "tpch", "type": "trino", "host": "localhost" }
        |      ]
        |    }
        |  ]
        |}""".stripMargin

    withConfigDir("profiles.json", profileContent) { dir =>
      val exception = intercept[WvletLangException] {
        Profile.getProfile("test", dir)
      }
      exception.statusCode shouldBe StatusCode.INVALID_ARGUMENT
      exception.message shouldContain "Connector 'tpch'"
      exception.message shouldContain "reserved name"
    }
  }

  test("should reject the device names gpu and cpu as connector names") {
    List("gpu", "CPU").foreach { n =>
      val profile = Profile("test", Seq(ConnectorConfig(name = n, `type` = "duckdb")))
      val e       = intercept[WvletLangException](profile.checkConnectorNames())
      e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    }
  }

  test("should reject a connector named after a wvlet engine connector's catalog") {
    val profile = Profile(
      "test",
      Seq(
        ConnectorConfig(name = "local", `type` = "wvlet", default = true),
        ConnectorConfig(name = "wvlet", `type` = "duckdb")
      )
    )
    val e = intercept[WvletLangException](profile.checkConnectorNames())
    e.message shouldContain "catalog name of wvlet engine connector 'local'"
  }

  test("should accept a connector named after a remote wvlet server's catalog") {
    val profile = Profile(
      "test",
      Seq(
        ConnectorConfig(name = "remote", `type` = "wvlet", host = Some("localhost")),
        ConnectorConfig(name = "wvlet", `type` = "duckdb")
      )
    )
    profile.checkConnectorNames() shouldBe profile
  }

  test("should accept an engine connector named after its own catalog") {
    val profile = Profile.defaultWvletProfile
    profile.checkConnectorNames() shouldBe profile
  }

  test("should give only in-process wvlet connectors without storage the default lstore") {
    val profile = Profile(
      "test",
      Seq(
        ConnectorConfig(name = "plain", `type` = "wvlet", default = true),
        ConnectorConfig(name = "log", `type` = "wvlet", properties = Map("lstore" -> "db")),
        ConnectorConfig(
          name = "schemas",
          `type` = "wvlet",
          properties = Map("lstoreSchemas" -> "dbs")
        ),
        ConnectorConfig(name = "iceberg", `type` = "wvlet", properties = Map("warehouse" -> "wh")),
        ConnectorConfig(name = "remote", `type` = "wvlet", host = Some("localhost")),
        ConnectorConfig(name = "duckdb", `type` = "duckdb")
      )
    ).withDefaultLStore("/work/target/lstore")
    profile.connectors.map(c => c.name -> c.properties) shouldBe
      Seq(
        "plain"   -> Map("lstoreSchemas" -> "/work/target/lstore"),
        "log"     -> Map("lstore" -> "db"),
        "schemas" -> Map("lstoreSchemas" -> "dbs"),
        "iceberg" -> Map("warehouse" -> "wh"),
        "remote"  -> Map.empty,
        "duckdb"  -> Map.empty
      )
  }

  test("read a profile when another one needs a variable that isn't set") {
    val content =
      """{"profiles": [
        |  {"name": "other", "connectors": [{"name": "t", "type": "trino", "host": "${NO_SUCH_VAR}"}]},
        |  {"name": "local", "connectors": [{"name": "d", "type": "duckdb"}]}
        |]}""".stripMargin
    withConfigDir("profiles.json", content) { dir =>
      Profile.requireProfile("local", dir).name shouldBe "local"
      intercept[WvletLangException](Profile.requireProfile("other", dir)).message shouldContain
        "NO_SUCH_VAR"
      intercept[WvletLangException](Profile.requireProfile("x", dir)).message shouldContain
        "other, local"
    }
  }

  test("fail on an unknown profile and list the known ones") {
    val content =
      """{"profiles": [
        |  {"name": "production", "connectors": [{"name": "d", "type": "duckdb"}]},
        |  {"name": "local", "connectors": [{"name": "d", "type": "duckdb"}]}
        |]}""".stripMargin
    withConfigDir("profiles.json", content) { dir =>
      Profile.requireProfile("local", dir).name shouldBe "local"
      val e = intercept[WvletLangException](Profile.requireProfile("prodution", dir))
      e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
      e.message shouldContain "No profile 'prodution'"
      e.message shouldContain "production, local"
    }
  }

  test("fail on a profile name without a profile file") {
    val e = intercept[WvletLangException](Profile.requireProfile("p", "target/no-such-folder"))
    e.message shouldContain "doesn't exist"
  }

  test("tell loopback hosts by their spelling") {
    List("localhost", "127.0.0.1", "127.1.2.3", "::1", "[::1]").foreach { h =>
      ConnectorConfig.isLoopbackHost(h) shouldBe true
    }
    List("wvlet.example.com", "127.example.com", "localhost.example.com", "10.0.0.1").foreach { h =>
      ConnectorConfig.isLoopbackHost(h) shouldBe false
    }
  }

  test("should end a null in any place of a profile in a profile or an error") {
    val fields = List(
      "name"       -> "\"c\"",
      "type"       -> "\"trino\"",
      "host"       -> "\"h\"",
      "port"       -> "1",
      "user"       -> "\"u\"",
      "password"   -> "\"p\"",
      "useHttps"   -> "true",
      "catalog"    -> "\"c\"",
      "schema"     -> "\"s\"",
      "default"    -> "true",
      "properties" -> "{\"catalogs\": [\"a\"]}"
    )
    val connectors = fields.map { (nulled, _) =>
      fields
        .map((k, v) =>
          s""""${k}": ${
              if k == nulled then
                "null"
              else
                v
            }"""
        )
        .mkString("[{", ", ", "}]")
    }
    val more =
      List("null", "[null]", """[{"name": "c", "type": "wvlet"}, null]""") ++
        List("catalogs", "lstore", "schema").flatMap { k =>
          List("wvlet", "oltp", "trino", "iceberg_rest").flatMap { t =>
            List("null", "[null]").map(v =>
              s"""[{"name": "c", "type": "${t}", "properties": {"${k}": ${v}}}]"""
            )
          }
        }
    val crashes = (connectors ++ more).flatMap { cs =>
      withConfigDir("profiles.json", s"""{"profiles": [{"name": "p", "connectors": ${cs}}]}""") {
        dir =>
          try
            val p = Profile.requireProfile("p", dir)
            p.connectors
              .foreach { c =>
                c.dbType
                c.connectionSchema
                c.schemaFile
                c.listedCatalogs
                c.hostedCatalogs
              }
            p.servedCatalogs
            p.checkServedCatalogs()
            p.withEngineOverrides(Some("c"), Some("s")).checkConnectorNames()
            p.withDefaultLStore("x")
            None
          catch
            case e: WvletLangException =>
              None
            case e: Exception =>
              Some(s"${cs}: ${e}")
      }
    }
    crashes shouldBe Nil

    def connector(json: String) = s"""{"profiles": [{"name": "p", "connectors": [${json}]}]}"""
    withConfigDir(
      "profiles.json",
      connector("""{"name": "c", "type": "wvlet", "properties": {"lstore": null, "k": 1,
          | "tables": {"t": null, "u": "u.csv", "n": {"x": null}}}}""".stripMargin)
    ) { dir =>
      Profile.requireProfile("p", dir).defaultEngine.properties shouldBe
        Map("k" -> 1, "tables" -> Map("u" -> "u.csv", "n" -> Map.empty))
    }
    List(
      "null" -> "the list of connectors of profile 'p' has a null",
      """{"name": "c", "type": "trino", "properties": {"catalogs": ["a", null]}}""" ->
        "the list c.properties.catalogs of profile 'p' has a null",
      """{"name": "c", "type": "hive", "properties": {"session": {"a": [[1, null]]}}}""" ->
        "the list c.properties.session.a of profile 'p' has a null"
    ).foreach { (json, message) =>
      withConfigDir("profiles.json", connector(json)) { dir =>
        val e = intercept[WvletLangException](Profile.requireProfile("p", dir))
        e.message shouldContain "profiles.json"
        e.message shouldContain message
      }
    }
  }

end ProfileTest
