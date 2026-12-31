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

import wvlet.lang.access.AccessPolicyFile
import wvlet.lang.access.FileAccessControl
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.WvletProject
import wvlet.lang.test.JsonMutator
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.*
import wvlet.uni.log.LogLevel
import wvlet.uni.log.Logger
import wvlet.uni.test.UniTest
import wvlet.uni.test.check.Gen

import java.nio.file.Files
import java.nio.file.Path
import java.time.ZonedDateTime
import scala.util.Random
import scala.util.Try

/**
  * A mistake in a settings file must end in an error for its author that names the file, and soon.
  * See design/testing.md
  */
class ConfigFilesFuzzTest extends UniTest:

  override protected def fuzzConfig = super
    .fuzzConfig
    .withSeed(1)
    .withSlowInputMillis(2000)
    .withCorpusDir("wvlet-runner/src/test/resources/fuzz")

  private val folder: Path = Files.createTempDirectory("config-fuzz")

  // Its warnings of unknown keys, one or more per input, made a log of 500 MB
  private val projectLogger = Logger("wvlet.lang.compiler.WvletProject")
  private val logLevel      = projectLogger.getLogLevel

  override def beforeAll: Unit = projectLogger.setLogLevel(LogLevel.ERROR)

  override def afterAll: Unit =
    projectLogger.setLogLevel(logLevel)
    Files.list(folder).forEach(f => Files.delete(f))
    Files.delete(folder)

  private var read = 0

  private val Named = "\"(name|type|host|user|catalog|schema)\"\\s*:\\s*[^,}]*(?<!user:)hunter2".r
  // An error names the environment variable that isn't set
  private val Variable = "\\$\\{?\\w*hunter2".r

  private val shownFields = Set("name", "type", "host", "user", "catalog", "schema")

  // Whether a field name or the text of a field that errors show has the password, as the error
  // about the old flat format does. That of a URL is hidden
  private def isShown(v: JSONValue): Boolean =
    v match
      case o: JSONObject =>
        o.v
          .exists { (k, x) =>
            k.contains("hunter2") || (
              x match
                case JSONString(value) =>
                  shownFields(k) && value.replace("user:hunter2", "").contains("hunter2")
                case _ =>
                  isShown(x)
            )
          }
      case JSONArray(xs) =>
        xs.exists(isShown)
      case _ =>
        false

  // Files.writeString refuses half of a surrogate pair
  private def write(name: String, text: String): Unit = Files.write(
    folder.resolve(name),
    text.getBytes("UTF-8")
  )

  /** Runs `body`, which may only fail with an error that has one of the `names` */
  private def check(text: String, names: String*)(body: => Unit): Unit =
    try
      body
      read += 1
    catch
      case e: WvletLangException if !e.statusCode.isBug =>
        // An error may end up in a log. A change may also move the password to a name, which is shown
        val hasSecretName =
          List(Named, Variable).exists(_.findFirstIn(text).isDefined) ||
            Try(isShown(JSON.parse(text))).getOrElse(false)
        if !hasSecretName then
          e.getMessage shouldNotContain "hunter2"
        if !names.exists(e.getMessage.contains) then
          throw IllegalStateException(
            s"The error doesn't name the file: ${e.getMessage}\n${text}",
            e
          )

  private def fuzzFile(target: String, seeds: String*)(body: String => Unit): Unit =
    read = 0
    val mutator = JsonMutator(seeds, ConfigFilesFuzzTest.words)
    val texts   = Gen(p => mutator.next(Random(p.rng.nextLong())))
    fuzzGen(s"${target}-changed", texts)(body)
    info(s"${target}: ${read} changed files were read without an error")
    read >= 20 shouldBe true
    fuzzString(target).withSeeds(seeds*)(body)

  test("should read any profiles.json or name it in an error") {
    fuzzFile(
      "profiles",
      """{"profiles": [
        |  {"name": "p", "connectors": [
        |    {"name": "td", "type": "trino", "host": "api.example.com", "port": 443, "user": "u",
        |     "password": "hunter2", "useHttps": true, "catalog": "td", "schema": "d", "default": true,
        |     "properties": {"catalogs": ["a", "b"], "k": 1, "n": {"x": null}}},
        |    {"name": "lake", "type": "iceberg_rest", "host": "https://example.com/v1",
        |     "properties": {"warehouse": "w"}},
        |    {"name": "w", "type": "wvlet", "properties": {"lstore": "target/db"}},
        |    {"name": "o", "type": "oltp", "properties": {"schema": "a.wv"}}]},
        |  {"name": "q", "connectors": []}]}""".stripMargin,
      """{"profiles": [{"name": "p", "type": "trino", "host": "h", "password": "hunter2"}]}"""
    ) { text =>
      write("profiles.json", text)
      check(text, "profiles.json", "'p'") {
        Profile
          .getProfile("p", folder.toString)
          .foreach { p =>
            p.defaultEngine
            p.connectors
              .foreach { c =>
                c.connectionSchema
                c.schemaFile
                c.listedCatalogs
                c.hostedCatalogs
              }
            p.withEngineOverrides(Some("c"), Some("s")).checkConnectorNames()
            p.withDefaultLStore("x")
          }
      }
    }
  }

  test("should read any wvlet.json or name it in an error") {
    fuzzFile(
      "manifest",
      """{"name": "shop", "target": {"catalog": "c", "schema": "s"}, "runAs": "etl",
        |  "vars": {"day": "2024-01-01", "n": 10, "r": 0.5, "all": false}}""".stripMargin
    ) { text =>
      check(text, "wvlet.json")(WvletProject.parseManifest(text, "a/wvlet.json"))
    }
  }

  test("should read any access policy file or name it in an error") {
    val path = folder.resolve("access.json")
    fuzzFile(
      "access-policy",
      """{"admins": ["root"], "groups": {"analysts": ["a", "b"]}, "orgAdmins": {"acme": ["c"]},
        |  "grants": [{"privilege": "select", "on": "table c.s.t", "to": "group analysts"},
        |    {"privilege": "usage", "on": "schema c.s", "to": "user a"}]}""".stripMargin
    ) { text =>
      write("access.json", text)
      check(text, "access.json") {
        val policy = FileAccessControl(path.toString).policy
        AccessPolicyFile.parse(AccessPolicyFile.render(policy)) shouldBe policy
      }
    }
  }

  test("should end any cron expression in its times or an error") {
    val now = ZonedDateTime.parse("2024-02-29T23:59:30Z")
    fuzzString("cron").withSeeds(
      "0 2 * * *",
      "*/15 9-17 1,15 2-12/2 1-5",
      "0 0 29 2 *",
      "0 0 31 4 7"
    ) { text =>
      check(text, "ron expression") {
        val schedule = CronSchedule.parse(text)
        if schedule.canFire then
          schedule.nextAfter(now).isAfter(now) shouldBe true
          schedule.prevAtOrBefore(now).isAfter(now) shouldBe false
      }
    }
  }

end ConfigFilesFuzzTest

object ConfigFilesFuzzTest:
  /** Parts of the values that settings have, for the mutator */
  val words: Seq[String] = Seq(
    "0-2147483647",
    "99999999999-1",
    "10GB",
    "1.5",
    "99999999999999999999GB",
    "9223372036854775807m",
    "[::1",
    "http://h:99999",
    "table a",
    "user "
  )

end ConfigFilesFuzzTest
