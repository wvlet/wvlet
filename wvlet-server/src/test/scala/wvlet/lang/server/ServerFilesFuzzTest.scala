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
package wvlet.lang.server

import wvlet.lang.api.UrlRedaction
import wvlet.lang.api.WvletLangException
import wvlet.lang.server.auth.ApiKeyAuthenticator
import wvlet.lang.server.job.EcsWorkerConfig
import wvlet.lang.server.job.MachineConfig
import wvlet.lang.server.job.QueueConfig
import wvlet.lang.test.JsonMutator
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.*
import wvlet.uni.log.LogLevel
import wvlet.uni.log.Logger
import wvlet.uni.test.UniTest
import wvlet.uni.test.check.Gen

import java.nio.file.Files
import java.nio.file.Path
import scala.util.Random
import scala.util.Try

/**
  * A mistake in one of the server's files must stop the server with an error that names the file.
  * See design/testing.md
  */
class ServerFilesFuzzTest extends UniTest:

  override protected def fuzzConfig = super
    .fuzzConfig
    .withSeed(1)
    .withSlowInputMillis(2000)
    .withCorpusDir("wvlet-server/src/test/resources/fuzz")

  private val folder: Path = Files.createTempDirectory("server-files-fuzz")

  // A line for each file that is read made a log of 400 MB
  private val loggers = Seq(classOf[ServerFiles], QueueConfig.getClass).map(c =>
    Logger(c.getName.stripSuffix("$"))
  )

  private val logLevels = loggers.map(_.getLogLevel)

  override def beforeAll: Unit = loggers.foreach(_.setLogLevel(LogLevel.WARN))

  override def afterAll: Unit =
    loggers.zip(logLevels).foreach(_.setLogLevel(_))
    Files.list(folder).forEach(f => Files.delete(f))
    Files.delete(folder)

  private var read = 0

  /**
    * The names and values in a JSON text, each by itself and without its escapes, or the text if it
    * isn't JSON
    */
  private def textsOf(json: String): Seq[String] =
    def walk(v: JSONValue): Seq[String] =
      v match
        case o: JSONObject =>
          o.v.flatMap((k, x) => k +: walk(x))
        case a: JSONArray =>
          a.v.flatMap(walk)
        case s: JSONString =>
          Seq(s.v)
        case _ =>
          Nil
    Try(walk(JSON.parse(json))).getOrElse(Seq(json))

  /** Runs `body`, which may only fail with an error that has one of the `names` */
  private def check(text: String, names: String*)(body: => Unit): Unit =
    try
      body
      read += 1
    catch
      case e: WvletLangException if !e.statusCode.isBug =>
        // A URL in the settings may hold a secret. A change may also make it no URL (`https:/u:p@h`)
        def isHidden(s: String) = !UrlRedaction.redact(s).contains("hunter2")
        val secrets             = textsOf(text).filter(_.contains("hunter2"))
        if names.contains(ServerFiles.Settings) &&
          (secrets.nonEmpty && secrets.forall(isHidden) || isHidden(e.getMessage))
        then
          e.getMessage shouldNotContain "hunter2"
        if !names.exists(e.getMessage.contains) then
          throw IllegalStateException(
            s"The error doesn't name the file: ${e.getMessage}\n${text}",
            e
          )

  private def fuzzFile(name: String, seeds: String*)(load: Path => Unit): Unit =
    val path                      = folder.resolve(name)
    def loadText(t: String): Unit =
      // Files.writeString refuses half of a surrogate pair, and getBytes replaces it
      val bytes = t.getBytes("UTF-8")
      Files.write(path, bytes)
      try check(String(bytes, "UTF-8"), name)(load(path))
      finally Files.delete(path)
    seeds.foreach { s =>
      Files.writeString(path, s)
      load(path)
    }
    read = 0
    val target  = s"server-${name.takeWhile(_ != '.')}"
    val mutator = JsonMutator(seeds, ServerFilesFuzzTest.words)
    val texts   = Gen(p => mutator.next(Random(p.rng.nextLong())))
    fuzzGen(s"${target}-changed", texts)(loadText)
    info(s"${name}: ${read} changed files were read without an error")
    read >= 20 shouldBe true
    fuzzString(target).withSeeds(seeds*)(loadText)

  test("should read any server.jsonc or name it in an error") {
    fuzzFile(
      ServerFiles.Settings,
      """{"port": 9090, "host": "0.0.0.0", "allowedHosts": ["a.example.com"], "profile": "p",
        | "maxRunningQueries": 4, "maxQueryMemory": "10GB", "lowMemoryKillerDelay": "5s",
        | "maxQueryRunTime": "1h", "allowRemote": ["s3://b/x"], "duckdbExternalAccess": false,
        | "projectsDir": "/a/b", "jobRetention": "30d", "maxTokenDays": 90}""".stripMargin,
      """{"authentication": "none", "clusterPort": 9091, "clusterMode": "auto",
        | "clusterWorkers": "0-4", "clusterWorkerIdle": "5m", "clusterWorkerMemory": "4GB",
        | "clusterExchange": "s3://b/exchange"}""".stripMargin
    )(p => ServerFiles(p.getParent.toString).load(WvletServerOptions()))
  }

  test("should read any api-keys.json or name it in an error") {
    fuzzFile(
      ServerFiles.ApiKeys,
      s"""{"keys": [{"sha256": "${"0a" * 32}", "user": "a", "groups": ["g"], "org": "acme"},
         |  {"sha256": "${"1b" * 32}", "user": "b"}]}""".stripMargin
    )(p => ApiKeyAuthenticator.load(p.toString))
  }

  test("should read any queues.jsonc or name it in an error") {
    fuzzFile(
      ServerFiles.Queues,
      """{"queues": {"interactive": {"maxRunning": 8, "weight": 3},
        |   "batch": {"maxRunning": 4, "maxQueued": 100, "priority": -1, "target": "server",
        |     "queues": {"acme": {"maxRunning": 3}, "${org}": {"maxRunning": 1}}},
        |   "users": {"queues": {"${user}": {"maxRunning": 2}}}},
        | "selectors": [{"clientTag": "nightly", "queue": "batch/${org}"},
        |   {"kind": ["query", "statement"], "group": "analysts", "queue": "interactive"},
        |   {"org": "beta", "source": "etl", "queue": "users/${user}"}]}""".stripMargin
    )(p => QueueConfig.load(p.toString))
  }

  test("should read any machines.jsonc or name it in an error") {
    fuzzFile(
      ServerFiles.Machines,
      """{"machines": {"spark": {"cpus": 20, "memory": "100GB", "benchCores": "5-9,15-19"},
        |    "mac": {"cpus": 8, "memory": "16GB", "onlyNamed": true}},
        | "pools": {"near": {"launcher": "local", "command": ["python3", "/opt/runner.py"],
        |     "account": "w", "cpus": 2, "memory": "2GB", "maxRunning": 2},
        |   "fn": {"launcher": "lambda", "region": "us-east-1", "function": "f",
        |     "timeoutSeconds": 900, "server": "https://w.example.com", "cpus": 2, "memory": "4GB",
        |     "maxRunning": 10, "launchTimeoutSeconds": 60},
        |   "tasks": {"launcher": "ecs", "region": "us-east-1", "cluster": "c",
        |     "taskDefinition": "t", "container": "q", "subnets": ["s"], "publicIp": false,
        |     "server": "https://w.example.com", "cpus": 2, "memory": "4GB", "maxRunning": 10}},
        | "logs": {"perTask": "10MB", "total": "1GB"}, "leaseSeconds": 60}""".stripMargin
    )(p => MachineConfig.load(p.toString))
  }

  test("should read any workers.jsonc or name it in an error") {
    fuzzFile(
      ServerFiles.Workers,
      """{"launcher": "ecs", "region": "us-east-1", "cluster": "c", "taskDefinition": "workers",
        | "container": "wvlet", "subnets": ["subnet-1"], "cpus": 8,
        | "coordinator": "http://10.0.1.5:9091/"}""".stripMargin
    )(p => EcsWorkerConfig.load(p.toString))
  }

  test("should read any locations.jsonc or name it in an error") {
    fuzzFile(
      ServerFiles.Locations,
      """{"locations": {"raw": {"path": "s3://b/raw"}, "tmp": {"path": "/data/tmp"},
        | "acme": {"path": "s3://acme/x", "role": "arn:aws:iam::123456789012:role/r",
        |   "externalId": "e-1"},
        | "gcs": {"path": "gs://b/x", "profile": "p"}}}""".stripMargin
    )(p => LocationConfig.load(p.toString))
  }

  test("should read any databases.json or name it in an error") {
    fuzzFile(
      ServerFiles.Databases,
      """{"databases": {"sales": {"path": "s3://b/sales",
        |   "role": "arn:aws:iam::123456789012:role/r", "externalId": "e", "manyFiles": true},
        | "disk": {"path": "/data/local/"}, "az": {"path": "az://c/x"}}}""".stripMargin
    ) { p =>
      val databases = DatabaseConfig.read(p)
      if databases.nonEmpty then
        DatabaseConfig.parse(DatabaseConfig.render(databases)) shouldBe databases
    }
  }

end ServerFilesFuzzTest

object ServerFilesFuzzTest:
  private val words = Seq(
    "0-2147483647",
    "99999999999-1",
    "0-4095,0-4095",
    "10GB",
    "1.5",
    "99999999999999999999GB",
    "9223372036854775807m",
    "9999999999999999d",
    "http://[::1",
    "http://h:99999",
    "https://user:hunter2@h/x",
    "s3://b/../x",
    "${user}",
    "${org}/x",
    "default"
  )
