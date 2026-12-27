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
package wvlet.lang.server.job

import wvlet.lang.access.Principal
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.api.v1.job.JobKind
import wvlet.lang.server.WvletServerConfig
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.io.WriteMode
import wvlet.lang.catalog.ConnectorConfig
import wvlet.uni.test.UniTest

class QueueConfigTest extends UniTest:

  private val config = QueueConfig.parse("""{
      |  // Interactive work gets three of every four slots
      |  "queues": {
      |    "interactive": {"maxRunning": 8, "weight": 3},
      |    "batch": {
      |      "maxRunning": 4,
      |      "maxQueued": 100,
      |      "priority": -1,
      |      "queues": {
      |        "acme": {"maxRunning": 3},
      |        "${org}": {"maxRunning": 1},
      |      },
      |    },
      |    "users": {"queues": {"${user}": {"maxRunning": 2}}},
      |  },
      |  "selectors": [
      |    {"clientTag": "nightly", "queue": "batch/${org}"},
      |    {"kind": ["query", "statement"], "group": "analysts", "queue": "interactive"},
      |    {"org": "beta", "source": "etl", "queue": "users/${user}"},
      |  ],
      |}""".stripMargin)

  private def origin(
      user: String = "alice",
      org: Option[String] = None,
      groups: Set[String] = Set.empty,
      tag: Option[String] = None,
      source: Option[String] = None
  ): JobOrigin = JobOrigin(
    Principal(user, org = org),
    groups,
    JobKind.QUERY,
    clientTag = tag,
    source = source
  )

  test("should choose the queue of a flow run by its project, and know where jobs can wait") {
    val c = QueueConfig.parse(
      """{"queues": {"etl": {"queues": {"${org}": {}}}, "other": {}},
        |  "selectors": [{"project": "sales", "queue": "etl/${org}"}, {"kind": "flow_run", "queue": "other"}]}"""
        .stripMargin
    )
    val run = origin(org = Some("acme")).copy(kind = JobKind.FLOW_RUN)
    c.select(run.copy(project = Some("sales"))).toString shouldBe "etl/acme"
    c.select(run).toString shouldBe "other"
    // Queries have no project
    c.select(origin(org = Some("acme"))).toString shouldBe "default"
    Seq("etl/acme" -> true, "other" -> true, "default" -> true, "etl" -> false, "gone" -> false)
      .foreach((path, leaf) => (path, c.isLeaf(QueuePath.parse(path))) shouldBe (path, leaf))
    (c.isConfigured, QueueConfig.default.isConfigured) shouldBe (true, false)
  }

  test("should send a job to the queue of the first matching rule, else to default") {
    val tag = Some("nightly")
    config.select(origin()).toString shouldBe "default"
    config.select(origin(groups = Set("analysts"))).toString shouldBe "interactive"
    config.select(origin(org = Some("Acme"), groups = Set("analysts"), tag = tag)).toString shouldBe
      "batch/acme"
    // A rule for org queues can't take a job without an org
    config.select(origin(tag = tag)).toString shouldBe "default"
    config.select(origin(user = "bob", org = Some("beta"), source = Some("etl"))).toString shouldBe
      "users/bob"
  }

  test("should give on-demand queues the limits of their placeholder unless named") {
    def limits(path: String) = config.limitsOf(QueuePath.parse(path))
    limits("batch/acme").maxRunning shouldBe Some(3)
    limits("batch/beta").maxRunning shouldBe Some(1)
    limits("batch").maxQueued shouldBe Some(100)
    limits("batch").priority shouldBe -1
    limits("default") shouldBe QueueLimits()
  }

  test("should limit the queues inside an org's queue also when the org has its own limits") {
    val c = QueueConfig.parse("""{
        |  "queues": {"batch": {"queues": {
        |    "acme": {"maxRunning": 3},
        |    "${org}": {"maxRunning": 2, "queues": {"${user}": {"maxRunning": 1}}},
        |  }}},
        |  "selectors": [{"queue": "batch/${org}/${user}"}],
        |}""".stripMargin)
    c.limitsOf(QueuePath.parse("batch/acme")).maxRunning shouldBe Some(3)
    c.limitsOf(QueuePath.parse("batch/acme/alice")).maxRunning shouldBe Some(1)
    c.limitsOf(QueuePath.parse("batch/beta")).maxRunning shouldBe Some(2)
    c.select(origin(org = Some("acme"))).toString shouldBe "batch/acme/alice"
  }

  test("should keep a slash or a placeholder in a user name inside one queue") {
    def queueOf(user: String) =
      config.select(origin(user = user, org = Some("beta"), source = Some("etl"))).names
    queueOf("a/b") shouldBe List("users", "a%2Fb")
    queueOf("a%2Fb") shouldBe List("users", "a%252Fb")
    queueOf("${org}") shouldBe List("users", "%24{org}")
  }

  test("should let a job name a queue only when a rule would send it there") {
    val o = origin(org = Some("beta"), groups = Set("analysts"), tag = Some("nightly"))
    config.select(o).toString shouldBe "batch/beta"
    config.select(o, Some("interactive")).toString shouldBe "interactive"
    config.select(o, Some("default")).toString shouldBe "default"
    Seq("batch/acme", "batch", "nope").foreach { q =>
      val e = intercept[WvletLangException](config.select(o, Some(q)))
      e.statusCode shouldBe StatusCode.PERMISSION_DENIED
      e.getMessage shouldContain "batch/beta, interactive, default"
    }
    intercept[WvletLangException](QueueConfig.default.select(origin(), Some("batch")))
      .statusCode shouldBe StatusCode.PERMISSION_DENIED
  }

  test("should list the queues an owner's jobs may go to") {
    config.queuesFor(Principal("bob", org = Some("beta")), Set.empty).map(_.toString) shouldBe
      Set("batch/beta", "users/bob", "default")
  }

  test("should find the queues file beside the access policy unless one is given") {
    val dir = IOPath.of("target", "queue-config-test")
    FileSystem.createDirectoryIfNotExists(dir)
    val beside = dir / QueueConfig.FileName
    val other  = dir / "other.jsonc"
    FileSystem.deleteIfExists(beside)
    FileSystem.writeString(other, """{"queues": {"other": {}}}""", WriteMode.Create)

    def queuesOf(c: WvletServerConfig) =
      c.loadQueueConfig().queues.keySet.map(_.toString) - "default"
    val policy = WvletServerConfig(accessPolicy = Some((dir / "access.json").path))
    queuesOf(WvletServerConfig()) shouldBe Set.empty
    queuesOf(policy) shouldBe Set.empty
    queuesOf(WvletServerConfig(accessPolicy = Some("custom:policy"))) shouldBe Set.empty

    FileSystem.writeString(beside, """{"queues": {"beside": {}}}""", WriteMode.Create)
    queuesOf(policy) shouldBe Set("beside")
    queuesOf(policy.copy(accessPolicy = policy.accessPolicy.map(p => s"file:${p}"))) shouldBe
      Set("beside")
    queuesOf(policy.copy(queues = Some(other.path))) shouldBe Set("other")
    intercept[WvletLangException](
      queuesOf(policy.copy(queues = Some((dir / "missing.jsonc").path)))
    ).statusCode shouldBe StatusCode.FILE_NOT_FOUND
  }

  test("should read the limits of remote engines and of the CPU load") {
    val c = QueueConfig.parse("""{"engines": {"trino": {"maxRunning": 8}}, "maxCpuLoad": 1.5}""")
    (c.engines, c.maxCpuLoad) shouldBe (Map("trino" -> 8), Some(1.5))
    QueueConfig.parse("""{"maxCpuLoad": 2}""").maxCpuLoad shouldBe Some(2.0)
  }

  test("should take the target of a queue from the nearest queue that sets one") {
    val c = QueueConfig.parse("""{
        |  "queues": {
        |    "dashboards": {"target": "local"},
        |    "batch": {
        |      "target": "cluster",
        |      "queues": {
        |        "etl": {},
        |        "adhoc": {"target": "auto"},
        |        "orgs": {"queues": {"${org}": {"target": "local"}, "acme": {"maxRunning": 3}}}
        |      }
        |    }
        |  }
        |}""".stripMargin)
    def at(path: String) = c.placementOf(QueuePath.parse(path)).map(_.label)
    Seq("default", "dashboards", "batch/etl", "batch/adhoc", "batch/orgs/acme", "batch/orgs/beta")
      .map(at) shouldBe
      Seq(None, Some("local"), Some("cluster"), None, Some("local"), Some("local"))
    QueueConfig.default.placementOf(QueuePath.default) shouldBe None

    // The queues inside an org's queue are defined by the placeholder, but follow the org's target
    val orgs = QueueConfig.parse("""{
        |  "queues": {
        |    "orgs": {
        |      "queues": {
        |        "${org}": {"target": "cluster", "queues": {"etl": {}, "ui": {"target": "local"}}},
        |        "acme": {"target": "local"}
        |      }
        |    }
        |  }
        |}""".stripMargin)
    Seq("orgs/acme/etl", "orgs/beta/etl", "orgs/beta/ui").map(q =>
      orgs.placementOf(QueuePath.parse(q)).map(_.label)
    ) shouldBe Seq(Some("local"), Some("cluster"), Some("local"))
  }

  test("should take a pool of the machines file as the target of flow runs") {
    val c = QueueConfig.parse("""{
        |  "queues": {
        |    "etl": {"target": "small", "queues": {"nightly": {}, "local": {"target": "local"}}},
        |    "adhoc": {"target": "small", "serverFallback": true}
        |  }
        |}""".stripMargin)
    def at(path: String) = c.poolOf(QueuePath.parse(path)).map(p => (p.name, p.serverFallback))
    Seq("etl/nightly", "etl/local", "adhoc", "default").map(at) shouldBe
      Seq(Some(("small", false)), None, Some(("small", true)), None)
    // Queries run where they would without a target
    c.placementOf(QueuePath.parse("adhoc")) shouldBe None

    val size     = MachineCapacity(1, 1L << 30, queriers = 1)
    val pool     = PoolConfig(LocalLauncherConfig(Seq("x"), "x", "x"), 60)
    val machines = MachineConfig(Map("small" -> size), pools = Map("small" -> pool))
    c.checkedPools(machines) shouldBe c
    // A machine is no pool, and a mistake in the name of a placement is none either
    Seq(MachineConfig(Map("small" -> size.copy(queriers = 0))), MachineConfig(Map.empty)).foreach {
      m =>
        intercept[WvletLangException](c.checkedPools(m)).getMessage shouldContain
          "is small, which is no pool of the machines file"
    }
  }

  test("should tell the engines in the server's process from remote ones") {
    def engine(tpe: String, host: Option[String] = None) = JobEngine.of(
      ConnectorConfig(name = "c", `type` = tpe, host = host)
    )
    engine("wvlet") shouldBe JobEngine.Local
    engine("duckdb") shouldBe JobEngine.Local
    // Has no connector, so it runs on the DuckDB in the process
    engine("hive") shouldBe JobEngine.Local
    engine("wvlet", Some("example.com")) shouldBe JobEngine.Remote("c")
    engine("trino", Some("example.com")) shouldBe JobEngine.Remote("c")
    engine("snowflake") shouldBe JobEngine.Remote("c")
  }

  test("should refuse a file with a mistake instead of ignoring it") {
    Seq(
      """{"queues": {"q": {"target": 1}}}"""            -> "target of queue 'q' must be",
      """{"queues": {"q": {"serverFallback": true}}}""" -> "needs a pool as its target",
      """{"queues": {"q": {"target": "local", "serverFallback": true}}}""" ->
        "needs a pool as its target",
      """{"queues": {"q": {"target": "small", "serverFallback": 1}}}""" -> "true or false",
      """{"maxCpuLoad": 0}"""                                           -> "maxCpuLoad must be",
      """{"engines": {"t": {"maxRunning": 0}}}"""  -> "maxRunning of engine 't'",
      """{"engines": {"t": {"weight": 1}}}"""      -> "unknown key 'weight'",
      """{"queue": {}}"""                          -> "unknown key 'queue'",
      """{"queues": {"a": {"maxRuning": 1}}}"""    -> "unknown key 'maxRuning'",
      """{"queues": {"a": {"weight": 0}}}"""       -> "at least 1",
      """{"queues": {"a": {"maxRunning": -1}}}"""  -> "at least 0",
      """{"queues": {"a": {"maxRunning": "2"}}}""" -> "must be an integer",
      """{"queues": {"a": {"maxQueued": 0}}}"""    -> "at least 1",
      """{"queues": {"${user}": {}}}"""            -> "inside another queue",
      """{"queues": {"a": {"queues": {"${org}": {}, "b": {"queues": {"c": {}}}}}}}""" ->
        "can't have queues",
      """{"queues": {"a": {"queues": {"${org}": {}, "Acme": {}}}}}""" -> "lowercase",
      """{"queues": {"a": {"queues": {"${user}": {}, "b": {}}}}, "selectors": [{"queue": "a/b"}]}""" ->
        "name 'a/${user}'",
      """{"queues": {"a/b": {}}}"""                                      -> "invalid queue name",
      """{"queues": {"org:${org}": {}}}"""                               -> "invalid queue name",
      """{"queues": {"a": {"queues": {"${user}": {}, "${org}": {}}}}}""" -> "same queue",
      """{"queues": {"default": {"queues": {"a": {}}}}}"""               -> "can't have queues",
      """{"selectors": [{"queue": "a"}]}"""                              -> "isn't defined",
      """{"queues": {"a": {"queues": {"b": {}}}}, "selectors": [{"queue": "a"}]}""" ->
        "name one of them",
      """{"selectors": [{"user": "a"}]}"""                       -> "needs a queue",
      """{"selectors": [{"user": [], "queue": "default"}]}"""    -> "list of strings",
      """{"selectors": [{"kind": "etl", "queue": "default"}]}""" -> "unknown kind",
      """{"queues": """                                          -> "malformed JSON"
    ).foreach { (text, message) =>
      val e = intercept[WvletLangException](QueueConfig.parse(text))
      e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
      e.getMessage shouldContain message
    }
  }

end QueueConfigTest
