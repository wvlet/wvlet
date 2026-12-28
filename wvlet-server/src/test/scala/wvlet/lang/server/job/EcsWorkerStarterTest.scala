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

import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.distributed.StartedWorker
import wvlet.lang.server.job.AwsJsonApi.*
import wvlet.lang.server.job.FakeEcs.*
import wvlet.uni.cloud.AwsCredentials
import wvlet.uni.cloud.AwsCredentialsProvider
import wvlet.uni.json.JSON.*
import wvlet.uni.test.UniTest

import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit

/** The starter of cluster workers against [[FakeEcs]], whose containers run nothing */
class EcsWorkerStarterTest extends UniTest:
  private val coordinator = "http://10.0.1.5:9091"

  private def eventually(what: String)(cond: => Boolean): Unit =
    val deadline = System.currentTimeMillis() + 20_000
    while !cond && System.currentTimeMillis() < deadline do
      Thread.sleep(5)
    if !cond then
      fail(s"Timed out waiting for ${what}")

  private def configOf(ecs: FakeEcs) = EcsWorkerConfig(
    EcsLauncherConfig(
      "us-east-1",
      "c",
      "workers:3",
      "querier",
      Seq("subnet-1"),
      coordinator,
      endpoint = Some(ecs.endpoint)
    ),
    cpus = 8
  )

  private def withStarter(prepare: FakeEcs => Unit = _ => (), sweepMillis: Long = 300_000)(
      body: (FakeEcs, EcsWorkerStarter) => Unit
  ): Unit =
    val ecs = FakeEcs()
    prepare(ecs)
    val starter = EcsWorkerStarter(
      configOf(ecs),
      AwsCredentialsProvider.static(AwsCredentials("AKID", "SECRET")),
      pauseMillis = 2,
      lookMillis = 20,
      sweepMillis = sweepMillis
    )
    try
      body(ecs, starter)
    finally
      starter.close()
      ecs.close()

  private def started(ecs: FakeEcs, starter: EcsWorkerStarter, id: String): StartedWorker =
    val n = ecs.all.size
    val w = starter.start(id)
    eventually("the container")(ecs.all.size == n + 1 && w.describe.contains("arn:"))
    w

  test("should ask for a container without a public address, a secret, or a variable") {
    withStarter() { (ecs, starter) =>
      starter.slots shouldBe 4
      started(ecs, starter, "auto-x-1").isAlive shouldBe true
      val b = ecs.calls("RunTask").head.body
      b.string("taskDefinition") shouldBe Some("workers:3")
      b.string("startedBy") shouldBe Some(EcsWorkerStarter.startedByOf(coordinator))
      b.string("startedBy").get.matches("[A-Za-z0-9_/-]{1,128}") shouldBe true
      b.toJSON shouldContain "\"assignPublicIp\":\"DISABLED\""
      b.toJSON.contains("environment") shouldBe false
      ecs.all.head.command.mkString(" ") shouldBe
        s"cluster worker --coordinator ${coordinator} --id auto-x-1 --port 9092 --slots 4 " +
        "--drain-seconds 110 --max-silence-seconds 300"
    }
  }

  test("should start one container when an answer is lost") {
    withStarter(_.failNext("RunTask", LostAnswer, Refused(400, "ThrottlingException"))) {
      (ecs, starter) =>
        started(ecs, starter, "w1").isAlive shouldBe true
        ecs.calls("RunTask").size shouldBe 3
        ecs.all.size shouldBe 1
    }
  }

  test("should say why no container starts") {
    withStarter(
      _.failNext(
        "RunTask",
        Refused(400, "AccessDeniedException", "not authorized to perform: ecs:RunTask"),
        NothingStarted("RESOURCE:CPU")
      )
    ) { (ecs, starter) =>
      def failed(id: String): String =
        val w = starter.start(id)
        eventually("the failure")(!w.isAlive)
        w.describe
      failed("w1") shouldContain "not authorized to perform: ecs:RunTask"
      failed("w2") shouldContain "RESOURCE:CPU"
      ecs.all shouldBe Nil
    }
  }

  test("should stop a container that runs although each answer was lost") {
    withStarter(_.failNext("RunTask", Seq.fill(5)(LostAnswer)*)) { (ecs, starter) =>
      val w = starter.start("w1")
      eventually("the failure")(!w.isAlive)
      ecs.all.size shouldBe 1
      eventually("the sweep")(ecs.running.isEmpty)
    }
  }

  test("should tell why a container ended") {
    withStarter() { (ecs, starter) =>
      val w = started(ecs, starter, "w1")
      ecs.failNext("DescribeTasks", Refused(400, "ThrottlingException"))
      ecs.end(
        ecs.all.head.arn,
        Stopped(
          "Essential container in task exited",
          containerReason = Some("OutOfMemoryError: Container killed"),
          exitCode = Some(137),
          isDeprovisioning = true
        )
      )
      eventually("the end")(!w.isAlive)
      w.describe shouldContain "OutOfMemoryError: Container killed; exit code 137"
      w.describe shouldContain ecs.all.head.arn
      w.stop()
      ecs.calls("StopTask") shouldBe Nil
    }
  }

  test("should stop only the containers that a server at this address left behind") {
    def request(id: String) = obj(
      "overrides" ->
        obj(
          "containerOverrides" ->
            JSONArray(IndexedSeq(obj("command" -> arr(Seq("cluster", "worker", "--id", id)))))
        )
    )
    var others = Seq.empty[String]
    withStarter(
      ecs =>
        (1 to 120).foreach(i =>
          ecs.add(EcsWorkerStarter.startedByOf(coordinator), request = request(s"auto-old-${i}"))
        )
        others = Seq(
          ecs.add("wvlet/launch1", request = request("x")),
          ecs.add("someone", request = request("auto-old-1")),
          ecs.add(
            EcsWorkerStarter.startedByOf("http://10.0.1.6:9091"),
            request = request("auto-old-1")
          )
        ).map(_.arn)
      ,
      sweepMillis = 20
    ) { (ecs, starter) =>
      val w = starter.start("w1")
      eventually("the sweep")(ecs.running.size == others.size + 1)
      val sweeps = ecs.calls("ListTasks").size
      eventually("more sweeps")(ecs.calls("ListTasks").size > sweeps + 3)
      ecs.running.map(_.arn).take(others.size) shouldBe others
      w.isAlive shouldBe true
      // One whose stop failed is tried again. Sweeps may take some of the refusals before `stop` asks
      ecs.failNext("StopTask", Seq.fill(20)(Refused(400, "AccessDeniedException"))*)
      intercept[AwsApiException](w.stop())
      eventually("the next stop")(ecs.running.size == others.size)
    }
  }

  test("should stop a container that was still starting as the server stopped") {
    val ecs     = FakeEcs()
    val asked   = CountDownLatch(1)
    val starter = EcsWorkerStarter(
      configOf(ecs),
      AwsCredentialsProvider.static(AwsCredentials("AKID", "SECRET")),
      pauseMillis = 2
    )
    ecs.onStart = _ => asked.countDown()
    ecs.failNext("RunTask", FakeEcs.Slow(300))
    try
      val w = starter.start("w1")
      asked.await(20, TimeUnit.SECONDS) shouldBe true
      w.stop()
      starter.close()
      ecs.all.size shouldBe 1
      ecs.running shouldBe Nil
      starter.start("w2").isAlive shouldBe false
    finally
      ecs.close()
  }

  private val file =
    """{"launcher": "ecs", "region": "us-east-1", "cluster": "c", "taskDefinition": "workers",
       "container": "wvlet", "subnets": ["subnet-1"], "cpus": 8,
       "coordinator": "http://10.0.1.5:9091/"}"""

  test("should read the launcher file") {
    val ecs = EcsLauncherConfig("us-east-1", "c", "workers", "wvlet", Seq("subnet-1"), coordinator)
    EcsWorkerConfig.parse(file) shouldBe EcsWorkerConfig(ecs, 8)
    EcsWorkerConfig.parse(
      file.dropRight(1) + """, "port": 9000, "drainSeconds": 60, "launchTimeoutSeconds": 120,
           "securityGroups": ["sg-1"], "capacityProvider": "FARGATE_SPOT"}"""
    ) shouldBe
      EcsWorkerConfig(
        ecs.withSecurityGroups(Seq("sg-1")).withCapacityProvider("FARGATE_SPOT"),
        8,
        9000,
        60,
        120
      )
  }

  test("should refuse a launcher file with wrong settings") {
    def errorOf(text: String) =
      intercept[WvletLangException](EcsWorkerConfig.parse(text)).getMessage
    errorOf("{") shouldContain "Invalid worker launcher file workers.jsonc: malformed JSON"
    errorOf(file.replace("\"ecs\"", "\"k8s\"")) shouldContain "launcher must be \"ecs\""
    errorOf(file.replace("\"cpus\": 8,", "")) shouldContain "cpus must be an integer"
    errorOf(file.replace("[\"subnet-1\"]", "[]")) shouldContain "subnets must be a list"
    errorOf(file.replace("\"region\"", "\"publicIp\"")) shouldContain "unknown key 'publicIp'"
    Seq("10.0.1.5:9091", "http://10.0.1.5", "ftp://10.0.1.5:9091", "http://a b:1").foreach(url =>
      errorOf(file.replace("http://10.0.1.5:9091/", url)) shouldContain "coordinator must be"
    )
  }

end EcsWorkerStarterTest
