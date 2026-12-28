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
import wvlet.lang.api.v1.job.TaskAttempt
import wvlet.lang.server.job.AwsJsonApi.*
import wvlet.lang.server.job.FakeEcs.*
import wvlet.uni.cloud.AwsCredentials
import wvlet.uni.cloud.AwsCredentialsProvider
import wvlet.uni.json.JSON.*
import wvlet.uni.test.UniTest

import java.util.concurrent.atomic.AtomicLong

/** The ECS launcher against [[FakeEcs]] */
class EcsQuerierLauncherTest extends UniTest:
  private val Code = "wvc_secret"

  private class Env(change: EcsLauncherConfig => EcsLauncherConfig):
    val ecs    = FakeEcs()
    val clock  = AtomicLong(1000000L)
    val config = change(
      EcsLauncherConfig(
        "us-east-1",
        "c",
        "queriers:3",
        "querier",
        Seq("subnet-1", "subnet-2"),
        "https://wvlet.example.com",
        endpoint = Some(ecs.endpoint)
      )
    )

    def newLauncher() = EcsQuerierLauncher(
      "pool",
      config,
      AwsCredentialsProvider.static(AwsCredentials("AKID", "SECRET")),
      pauseMillis = 5,
      clock = () => clock.get
    )

    val launcher = newLauncher()

    def attempt(n: Int)                    = TaskAttempt(s"job${n}", s"attempt${n}")
    def request(n: Int)                    = QuerierLaunch(attempt(n), s"launch${n}", Code, 120)
    def launch(n: Int = 1): Option[String] = launcher.launch(request(n))
    def check(n: Int = 1): Option[LaunchedQueriers] =
      clock.addAndGet(6000)
      launcher.check(Seq(attempt(n))).get(attempt(n))

  end Env

  private def withEnv(change: EcsLauncherConfig => EcsLauncherConfig = identity)(
      body: Env => Unit
  ): Unit =
    val env = Env(change)
    try
      body(env)
    finally
      env.launcher.close()
      env.ecs.close()

  private def messageOf(body: => Any): String = intercept[IllegalStateException](body).getMessage

  test("should ask for one container without a public address, whose request has no command") {
    withEnv() { e =>
      val arn = e.launch()
      arn shouldBe Some(e.ecs.all.head.arn)
      val call = e.ecs.calls("RunTask").head
      call.authorization shouldContain "/us-east-1/ecs/aws4_request"
      call.authorization shouldContain "content-type;host;x-amz-date;x-amz-target"
      val b = call.body
      (b.string("cluster"), b.string("taskDefinition"), b.string("launchType")) shouldBe
        (Some("c"), Some("queriers:3"), Some("FARGATE"))
      (b.string("clientToken"), b.string("startedBy")) shouldBe
        (Some("launch1"), Some("wvlet/launch1"))
      b.field("capacityProviderStrategy") shouldBe None
      b.toJSON shouldContain "\"assignPublicIp\":\"DISABLED\""
      b.toJSON shouldContain "\"subnets\":[\"subnet-1\",\"subnet-2\"]"
      val c = e.ecs.all.head
      c.environment shouldBe Map(QuerierLauncher.CodeVariable -> Code)
      c.command.mkString(" ") shouldBe
        "--server https://wvlet.example.com --machine pool --attempt job1/attempt1 " +
        "--runner-id launch1 --launch-seconds 120 --folder ~"
      e.check() shouldBe Some(LaunchedQueriers(1))
    }
  }

  test("should use a capacity provider in place of the launch type") {
    withEnv(_.withCapacityProvider("FARGATE_SPOT").withSecurityGroups(Seq("sg-1"))) { e =>
      e.launch()
      val b = e.ecs.calls("RunTask").head.body
      b.string("launchType") shouldBe None
      b.toJSON shouldContain "\"capacityProvider\":\"FARGATE_SPOT\""
      b.toJSON shouldContain "\"securityGroups\":[\"sg-1\"]"
    }
  }

  test("should start one container when answers are lost or calls are throttled") {
    withEnv() { e =>
      e.ecs
        .failNext(
          "RunTask",
          LostAnswer,
          Refused(400, "ThrottlingException", "Rate exceeded"),
          Refused(500, "ServerException")
        )
      e.launch() shouldBe Some(e.ecs.all.head.arn)
      (e.ecs.calls("RunTask").size, e.ecs.all.size) shouldBe (4, 1)
      e.ecs.calls("RunTask").map(_.body.toJSON).distinct.size shouldBe 1
    }
  }

  test("should say why no container starts, and never the code") {
    withEnv() { e =>
      e.ecs
        .failNext(
          "RunTask",
          Refused(400, "com.amazonaws.ecs#AccessDeniedException", s"Not allowed: ${Code}"),
          NothingStarted("RESOURCE:MEMORY")
        )
      messageOf(e.launch(1)) shouldBe "AccessDeniedException: Not allowed: ***"
      messageOf(e.launch(2)) shouldBe "ECS started no container: RESOURCE:MEMORY"
      e.ecs.calls("RunTask").size shouldBe 2
      // There is nothing to stop
      e.launcher.stop(e.attempt(1), hasReported = false)
      e.launcher.stop(e.attempt(2), hasReported = false)
      (e.ecs.calls("ListTasks").size, e.ecs.calls("StopTask").size) shouldBe (0, 0)
    }
  }

  test("should fail without credentials") {
    withEnv() { e =>
      val launcher = EcsQuerierLauncher("pool", e.config, AwsCredentialsProvider.anonymous)
      try messageOf(launcher.launch(e.request(1))) shouldContain "NoCredentials"
      finally launcher.close()
      e.ecs.calls("RunTask") shouldBe Nil
    }
  }

  test("should stop the container of a launch whose answer never came") {
    withEnv() { e =>
      val other = e.ecs.add("wvlet/another")
      e.ecs.failNext("RunTask", Seq.fill(5)(LostAnswer)*)
      messageOf(e.launch()) shouldContain "NoAnswer"
      e.ecs.running.size shouldBe 2
      e.launcher.stop(e.attempt(1), hasReported = false)
      e.ecs.running.map(_.arn) shouldBe Seq(other.arn)
    }
  }

  test("should stop it also when the last call was refused for good") {
    withEnv() { e =>
      e.ecs.failNext("RunTask", LostAnswer, Refused(400, "AccessDeniedException"))
      messageOf(e.launch()) shouldContain "AccessDenied"
      e.launcher.stop(e.attempt(1), hasReported = false)
      (e.ecs.all.size, e.ecs.running) shouldBe (1, Nil)
    }
  }

  test("should sweep up containers of launches that are over, and no others") {
    withEnv() { e =>
      (1 to 120).foreach(e.launch(_))
      val other = e.ecs.add("someone")
      val over  = Set(3, 115).map(n => (e.attempt(n), s"launch${n}"))
      e.ecs.failNext("StopTask", Refused(400, "AccessDeniedException"))
      e.launcher.sweep((a, id) => over((a, id)))
      e.ecs.running.size shouldBe 121
      // Not again at once
      e.launcher.sweep((a, id) => over((a, id)))
      e.ecs.running.size shouldBe 121
      e.clock.addAndGet(300000)
      e.launcher.sweep((a, id) => over((a, id)))
      e.ecs.running.size shouldBe 119
      e.ecs.running.map(_.arn) shouldContain other.arn
      e.ecs.all.filter(_.stopped.isDefined).map(_.startedBy).toSet shouldBe
        Set("wvlet/launch3", "wvlet/launch115")
    }
  }

  test("should tell the end of a container before ECS has cleaned up, and stop the rest") {
    withEnv() { e =>
      val arn = e.launch().get
      e.ecs.end(arn, Stopped("", exitCode = Some(137), isDeprovisioning = true))
      e.check().get.ended("launch1") shouldContain "exit code 137"
      e.launcher.stop(e.attempt(1), hasReported = false)
      e.ecs.calls("StopTask").size shouldBe 1
    }
  }

  test("should stop a container that is given up before its name is known") {
    withEnv() { e =>
      e.ecs.onStart = _ => e.launcher.stop(e.attempt(1), hasReported = false)
      e.launch()
      e.ecs.running shouldBe Nil
      e.check() shouldBe None
    }
  }

  test("should look after the containers that a server before this one started") {
    withEnv() { e =>
      val arn = e.launch(1)
      e.launch(2)
      val other = e.ecs.add("someone")
      val next  = e.newLauncher()
      try
        next.resume(e.attempt(1), "launch1", arn)
        // The server ended before it wrote the name down
        next.resume(e.attempt(2), "launch2", None)
        next.check(Seq(e.attempt(1), e.attempt(2))) shouldBe
          Map(e.attempt(1) -> LaunchedQueriers(1), e.attempt(2) -> LaunchedQueriers(1))
        next.stop(e.attempt(1), hasReported = false)
        next.stop(e.attempt(2), hasReported = false)
        next.stop(e.attempt(3), hasReported = false)
        e.ecs.running.map(_.arn) shouldBe Seq(other.arn)
      finally
        next.close()
    }
  }

  test("should tell why a container stopped") {
    withEnv() { e =>
      val arn = e.launch().get
      e.ecs
        .end(
          arn,
          Stopped(
            "Essential container in task exited",
            containerReason = Some("OutOfMemoryError: Container killed due to memory usage"),
            exitCode = Some(137)
          )
        )
      val ended = e.check().get
      ended.alive shouldBe 0
      ended.ended("launch1") shouldBe
        "its container stopped: Essential container in task exited; OutOfMemoryError: " +
        "Container killed due to memory usage; exit code 137"
      // Nothing is left to ask or to stop
      val asked = e.ecs.calls("DescribeTasks").size
      e.check() shouldBe Some(ended)
      e.launcher.stop(e.attempt(1), hasReported = false)
      (e.ecs.calls("DescribeTasks").size, e.ecs.calls("StopTask").size) shouldBe (asked, 0)
    }
  }

  test("should take a container that ECS doesn't show for ended only after a while") {
    withEnv() { e =>
      e.ecs.forget(e.launch().get)
      e.check() shouldBe Some(LaunchedQueriers(1))
      e.clock.addAndGet(120000)
      e.check().get.ended("launch1") shouldContain "ECS doesn't know its container"
    }
  }

  test("should learn nothing about containers from a failed call, and ask less often") {
    withEnv() { e =>
      e.launch()
      e.ecs.failNext("DescribeTasks", Seq.fill(2)(Refused(400, "ThrottlingException"))*)
      e.check() shouldBe Some(LaunchedQueriers(1))
      e.ecs.calls("DescribeTasks").size shouldBe 1
      // 10 s after the first failure, and 20 s after the second
      e.check() shouldBe Some(LaunchedQueriers(1))
      e.ecs.calls("DescribeTasks").size shouldBe 1
      e.check()
      e.ecs.calls("DescribeTasks").size shouldBe 2
      (1 to 3).foreach(_ => e.check())
      e.ecs.calls("DescribeTasks").size shouldBe 2
      e.check()
      e.ecs.calls("DescribeTasks").size shouldBe 3
    }
  }

  test("should ask about all containers at once, 100 per call") {
    withEnv() { e =>
      (1 to 150).foreach(e.launch(_))
      e.ecs.end(e.ecs.all(120).arn, Stopped("gone"))
      e.clock.addAndGet(6000)
      val found = e.launcher.check((1 to 150).map(e.attempt))
      found.filter(_._2.alive == 0).keySet shouldBe Set(e.attempt(121))
      found.size shouldBe 150
      e.ecs.calls("DescribeTasks").map(_.body.strings("tasks").size) shouldBe Seq(100, 50)
    }
  }

  test("should stop a container after a throttled call, and report no failure to do so") {
    withEnv() { e =>
      e.launch(1)
      e.launch(2)
      e.ecs.failNext("StopTask", Refused(400, "ThrottlingException"))
      e.launcher.stop(e.attempt(1), hasReported = true)
      e.ecs.running.size shouldBe 1
      e.ecs.failNext("StopTask", Refused(400, "AccessDeniedException"))
      e.launcher.stop(e.attempt(2), hasReported = false)
      e.ecs.running.size shouldBe 1
    }
  }

  private val pool = """"launcher": "ecs", "cpus": 1, "memory": "2GB", "maxRunning": 5,
    "region": "us-east-1", "cluster": "c", "taskDefinition": "q", "container": "querier",
    "subnets": ["subnet-1"], "server": "https://wvlet.example.com/""""

  private def parse(body: String) = MachineConfig.parse(s"""{"pools": {"p": {${body}}}}""")

  private def errorOf(body: String): String = intercept[WvletLangException](parse(body)).getMessage

  test("should read a pool from the machines file") {
    parse(pool).pools("p").launcher shouldBe
      EcsLauncherConfig(
        "us-east-1",
        "c",
        "q",
        "querier",
        Seq("subnet-1"),
        "https://wvlet.example.com"
      )
    val more =
      s"""${pool}, "publicIp": true, "securityGroups": ["sg-1"], "folder": "/work",
      "capacityProvider": "FARGATE_SPOT", "endpoint": "https://vpce.example.com""""
    val c = parse(more).pools("p").launcher.asInstanceOf[EcsLauncherConfig]
    (c.publicIp, c.securityGroups, c.folder, c.capacityProvider, c.endpoint) shouldBe
      (true, Seq("sg-1"), "/work", Some("FARGATE_SPOT"), Some("https://vpce.example.com"))
  }

  test("should refuse a pool with wrong settings") {
    errorOf(pool.replace("https:", "http:")) shouldContain "must be an https URL"
    errorOf(pool.replace("\"subnet-1\"", "")) shouldContain "subnets of"
    errorOf(pool.replace("\"cluster\": \"c\",", "")) shouldContain "has no cluster"
    errorOf(s"""${pool}, "publicIp": "no"""") shouldContain "must be true or false"
    // Of the other kind of pool
    errorOf(s"""${pool}, "account": "x"""") shouldContain "unknown key 'account'"
    errorOf(pool.replace("\"ecs\"", "\"k8s\"")) shouldContain
      "must be \"ecs\" or \"lambda\" or \"local\""
  }

end EcsQuerierLauncherTest
