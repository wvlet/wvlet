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

import wvlet.lang.api.v1.frontend.FrontendRPC
import wvlet.lang.api.v1.job.*
import wvlet.lang.runner.connector.WvletServerClient
import wvlet.lang.server.job.FakeEcs
import wvlet.lang.server.job.FakeLambda
import wvlet.lang.server.job.MachineConfig
import wvlet.lang.server.job.QuerierLaunchers
import wvlet.uni.cloud.AwsCredentials
import wvlet.uni.cloud.AwsCredentialsProvider
import wvlet.uni.http.HttpServer
import wvlet.uni.test.UniTest

import java.net.ServerSocket
import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.nio.file.Files
import java.nio.file.Path
import scala.util.Try
import scala.util.Using

/** A pool of local queriers: real processes of `runner.py`, launched by a server */
class WvletServerPoolTest extends UniTest:
  private val Token  = "test-token"
  private val script =
    Iterator
      .iterate(Path.of("").toAbsolutePath)(_.getParent)
      .takeWhile(_ != null)
      .map(_.resolve("scripts/runner/runner.py"))
      .find(Files.exists(_))
      .get

  private val base = Path.of("target", "server-pool-test").toAbsolutePath
  Files.createDirectories(base)

  /**
    * @param launch
    *   the script that stands for the pool's `command`. `$n` is the number of the launch, and
    *   `$run` runs the querier
    * @param pool
    *   the settings of a pool that doesn't use the script. `$server` is the URL of the server
    */
  private class Env(dir: Path, launch: String, launchSeconds: Int, pool: Option[String] = None):
    private val port       = Using.resource(ServerSocket(0))(_.getLocalPort)
    private var stopServer = () => ()
    Files.writeString(
      file("launch.sh"),
      s"""cd '${dir}'
         |echo >> launches
         |n=$$(wc -l < launches | tr -d ' ')
         |run="python3 ${script} $$*"
         |${launch}
         |""".stripMargin
    )

    private val launcher = pool
      .map(_.replace("$server", s"http://localhost:${port}"))
      .getOrElse(s""""launcher": "local", "command": ["bash", "${file("launch.sh")}"],
           |  "account": "${sys.props("user.name")}"""".stripMargin)

    Files.writeString(
      file("machines.jsonc"),
      s"""{"pools": {"pool": {${launcher}, "cpus": 1, "memory": "1GB", "maxRunning": 2,
         |  "folder": "${dir}",
         |  "launchTimeoutSeconds": ${launchSeconds}}}, "leaseSeconds": 20}""".stripMargin
    )

    private val config = WvletServerConfig(
      port = port,
      workDir = dir.toString,
      jobsDir = Some(file("jobs").toString),
      authToken = Some(Token),
      machines = Some(file("machines.jsonc").toString)
    )

    def file(name: String): Path = dir.resolve(name)

    def read(name: String): String =
      if Files.exists(file(name)) then
        Files.readString(file(name))
      else
        ""

    def start(): Unit =
      // Else the server would take the next one, for example while another program has it
      await("the free port")(Try(ServerSocket(port).close()).isSuccess)
      val session =
        WvletServer
          .design(config)
          // The tests have no other account
          .bindProvider((machines: MachineConfig) =>
            QuerierLaunchers.of(
              machines,
              s"http://localhost:${port}",
              file("jobs").toString,
              ownAccount = "",
              AwsCredentialsProvider.static(AwsCredentials("AKID", "SECRET"))
            )
          )
          .newSession
      session.start
      stopServer = () => session.shutdown
      // Another process may have taken the port meanwhile
      session.build[HttpServer].localPort shouldBe port

    def stop(): Unit =
      stopServer()
      stopServer = () => ()

    private def rpc[A](body: FrontendRPC.RPCSyncClient => A): A =
      val client = WvletServerClient.newRPCClient(s"http://localhost:${port}", Some(Token))
      try body(client)
      finally client.close()

    def submit(command: String, timeLimitSeconds: Long = 600): String = rpc(
      _.JobApi
        .submitTask(
          TaskSubmitRequest(
            TaskSpec(command)
              .withMachine("pool")
              .withMemoryBytes(1L << 29)
              .withTimeLimitSeconds(timeLimitSeconds)
          )
        )
        .jobId
    )

    /** The status of a call with a token, or without one */
    def statusOf(path: String, token: String, body: String = "{}"): Int =
      val request = HttpRequest
        .newBuilder(URI(s"http://localhost:${port}/${path}"))
        .header("Authorization", s"Bearer ${token}")
        .header("Content-Type", "application/json")
        .POST(HttpRequest.BodyPublishers.ofString(body))
        .build()
      Using.resource(HttpClient.newHttpClient())(
        _.send(request, HttpResponse.BodyHandlers.ofString()).statusCode
      )

    def job(id: String): JobInfo = rpc(_.JobApi.getJob(JobRequest(id)))
    def cancel(id: String): Unit = rpc(_.JobApi.cancelJob(JobRequest(id)))
    def log(id: String): String  = rpc(
      _.JobApi.getTaskLog(TaskLogRequest(id, offset = Some(0L))).text
    )

    def await(what: String, seconds: Int = 40)(isDone: => Boolean): Unit =
      val until = System.nanoTime() + seconds * 1000000000L
      while !isDone do
        if System.nanoTime() > until then
          fail(s"${what} didn't happen. ${read("out")}")
        Thread.sleep(50)

    def awaitState(id: String, state: JobState): JobInfo =
      await(s"${state} of ${id}")(job(id).state == state)
      job(id)

    def processOf(name: String): Option[ProcessHandle] =
      val pid = read(name).trim
      Option
        .when(pid.nonEmpty)(ProcessHandle.of(pid.toLong))
        .flatMap(p => Option(p.orElse(null)))
        .filter(_.isAlive)

  end Env

  private val Plain = "echo $$ > querier$n.pid; exec $run"

  private def withEnv(launch: String = Plain, launchSeconds: Int = 60)(body: Env => Unit): Unit =
    val env = Env(Files.createTempDirectory(base, "run"), launch, launchSeconds)
    try
      env.start()
      body(env)
    finally
      env.stop()
      (1 to 4).flatMap(n => env.processOf(s"querier${n}.pid")).foreach(_.destroy())

  /** Containers of [[FakeEcs]] that are processes on this host */
  private def withEcs(body: (Env, FakeEcs) => Unit): Unit =
    Using.resource(FakeEcs()) { ecs =>
      val dir       = Files.createTempDirectory(base, "ecs")
      val processes = java.util.concurrent.ConcurrentHashMap[String, Process]()
      ecs.onStart =
        c =>
          val b = ProcessBuilder((Seq("python3", script.toString) ++ c.command)*)
          c.environment.foreach(b.environment.put(_, _))
          b.redirectErrorStream(true).redirectOutput(dir.resolve("out").toFile)
          val p = b.start()
          p.getOutputStream.close()
          processes.put(c.arn, p)
          p.onExit
            .thenAccept(p =>
              ecs.end(
                c.arn,
                FakeEcs.Stopped("Essential container in task exited", exitCode = Some(p.exitValue))
              )
            )
      ecs.onStop = arn => Option(processes.get(arn)).foreach(_.destroy())
      val env = Env(
        dir,
        "",
        60,
        Some(s""""launcher": "ecs", "region": "us-east-1", "cluster": "c", "taskDefinition": "q",
           |  "container": "querier", "subnets": ["subnet-1"], "endpoint": "${ecs.endpoint}",
           |  "server": "$$server"""".stripMargin)
      )
      try
        env.start()
        body(env, ecs)
      finally
        env.stop()
        processes.values.forEach(_.destroy())
    }

  test("should run tasks in containers, whose commands can't see the code") {
    withEcs { (e, ecs) =>
      val ids = Seq(e.submit("echo \"[$WVLET_LAUNCH_CODE]\""), e.submit("exit 3"))
      e.awaitState(ids(0), JobState.FINISHED)
      e.log(ids(0)) shouldBe "[]\n"
      e.awaitState(ids(1), JobState.FAILED).exitCode shouldBe Some(3)
      e.await("the end of the containers")(ecs.running.isEmpty)
      ecs.all.size shouldBe 2
    }
  }

  test("should end a task as LOST with the reason of ECS when its container dies") {
    withEcs { (e, ecs) =>
      val id = e.submit("echo x >> runs; sleep 300")
      e.await("the start")(e.read("runs").nonEmpty)
      val oom = "OutOfMemoryError: Container killed due to memory usage"
      ecs.end(ecs.all.head.arn, FakeEcs.Stopped("Task failed", containerReason = Some(oom)))
      ecs.onStop(ecs.all.head.arn)
      val job = e.awaitState(id, JobState.LOST)
      job.error.get shouldContain oom
      (e.read("runs"), ecs.all.size) shouldBe ("x\n", 1)
    }
  }

  test("should stop the container of a canceled task, also after a restart of the server") {
    withEcs { (e, ecs) =>
      val id = e.submit("echo x >> runs; sleep 300")
      e.await("the start")(e.read("runs").nonEmpty)
      e.stop()
      e.start()
      e.job(id).state shouldBe JobState.RUNNING
      e.cancel(id)
      e.awaitState(id, JobState.CANCELED)
      e.await("the end of the container")(ecs.running.isEmpty)
      (e.read("runs"), ecs.all.size) shouldBe ("x\n", 1)
    }
  }

  /** Environments of a function of [[FakeLambda]] that are processes on this host */
  private def withLambda(timeoutSeconds: Int = 900, environments: Int = 1)(
      body: (Env, FakeLambda) => Unit
  ): Unit =
    Using.resource(FakeLambda(timeoutSeconds)) { lambda =>
      val dir      = Files.createTempDirectory(base, "lambda")
      val runtimes = (1 to environments).map { n =>
        val b = ProcessBuilder("python3", script.toString, "--lambda")
        b.environment.put("AWS_LAMBDA_RUNTIME_API", lambda.address)
        b.redirectErrorStream(true).redirectOutput(dir.resolve(s"out${n}").toFile).start()
      }
      val env = Env(
        dir,
        "",
        60,
        Some(s""""launcher": "lambda", "region": "us-east-1", "function": "tasks",
           |  "timeoutSeconds": 900, "endpoint": "${lambda.endpoint}",
           |  "server": "$$server"""".stripMargin)
      )
      try
        env.start()
        body(env, lambda)
      finally
        env.stop()
        runtimes.foreach(_.destroy())
    }

  test("should run tasks in a function, one after the other in its environment") {
    withLambda() { (e, lambda) =>
      lambda.send("no event of a server")
      val ids = Seq(e.submit("echo \"[$WVLET_LAUNCH_CODE]\""), e.submit("exit 3"))
      e.awaitState(ids(0), JobState.FINISHED)
      e.log(ids(0)) shouldBe "[]\n"
      e.awaitState(ids(1), JobState.FAILED).exitCode shouldBe Some(3)
      e.await("the answers")(lambda.finished.size == 3)
      lambda.invocations.size shouldBe 2
      e.read("out1").contains("wvc_") shouldBe false
    }
  }

  test("should run a command once when its event arrives twice") {
    withLambda(environments = 2) { (e, lambda) =>
      lambda.deliveries = 2
      val id = e.submit("echo x >> runs; until [ -e go ]; do sleep 0.1; done")
      // The second one ends first
      e.await("the refusal")(lambda.finished.size == 1)
      e.await("the start")(e.read("runs").nonEmpty)
      Files.writeString(e.file("go"), "")
      e.awaitState(id, JobState.FINISHED)
      e.await("the answers")(lambda.finished.size == 2)
      (e.read("runs"), lambda.invocations.size) shouldBe ("x\n", 1)
    }
  }

  test("should stop a command before the end of the function, and refuse one that can't fit") {
    // 25 s of it are reserved
    withLambda(timeoutSeconds = 30) { (e, lambda) =>
      val message = intercept[Exception](e.submit("true", timeLimitSeconds = 841)).getMessage
      message shouldContain "pool runs commands for 840 s at most"
      val id  = e.submit("echo x >> runs; sleep 300")
      val job = e.awaitState(id, JobState.FAILED)
      job.statusCode shouldBe Some("OPERATION_TIMED_OUT")
      job.error.get shouldContain "before the end of the Lambda function"
      (e.read("runs"), lambda.invocations.size) shouldBe ("x\n", 1)
    }
  }

  test("should report before the end of the function when something holds the output open") {
    withLambda(timeoutSeconds = 30) { (e, lambda) =>
      val holder =
        "import os, time; os.setsid(); " +
          "[print(i, flush=True) or time.sleep(0.3) for i in range(150)]"
      val id = e.submit(s"python3 -c '${holder}' & sleep 300")
      e.awaitState(id, JobState.FAILED).statusCode shouldBe Some("OPERATION_TIMED_OUT")
      e.await("the answer")(lambda.finished.size == 1)
      lambda.millisLeft.values.head > 2000 shouldBe true
      e.log(id) shouldContain "0\n1\n2\n"
    }
  }

  test("should leave out output that there is no time to send, and say so") {
    val check =
      s"""import sys; sys.path.insert(0, "${script.getParent}")
         |import runner
         |o = runner.Output(10**8)
         |o.add("a" * 100000)
         |offset, text = o.next()
         |o.close()
         |o.abandon()
         |o.acknowledge(len(text))
         |print(offset, len(text), o.next()[1].strip())
         |""".stripMargin
    val p    = ProcessBuilder("python3", "-B", "-c", check).redirectErrorStream(true).start()
    val said = String(p.getInputStream.readAllBytes)
    said shouldContain "bytes of output are left out here, as there was no time to send them"
    val Array(offset, sent, leftOut) = said.split("[ \\[]+").take(3).map(_.toInt)
    (offset, sent + leftOut) shouldBe (0, 100000)
  }

  test("should stop a canceled command in a function") {
    withLambda() { (e, lambda) =>
      val id = e.submit("echo $$ > command.pid; sleep 300")
      e.await("the start")(e.processOf("command.pid").isDefined)
      e.cancel(id)
      e.awaitState(id, JobState.CANCELED)
      e.processOf("command.pid") shouldBe None
      e.await("the answer")(lambda.finished.size == 1)
    }
  }

  test("should run tasks in queriers that come and go with them") {
    withEnv() { e =>
      val ids = Seq(
        e.submit("echo \"[$WVLET_SERVER_TOKEN]\"; pwd"),
        e.submit("exit 3"),
        e.submit("true")
      )
      e.awaitState(ids(0), JobState.FINISHED)
      e.log(ids(0)) shouldContain "[]\n"
      e.awaitState(ids(1), JobState.FAILED).exitCode shouldBe Some(3)
      e.awaitState(ids(2), JobState.FINISHED)
      e.await("the end of the queriers")(
        (1 to 3).forall(n => e.processOf(s"querier${n}.pid").isEmpty)
      )
      e.read("launches").length shouldBe 3
      // What they printed goes with them
      e.await("the end of the logs")(Files.list(e.file("jobs/queriers/pool")).count() == 0)
    }
  }

  test("should run a command once when a launch starts two queriers") {
    val twice =
      """read token
        |for i in 1 2 3; do echo "$token" | $run >> out 2>&1 & done
        |wait""".stripMargin
    withEnv(twice) { e =>
      // The refused ones end long before the command
      val id = e.submit("echo x >> runs; sleep 4")
      e.awaitState(id, JobState.FINISHED)
      e.read("runs") shouldBe "x\n"
      e.read("launches").length shouldBe 1
    }
  }

  test("should launch again after a slow start, and run nothing in the late querier") {
    val slow =
      """if [ $n = 1 ]; then
        |  read token; sleep 7
        |  echo "$token" | $run >> out 2>&1; echo $? > late
        |else
        |  exec $run
        |fi""".stripMargin
    withEnv(slow, launchSeconds = 5) { e =>
      val id = e.submit("echo x >> runs; sleep 4")
      e.awaitState(id, JobState.FINISHED)
      e.await("the late querier")(e.read("late").nonEmpty)
      (e.read("late"), e.read("runs")) shouldBe ("1\n", "x\n")
    }
  }

  test("should fail a task with what the queriers printed when none can start") {
    withEnv("echo no module named x; exit 4") { e =>
      val job = e.awaitState(e.submit("echo x >> runs"), JobState.FAILED)
      job.statusCode shouldBe Some("LAUNCH_FAILED")
      job.error.get shouldContain "exit code 4: no module named x"
      (e.read("launches").length, e.read("runs")) shouldBe (3, "")
    }
  }

  test("should end a task as LOST when its querier is killed, after its command has stopped") {
    withEnv() { e =>
      // Stopped only by SIGKILL
      val id = e.submit(
        "echo $$ > command.pid; trap '' TERM; echo x >> runs; while :; do sleep 0.2; done"
      )
      e.await("the start")(e.processOf("command.pid").isDefined && e.read("runs").nonEmpty)
      val command = e.processOf("command.pid").get
      e.processOf("querier1.pid").get.destroyForcibly()
      val job = e.awaitState(id, JobState.LOST)
      command.isAlive shouldBe false
      job.error.get shouldContain "exit code 137"
      e.read("runs") shouldBe "x\n"
      e.read("launches").length shouldBe 1
    }
  }

  test("should stop the command of a canceled task") {
    withEnv() { e =>
      val id = e.submit("echo $$ > command.pid; sleep 300")
      e.await("the start")(e.processOf("command.pid").isDefined)
      e.cancel(id)
      e.awaitState(id, JobState.CANCELED)
      e.processOf("command.pid") shouldBe None
    }
  }

  test("should go on with a running task after a restart of the server") {
    withEnv() { e =>
      val id = e.submit("echo x >> runs; until [ -e go ]; do sleep 0.1; done; echo done")
      e.await("the start")(e.read("runs").nonEmpty)
      e.stop()
      // Longer than a heartbeat
      Thread.sleep(4000)
      e.start()
      Files.writeString(e.file("go"), "")
      e.awaitState(id, JobState.FINISHED)
      e.log(id) shouldBe "done\n"
      (e.read("runs"), e.read("launches").length) shouldBe ("x\n", 1)
    }
  }

  test("should let the code of a launch do nothing but claim it, once") {
    val keeps =
      """read code; echo "$code" > code
        |echo "$code" | $run >> out 2>&1""".stripMargin
    withEnv(keeps) { e =>
      val api = "wvlet.lang.api.v1.job"
      val id  = e.submit("echo x >> runs; until [ -e go ]; do sleep 0.1; done")
      e.await("the start")(e.read("runs").nonEmpty)
      // The querier used it already
      val code      = e.read("code").trim
      val attemptId = e.job(id).attemptId
      val attempt   = s"""{"jobId": "${id}", "attemptId": "${attemptId}"}"""
      val claim     = s"""{"request": {"request": {"tokenHash": "${"0" * 64}"}}}"""
      val beat      =
        s"""{"request": {"request": {"machine": "pool", "attempts": [${attempt}],
           | "waitsForMachine": []}}}""".stripMargin
      e.statusOf(s"${api}.MachineApi/claimLaunch", code, claim) shouldBe 200
      // Its answer was a refusal
      e.statusOf(s"${api}.MachineApi/heartbeat", s"wvq_${id}_${attemptId}_0", beat) shouldBe 401
      e.statusOf(s"${api}.MachineApi/claimLaunch", Token, claim) shouldBe 403
      for path <- Seq(
          s"${api}.MachineApi/heartbeat",
          s"${api}.MachineApi/leaseTask",
          s"${api}.MachineApi/listMachines",
          s"${api}.JobApi/submitTask",
          s"${api}.JobApi/listJobs",
          "v1/statement",
          "metrics"
        )
      do
        (path, e.statusOf(path, code)) shouldBe (path, 403)
      e.statusOf(s"${api}.MachineApi/claimLaunch", s"${code}0", claim) shouldBe 401
      Files.writeString(e.file("go"), "")
      e.awaitState(id, JobState.FINISHED)
      e.statusOf(s"${api}.MachineApi/claimLaunch", code, claim) shouldBe 401
      e.log(id) shouldBe ""
    }
  }

  test("should launch again after a restart of the server during a launch") {
    val waits =
      """if [ $n = 1 ]; then
        |  read token; until [ -e go ]; do sleep 0.1; done
        |  echo "$token" | $run >> out 2>&1; echo $? > late
        |else
        |  exec $run
        |fi""".stripMargin
    withEnv(waits) { e =>
      val id = e.submit("echo x >> runs; until [ -e late ]; do sleep 0.1; done")
      e.await("the launch")(e.read("launches").nonEmpty)
      e.stop()
      e.start()
      e.await("the start")(e.read("runs").nonEmpty)
      Files.writeString(e.file("go"), "")
      e.awaitState(id, JobState.FINISHED)
      (e.read("late"), e.read("runs"), e.read("launches").length) shouldBe ("1\n", "x\n", 2)
    }
  }

end WvletServerPoolTest
