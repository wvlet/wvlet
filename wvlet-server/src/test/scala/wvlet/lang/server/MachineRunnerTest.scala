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
import wvlet.uni.http.HttpServer
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.TimeUnit
import java.time.Duration
import scala.jdk.CollectionConverters.*

/** `scripts/runner/runner.py` against a server: a process on this host is the machine */
class MachineRunnerTest extends UniTest:
  private val Token  = "test-token"
  private val script =
    Iterator
      .iterate(Path.of("").toAbsolutePath)(_.getParent)
      .takeWhile(_ != null)
      .map(_.resolve("scripts/runner/runner.py"))
      .find(Files.exists(_))
      .get

  private val base = Path.of("target", "machine-runner-test").toAbsolutePath
  Files.createDirectories(base)

  private class Env(val dir: Path):
    val lock: Path         = dir.resolve("machine.lock")
    private val procs      = scala.collection.mutable.ListBuffer.empty[Process]
    private var port       = 0
    private var stopServer = () => ()

    private val config = WvletServerConfig(
      workDir = dir.toString,
      jobsDir = Some(dir.resolve("jobs").toString),
      projectsDir = Some(dir.resolve("projects").toString),
      authToken = Some(Token),
      machines = Some(
        Files
          .writeString(
            dir.resolve("machines.jsonc"),
            """{"machines": {"box": {"cpus": 4, "memory": "8GB", "benchCores": "1"}}, "logs": {"perTask": "1MB"}, "leaseSeconds": 6}"""
          )
          .toString
      )
    )

    /** Starts the server, on the same port each time */
    def start(): Unit =
      val session =
        if port == 0 then
          WvletServer.testDesign(config).newSession
        else
          WvletServer.design(config.copy(port = port)).newSession
      session.start
      port = session.build[HttpServer].localPort
      stopServer = () => session.shutdown

    def stop(): Unit =
      stopServer()
      stopServer = () => ()

    def python(args: String*): Process =
      val p = ProcessBuilder(("python3" +: args).asJava)
        .redirectErrorStream(true)
        .redirectOutput(ProcessBuilder.Redirect.appendTo(dir.resolve("runner.out").toFile))
      p.environment().put("WVLET_SERVER_TOKEN", Token)
      p.environment().put("PATH", s"${dir}:${sys.env("PATH")}")
      val started = p.start()
      procs += started
      started

    def runner(options: String*): Process = python(
      (
        Seq(
          script.toString,
          "--server",
          s"http://localhost:${port}",
          "--machine",
          "box",
          "--lock",
          lock.toString,
          "--folder",
          dir.toString
        ) ++ options
      )*
    )

    /** Holds the machine's lock as another program does, until it is destroyed */
    /** The lines of /proc/locks about the machine's lock. `->` marks one that waits */
    def locksOfMachine: List[String] =
      val inode = Files.getAttribute(lock, "unix:ino").toString
      Files.readAllLines(Path.of("/proc/locks")).asScala.toList.filter(_.contains(s":${inode} "))

    def lockHolder(isExclusive: Boolean): Process =
      val mark = dir.resolve(s"held-${procs.size}")
      val mode =
        if isExclusive then
          "LOCK_EX"
        else
          "LOCK_SH"
      val p = python(
        "-c",
        s"""import fcntl, time
           |f = open('${lock}', 'a')
           |fcntl.flock(f, fcntl.${mode})
           |open('${mark}', 'w').close()
           |time.sleep(600)""".stripMargin
      )
      await("the lock")(Files.exists(mark))
      p

    def rpc[A](body: FrontendRPC.RPCSyncClient => A): A =
      val client = WvletServerClient.newRPCClient(s"http://localhost:${port}", Some(Token))
      try body(client)
      finally client.close()

    def submit(task: TaskSpec): String = rpc(_.JobApi.submitTask(TaskSubmitRequest(task)).jobId)
    def cancel(id: String): Unit       = rpc(_.JobApi.cancelJob(JobRequest(id)))
    def job(id: String): JobInfo       = rpc(_.JobApi.getJob(JobRequest(id)))
    def log(id: String): String        = rpc(
      _.JobApi.getTaskLog(TaskLogRequest(id, offset = Some(0L))).text
    )

    def await(what: String, seconds: Int = 40)(isDone: => Boolean): Unit =
      val until = System.nanoTime() + seconds * 1000000000L
      while !isDone do
        if System.nanoTime() > until then
          fail(s"${what} didn't happen. ${Files.readString(dir.resolve("runner.out"))}")
        Thread.sleep(50)

    def awaitState(id: String, state: JobState): JobInfo =
      await(s"${state} of ${id}")(job(id).state == state)
      job(id)

    def file(name: String): Path = dir.resolve(name)

    /** Whether the process whose id a command wrote to `name` lives */
    def isAlive(name: String): Boolean = ProcessHandle
      .of(Files.readString(file(name)).trim.toLong)
      .map(_.isAlive)
      .orElse(false)

    def close(): Unit =
      procs.foreach(_.destroyForcibly().waitFor(10, TimeUnit.SECONDS))
      stop()

  end Env

  private def withEnv(body: Env => Unit): Unit =
    val env = Env(Files.createTempDirectory(base, "run"))
    try
      env.start()
      body(env)
    finally
      env.close()

  // Writes its process id, and prints a line, before it goes on
  private def longCommand(pidFile: String) = s"echo $$$$ > ${pidFile}; echo begun; sleep 300"

  test("should run commands with their output, folder, exit code, and time limit") {
    withEnv { e =>
      e.runner()
      val ok = e.submit(
        TaskSpec("pwd; echo err >&2; printf 'h\\303\\251'; echo \"[$WVLET_SERVER_TOKEN]\"")
      )
      e.awaitState(ok, JobState.FINISHED).exitCode shouldBe Some(0)
      // The command doesn't get the runner's token
      e.log(ok) shouldBe s"${e.dir.toRealPath()}\nerr\nhé[]\n"
      val failed = e.submit(TaskSpec("exit 3"))
      e.awaitState(failed, JobState.FAILED).exitCode shouldBe Some(3)
      val missing = e.submit(TaskSpec("true").withFolder("/no/such/folder"))
      e.awaitState(missing, JobState.FAILED).error.get shouldContain "/no/such/folder"
      val late = e.awaitState(
        e.submit(TaskSpec("sleep 60").withTimeLimitSeconds(1)),
        JobState.FAILED
      )
      late.statusCode shouldBe Some("OPERATION_TIMED_OUT")
      // A background process neither delays the end nor stays
      val leaves = e.submit(TaskSpec("sleep 300 & echo $! > left.pid"))
      e.awaitState(leaves, JobState.FINISHED)
      e.await("the end of the background process")(!e.isAlive("left.pid"))
    }
  }

  test("should send what a command writes to $WVLET_OUTPUT") {
    withEnv { e =>
      e.runner()
      def output(id: String): String =
        val f = e.dir.resolve(s"jobs/task-outputs/${id}.log")
        if Files.exists(f) then
          Files.readString(f)
        else
          ""
      def run(command: String, state: JobState): (String, Option[String]) =
        val id  = e.submit(TaskSpec(command))
        val job = e.awaitState(id, state)
        (output(id), job.error)
      run("""echo '{"q": 1}' > "$WVLET_OUTPUT"; echo log""", JobState.FINISHED) shouldBe
        ("{\"q\": 1}\n", None)
      run("true", JobState.FINISHED) shouldBe ("", None)
      // Its folder goes with the task
      run("""dirname "$WVLET_OUTPUT" > folder""", JobState.FINISHED)
      Files.exists(Path.of(Files.readString(e.dir.resolve("folder")).trim)) shouldBe false
      // The largest one. Each character takes 6 bytes in JSON
      run("""head -c 1048576 /dev/zero | tr '\0' '\1' > "$WVLET_OUTPUT"""", JobState.FINISHED)
        ._1
        .length shouldBe 1048576
      def refused(command: String) = run(command, JobState.FAILED)._2.get
      refused("""head -c 1048577 /dev/zero > "$WVLET_OUTPUT"""") shouldContain "more than 1 MB"
      refused("""printf '\377' > "$WVLET_OUTPUT"""") shouldContain "isn't UTF-8"
      refused("""rm "$WVLET_OUTPUT"; mkfifo "$WVLET_OUTPUT"""") shouldContain "no file any more"
      refused("""ln -sf /etc/hosts "$WVLET_OUTPUT"""") shouldContain "Can't read"
      run("""echo x > "$WVLET_OUTPUT"; exit 3""", JobState.FAILED) shouldBe
        ("", Some("The command ended with exit code 3"))
    }
  }

  test("should keep both ends of an output that is too long") {
    withEnv { e =>
      e.runner()
      val id = e.submit(
        TaskSpec(
          "echo first; python3 -c \"for i in range(300000): print('line', i, chr(233))\"; echo last"
        )
      )
      e.awaitState(id, JobState.FINISHED)
      val sb   = StringBuilder()
      var page = e.rpc(_.JobApi.getTaskLog(TaskLogRequest(id, offset = Some(0L))))
      sb ++= page.text
      while page.nextOffset < page.size do
        page = e.rpc(_.JobApi.getTaskLog(TaskLogRequest(id, offset = Some(page.nextOffset))))
        sb ++= page.text
      val text = sb.toString
      text.startsWith("first\nline 0 é\n") shouldBe true
      text.endsWith("line 299999 é\nlast\n") shouldBe true
      text shouldContain "bytes of output are left out here"
      text.contains("\ufffd") shouldBe false
      (page.size <= (1L << 20), page.size > (1L << 19)) shouldBe (true, true)
    }
  }

  test("should show output while a command runs, and stop all of it on cancel") {
    withEnv { e =>
      e.runner()
      val id = e.submit(TaskSpec(s"(${longCommand("child.pid")}) & ${longCommand("main.pid")}"))
      e.await("output")(e.log(id).split("begun").size > 2)
      e.job(id).state shouldBe JobState.RUNNING
      e.cancel(id)
      e.awaitState(id, JobState.CANCELED)
      e.isAlive("main.pid") shouldBe false
      e.await("the end of the child")(!e.isAlive("child.pid"))
      // The machine is free again
      e.awaitState(e.submit(TaskSpec("true").withExclusive(true)), JobState.FINISHED)
    }
  }

  test("should stop the command of a killed runner, end it as LOST, and not run it again") {
    withEnv { e =>
      val r  = e.runner()
      val id = e.submit(TaskSpec(s"echo x >> runs; ${longCommand("main.pid")}"))
      e.await("the start")(Files.exists(e.file("main.pid")) && e.log(id).nonEmpty)
      r.destroyForcibly()
      e.await("the end of the command")(!e.isAlive("main.pid"))
      e.runner()
      // Runs beside the lost task, whose lease isn't over
      e.awaitState(e.submit(TaskSpec("true")), JobState.FINISHED)
      e.await("the end of the lease", 90)(e.job(id).state != JobState.RUNNING)
      (e.job(id).state, e.job(id).statusCode) shouldBe (JobState.LOST, Some("RUNNER_LOST"))
      Files.readString(e.file("runs")) shouldBe "x\n"
    }
  }

  test("should run commands over ssh, and stop them when the runner is killed") {
    withEnv { e =>
      // Runs its last argument here, as sshd does there
      val ssh = Files.writeString(
        e.file("ssh"),
        "#!/bin/sh\nfor c; do :; done\nexec sh -c \"$c\"\n"
      )
      ssh.toFile.setExecutable(true)
      val r  = e.runner("--ssh", "bench-host")
      val ok = e.submit(TaskSpec("pwd; echo lock: $WVLET_TASK_LOCK; exit 6"))
      e.awaitState(ok, JobState.FAILED).exitCode shouldBe Some(6)
      e.log(ok) shouldBe s"${e.dir.toRealPath()}\nlock: shared\n"
      // Leaves the process group with the output open
      val escapes =
        "python3 -c 'import os, time; os.setsid(); time.sleep(120)' & sleep 1; echo done"
      val escaped = e.awaitState(e.submit(TaskSpec(escapes)), JobState.FINISHED)
      // 2 seconds after the last output, not the 30 at the latest
      Duration.between(escaped.startedAt.get, escaped.finishedAt.get).toSeconds < 20 shouldBe true
      val alone = e.submit(TaskSpec("echo $WVLET_TASK_LOCK").withExclusive(true))
      e.awaitState(alone, JobState.FINISHED)
      e.log(alone) shouldBe "exclusive\n"
      val id = e.submit(TaskSpec(longCommand("main.pid")))
      e.await("the start")(e.log(id).nonEmpty)
      r.destroyForcibly()
      e.await("the end of the command")(!e.isAlive("main.pid"))
    }
  }

  test("should give all processes of a canceled command time to clean up") {
    withEnv { e =>
      e.runner()
      val child =
        "trap 'sleep 1; touch cleaned; exit' TERM; touch ready; while :; do sleep 0.1; done"
      val id = e.submit(TaskSpec(s"bash -c \"${child}\"; echo next"))
      e.await("the start")(Files.exists(e.file("ready")))
      e.cancel(id)
      e.awaitState(id, JobState.CANCELED)
      Files.exists(e.file("cleaned")) shouldBe true
    }
  }

  test("should finish a task whose output can't be kept") {
    withEnv { e =>
      Files.writeString(e.dir.resolve("jobs/task-logs"), "not a folder")
      e.runner()
      e.awaitState(e.submit(TaskSpec("echo lost; exit 5")), JobState.FAILED).exitCode shouldBe
        Some(5)
    }
  }

  test("should stop a command whose supervisor was killed, and not report it") {
    withEnv { e =>
      e.runner()
      val id = e.submit(TaskSpec(s"echo $$PPID > supervisor.pid; ${longCommand("main.pid")}"))
      e.await("the start")(e.log(id).nonEmpty)
      ProcessHandle.of(Files.readString(e.file("supervisor.pid")).trim.toLong).get.destroyForcibly()
      e.await("the end of the command")(!e.isAlive("main.pid"))
      e.awaitState(id, JobState.LOST)
    }
  }

  test("should go on with a command while the server restarts") {
    withEnv { e =>
      e.runner()
      val id = e.submit(
        TaskSpec("echo before; while [ ! -e go ]; do sleep 0.1; done; echo after; exit 4")
      )
      e.await("output")(e.log(id) == "before\n")
      e.stop()
      Files.createFile(e.file("go"))
      Thread.sleep(1500)
      e.start()
      e.awaitState(id, JobState.FAILED).exitCode shouldBe Some(4)
      e.log(id) shouldBe "before\nafter\n"
    }
  }

  test("should wait for a machine that something outside the queue has locked") {
    withEnv { e =>
      val other = e.lockHolder(isExclusive = true)
      e.runner()
      val id = e.submit(TaskSpec("true"))
      e.await("the reason")(e.job(id).waitingReason.exists(_.contains("locked by a command")))
      e.job(id).state shouldBe JobState.QUEUED
      other.destroyForcibly()
      e.awaitState(id, JobState.FINISHED)
      // An exclusive task waits for shared holders, and can be canceled while it does
      e.lockHolder(isExclusive = false)
      val alone = e.submit(TaskSpec("true").withExclusive(true))
      e.await("the reason")(e.job(alone).waitingReason.exists(_.contains("locked by a command")))
      e.cancel(alone)
      e.awaitState(e.submit(TaskSpec("true")), JobState.FINISHED)
      e.job(alone).state shouldBe JobState.CANCELED
    }
  }

  test("should not overtake a program that waits to have the machine alone") {
    // Only Linux tells who waits for a lock
    if !Files.exists(Path.of("/proc/locks")) then
      skip("needs /proc/locks")
    withEnv { e =>
      val shared = e.lockHolder(isExclusive = false)
      val mark   = e.file("bench")
      e.python(
        "-c",
        s"""import fcntl
           |f = open('${e.lock}', 'a')
           |fcntl.flock(f, fcntl.LOCK_EX)
           |open('${mark}', 'w').close()""".stripMargin
      )
      e.await("the waiter")(e.locksOfMachine.exists(_.contains("->")))
      e.runner()
      val id = e.submit(TaskSpec(s"test -e ${mark}"))
      e.await("the reason")(e.job(id).waitingReason.exists(_.contains("locked by a command")))
      Files.exists(mark) shouldBe false
      shared.destroyForcibly()
      e.awaitState(id, JobState.FINISHED)
    }
  }

  // Only Linux moves commands to other cores, and there must be some
  private val hasBenchCores =
    Files.exists(Path.of("/proc/locks")) && {
      val p = ProcessBuilder(
        "python3",
        "-c",
        "import os; c = os.sched_getaffinity(0); print(1 in c and len(c) > 1)"
      ).start()
      String(p.getInputStream.readAllBytes()).trim == "True"
    }

  private val Cores = "grep Cpus_allowed_list /proc/self/status"

  test("should keep other commands and their containers off the cores of a benchmark") {
    if !hasBenchCores then
      skip("needs /proc/locks and more than one core")
    withEnv { e =>
      // Stands for docker: `docker run ...` runs the script `run`, and `docker update ...` the other
      Files.copy(Path.of("/bin/bash"), e.file("docker"))
      e.file("docker").toFile.setExecutable(true)
      Files.writeString(e.file("run"), "while [ ! -e stop ]; do sleep 0.1; done")
      Files.writeString(
        e.file("update"),
        s"[ ! -e ${e.file("fail")} ] || exit 1; echo $$@ >> ${e.file("updates")}"
      )
      Files.createFile(e.file("fail"))
      e.runner()
      val test = e.submit(
        TaskSpec(
          s"./docker run --name c1 & while [ ! -e stop ]; do ${Cores} > new; mv new now; sleep 0.1; done"
        )
      )
      e.await("the start")(Files.exists(e.file("now")))
      val before      = Files.readString(e.file("now"))
      def now: String = Files.readString(e.file("now"))
      // A benchmark that goes away before the container has moved
      val canceled = e.submit(TaskSpec("true").withMachine("box-bench"))
      e.await("the move")(now != before)
      e.cancel(canceled)
      e.await("the cores back")(now == before)
      Files.delete(e.file("fail"))
      e.await("the container's cores")(Files.exists(e.file("updates")))
      Files.delete(e.file("updates"))
      // Its own daemon doesn't disturb it
      Files.copy(Path.of("/bin/bash"), e.file("own-daemon"))
      e.file("own-daemon").toFile.setExecutable(true)
      val daemon = "(setsid timeout 9 ./own-daemon -c 'while :; do :; done' &)"
      val bench  = e.submit(
        TaskSpec(
          s"${Cores}; echo $$WVLET_TASK_LOCK; cat updates; ${daemon}; sleep 6; while [ ! -e go ]; do sleep 0.1; done"
        ).withMachine("box-bench")
      )
      e.await("the benchmark")(e.log(bench).contains("c1"))
      e.job(bench).target shouldBe "box"
      e.log(bench) shouldContain "Cpus_allowed_list:\t1\nbench\n--cpuset-cpus 0,"
      e.await("the other cores")(now != before)
      val beside = now
      // One that starts meanwhile, on a machine without its cores
      val later = e.submit(TaskSpec(Cores))
      e.awaitState(later, JobState.FINISHED)
      e.log(later) shouldBe beside
      Files.createFile(e.file("go"))
      e.awaitState(bench, JobState.FINISHED)
      // Not that nothing did: this JVM may be busy on all cores
      e.log(bench) shouldContain "[bench cores]"
      e.log(bench) shouldNotContain "own-daemon"
      e.await("the cores back")(now == before)
      e.await("the container's cores back")(
        Files.readString(e.file("updates")).linesIterator.distinct.size == 2
      )
      Files.createFile(e.file("stop"))
      e.awaitState(test, JobState.FINISHED)
    }
  }

  test("should keep a benchmark waiting for programs that keep all cores, or report them") {
    if !hasBenchCores then
      skip("needs /proc/locks and more than one core")
    withEnv { e =>
      // As share-machine: the `flock` that took the lock has ended
      val script = ProcessBuilder(
        "bash",
        "-c",
        s"exec 9>>${e.lock}; flock -s 9; touch ${e.file("held")}; exec sleep 100"
      ).start()
      e.await("the lock")(Files.exists(e.file("held")))
      // A container's /proc/locks leaves out a lock whose `flock` has ended
      val isVisible = e.locksOfMachine.nonEmpty
      val other     =
        if isVisible then
          script
        else
          script.destroyForcibly()
          e.lockHolder(isExclusive = false)
      e.runner()
      val bench = e.submit(
        TaskSpec("echo begun; while [ ! -e go ]; do sleep 0.1; done").withMachine("box-bench")
      )
      e.await("the reason")(e.job(bench).waitingReason.exists(_.contains("benchmark cores")))
      // Others share the machine meanwhile
      e.awaitState(e.submit(TaskSpec("true")), JobState.FINISHED)
      other.destroyForcibly()
      e.await("the start")(e.log(bench).contains("begun"))
      e.python("-c", "while True: pass")
      e.await("the report")(e.log(bench).contains("This timing is disturbed"))
      Files.createFile(e.file("go"))
      e.awaitState(bench, JobState.FINISHED)
      e.log(bench) shouldContain "DISTURBED"
    }
  }

  test("should refuse to send its token to another host in the clear") {
    val p = ProcessBuilder(
      "python3",
      script.toString,
      "--server",
      "http://example.com",
      "--machine",
      "x"
    ).redirectErrorStream(true).start()
    val (code, out) = ProcessOutput.of(p)
    out shouldContain "Use https"
    code shouldBe 1
  }

end MachineRunnerTest
