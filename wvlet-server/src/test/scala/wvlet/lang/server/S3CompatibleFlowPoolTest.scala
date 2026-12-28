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

import wvlet.lang.api.v1.flow.FlowApi.*
import wvlet.lang.api.v1.frontend.FrontendRPC
import wvlet.lang.api.v1.job.*
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.remote.RemoteAccess
import wvlet.lang.engine.catalog.S3Settings
import wvlet.lang.engine.catalog.lstore.LogDatabases
import wvlet.lang.runner.FlowStageFile
import wvlet.lang.runner.FlowStageTask
import wvlet.lang.runner.connector.WvletServerClient
import wvlet.lang.server.job.JobStore
import wvlet.lang.server.job.MachineConfig
import wvlet.lang.server.job.QuerierLaunchers
import wvlet.uni.http.HttpServer
import wvlet.uni.test.UniTest
import wvlet.uni.util.ULID

import java.io.File
import java.net.ServerSocket
import java.net.URLClassLoader
import java.nio.file.FileAlreadyExistsException
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.attribute.PosixFilePermissions
import scala.jdk.CollectionConverters.*
import scala.util.Using

/**
  * A flow run whose stages run in the queriers of a pool: processes of `runner.py`, which share
  * only a real S3 API with the server. Runs only with `WVLET_LSTORE_S3_TEST` and
  * `WVLET_LSTORE_S3_ENDPOINT` (`design/testing.md`)
  */
class S3CompatibleFlowPoolTest extends UniTest:
  private val Token  = "test-token"
  private val script =
    Iterator
      .iterate(Path.of("").toAbsolutePath)(_.getParent)
      .takeWhile(_ != null)
      .map(_.resolve("scripts/runner/runner.py"))
      .find(Files.exists(_))
      .get

  // sbt loads test classes through a URLClassLoader, so java.class.path alone misses them
  private def testClassPath: String =
    val urls =
      Iterator
        .iterate(getClass.getClassLoader)(_.getParent)
        .takeWhile(_ != null)
        .collect { case u: URLClassLoader =>
          u.getURLs.toSeq.map(url => Path.of(url.toURI).toString)
        }
        .flatten
    (urls.toSeq :+ sys.props("java.class.path")).mkString(File.pathSeparator)

  private def await(what: String)(isDone: => Boolean): Unit =
    val until = System.nanoTime() + 120 * 1000000000L
    while !isDone do
      if System.nanoTime() > until then
        fail(s"${what} didn't happen")
      Thread.sleep(50)

  // The processes of the queriers, which wrote their ids when they started
  private def queriers(dir: Path): Seq[ProcessHandle] = Files
    .list(dir)
    .toList
    .asScala
    .toSeq
    .filter(_.getFileName.toString.startsWith("querier-"))
    .flatMap(p => Option(ProcessHandle.of(p.getFileName.toString.drop(8).toLong).orElse(null)))
    .filter(_.isAlive)

  private def ancestorsOf(p: ProcessHandle): Seq[ProcessHandle] =
    Iterator.iterate(p.parent().orElse(null))(_.parent().orElse(null)).takeWhile(_ != null).toSeq

  test("should run the stages of a flow on 4 queriers, two of which are killed") {
    (sys.env.get("WVLET_LSTORE_S3_TEST"), sys.env.get("WVLET_LSTORE_S3_ENDPOINT")) match
      case (Some(prefix), Some(endpoint)) =>
        val uri    = s"${prefix.stripSuffix("/")}/pool-${ULID.newULIDString.toLowerCase}"
        val region = sys.env.getOrElse("AWS_REGION", "us-east-1")
        val base   = Path.of("target", "server-flow-pool-test").toAbsolutePath
        Files.createDirectories(base)
        val dir                                     = Files.createTempDirectory(base, "run")
        def write(name: String, text: String): Path =
          val file = dir.resolve(name)
          Files.createDirectories(file.getParent)
          Files.writeString(file, text)
        val numbers = 1 to 8
        val joins   = numbers.tail.map(i => s"  | join p${i} on p1.k = p${i}.k").mkString("\n")
        val sum     = numbers.map(i => s"p${i}.v").mkString(" + ")
        write("work/wvlet.json", "{}")
        write(
          "work/flow.wv",
          s"""flow wide = {
             |${numbers
              .map(i => s"  stage p${i} = from [[1, ${i}], [2, ${i * 10}]] as t(k, v)")
              .mkString("\n")}
             |  stage total = from p1
             |${joins}
             |  | select p1.k as k, ${sum} as v
             |  stage add = from total | append to kept
             |}
             |
             |flow check = {
             |  stage once = from kept | where (k = 1 and v = 36) or (k = 2 and v = 360)
             |  stage rows = from kept
             |}""".stripMargin
        )
        // The `wvlet` of the queriers' account
        write(
          "bin/wvlet",
          s"""#!/bin/bash
             |[ "$$1 $$2" = "flow stage" ] || exit 9
             |. '${dir}/bin/credentials'
             |exec '${Path.of(
              sys.props("java.home"),
              "bin",
              "java"
            )}' -Xmx512m -cp "$$(cat '${dir}/bin/cp')" \\
             |  wvlet.lang.server.S3CompatibleFlowPoolTest '${dir}' "$$3"
             |""".stripMargin
        ).toFile.setExecutable(true)
        // A querier gets nothing of the server's environment: its account has its own credentials
        val credentials = write("bin/credentials", "")
        Files.setPosixFilePermissions(credentials, PosixFilePermissions.fromString("rw-------"))
        write(
          "bin/credentials",
          Seq("AWS_ACCESS_KEY_ID", "AWS_SECRET_ACCESS_KEY", "AWS_SESSION_TOKEN")
            .flatMap(k => sys.env.get(k).map(v => s"export ${k}='${v}'\n"))
            .mkString
        )
        write("bin/cp", testClassPath)
        write(
          "bin/launch.sh",
          s"""cd '${dir}'
             |export PATH='${dir}/bin':"$$PATH"
             |touch querier-$$$$
             |exec python3 ${script} $$*
             |""".stripMargin
        )
        write(
          "machines.jsonc",
          s"""{"pools": {"pool": {"launcher": "local", "cpus": 1, "memory": "1GB", "maxRunning": 4,
             |  "command": ["bash", "${dir}/bin/launch.sh"], "account": "${sys.props("user.name")}",
             |  "folder": "${dir}"}}, "leaseSeconds": 20}""".stripMargin
        )
        write("queues.jsonc", """{"queues": {"default": {"target": "pool"}}}""")

        val policy  = RemoteAccess.policy
        val port    = Using.resource(ServerSocket(0))(_.getLocalPort)
        val session =
          WvletServer
            .design(
              WvletServerConfig(
                port = port,
                workDir = dir.resolve("work").toString,
                jobsDir = Some(dir.resolve("jobs").toString),
                authToken = Some(Token),
                machines = Some(dir.resolve("machines.jsonc").toString),
                queues = Some(dir.resolve("queues.jsonc").toString),
                allowRemote = Seq(s"${prefix.stripSuffix("/")}/")
              )
            )
            .bindInstance[Profile](
              Profile(
                "test",
                Seq(
                  ConnectorConfig(
                    "db",
                    "wvlet",
                    default = true,
                    properties = Map(
                      "lstore"      -> uri,
                      "s3Endpoint"  -> endpoint,
                      "s3PathStyle" -> true,
                      "s3Region"    -> region
                    )
                  )
                )
              )
            )
            // The test has no other account
            .bindProvider((machines: MachineConfig) =>
              QuerierLaunchers.of(
                machines,
                s"http://localhost:${port}",
                dir.resolve("jobs").toString,
                ownAccount = ""
              )
            )
            .newSession
        try
          session.start
          session.build[HttpServer]
          def rpc[A](body: FrontendRPC.RPCSyncClient => A): A =
            val client = WvletServerClient.newRPCClient(s"http://localhost:${port}", Some(Token))
            try body(client)
            finally client.close()

          def detail(id: String): FlowRunDetail = rpc(_.FlowApi.getRun(FlowRunRequest(id)))
          def start(flow: String): String = rpc(_.FlowApi.startRun(FlowStartRequest(flow))).runId
          def awaitEnd(id: String): FlowRunDetail =
            await(s"the end of ${id}")(
              Set("success", "failed", "cancelled").contains(detail(id).run.state)
            )
            detail(id)

          val id   = start("wide")
          var most = 0
          // Not the processes: one that has reported its result may still be ending
          def runningTasks: Int = session
            .build[JobStore]
            .active()
            .count(j => j.kind == JobKind.TASK && j.state == JobState.RUNNING)

          // Kills the querier of `stage` after its commit, before it can answer
          def kill(stage: String): Unit =
            val held = dir.resolve(s"held-${stage}")
            await(s"the commit of ${stage}") {
              most = most max runningTasks
              val now = detail(id)
              (now.run.state, now.stages.flatMap(_.error)) shouldBe ("running", Nil)
              Files.exists(held) && Files.readString(held).nonEmpty
            }
            val stageProcess = ProcessHandle.of(Files.readString(held).toLong).get
            val own          = ancestorsOf(stageProcess).map(_.pid()).toSet
            val querier      = queriers(dir).filter(q => own(q.pid())).head
            querier.destroyForcibly()
          kill("p1")
          kill("add")

          val r = awaitEnd(id)
          r.stages.flatMap(_.error) shouldBe Nil
          r.run.state shouldBe "success"
          r.stages.find(_.name == "total").get.rows shouldBe Some(2L)
          most shouldBe 4
          // One for each of the 10 stages, and one more for each that was killed
          Files.list(dir).filter(_.getFileName.toString.startsWith("querier-")).count() shouldBe 12L

          val check = awaitEnd(start("check"))
          check.stages.map(s => (s.name, s.rows)) shouldBe
            List(("once", Some(2L)), ("rows", Some(2L)))
        finally
          session.shutdown
          RemoteAccess.setProcessPolicy(policy)
          queriers(dir).foreach(_.destroy())
          Files.delete(credentials)
          val s3 = S3Settings.default.withEndpoint(endpoint).withPathStyle(true).withRegion(region)
          Seq(uri, s"${uri}.stages").foreach { folder =>
            val storage = LogDatabases.operatorStorage(folder, s3)
            storage.deleteAll(storage.list("", limit = Int.MaxValue))
          }
        end try
      case _ =>
        skip("Set WVLET_LSTORE_S3_TEST and WVLET_LSTORE_S3_ENDPOINT to run")
  }

end S3CompatibleFlowPoolTest

object S3CompatibleFlowPoolTest:
  /** `wvlet flow stage`, which stops for good after the first commit of the stages to kill */
  def main(args: Array[String]): Unit =
    val dir     = Path.of(args(0))
    val stage   = FlowStageFile.fromJson(args(1)).read().stage
    val isFirst =
      Set("p1", "add").contains(stage) && (
        try
          Files.createFile(dir.resolve(s"first-${stage}"))
          true
        catch
          case _: FileAlreadyExistsException =>
            false
      )
    if isFirst then
      FlowStageTask.runCommand(args(1), Some(dir.resolve(s"answer-${stage}").toString))
      Files.writeString(dir.resolve(s"held-${stage}"), ProcessHandle.current().pid().toString)
      Thread.sleep(Long.MaxValue)
    else
      FlowStageTask.runCommand(args(1), sys.env.get("WVLET_OUTPUT"))

end S3CompatibleFlowPoolTest
