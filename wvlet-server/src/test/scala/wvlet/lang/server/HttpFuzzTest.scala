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

import wvlet.lang.api.v1.access.AccessApi
import wvlet.lang.api.v1.flow.FlowApi
import wvlet.lang.api.v1.frontend.FileApi
import wvlet.lang.api.v1.frontend.FrontendApi
import wvlet.lang.api.v1.job.JobApi
import wvlet.lang.api.v1.job.MachineApi
import wvlet.lang.api.v1.job.QueueApi
import wvlet.lang.api.v1.monitor.MonitorApi
import wvlet.lang.api.v1.project.ProjectApi
import wvlet.lang.api.v1.task.TaskApi
import wvlet.lang.test.WvletDITest
import wvlet.uni.http.HttpServer
import wvlet.uni.http.rpc.RPCRouter
import wvlet.uni.test.check.Gen

import java.net.Socket
import java.net.SocketException
import java.nio.charset.StandardCharsets.ISO_8859_1
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files
import java.nio.file.Path
import scala.collection.mutable
import scala.jdk.CollectionConverters.*
import scala.util.Random
import scala.util.Using

/**
  * Any request must end in an answer that isn't the server's failure, and one that is refused must
  * change nothing
  */
class HttpFuzzTest extends WvletDITest:
  import HttpFuzzTest.*
  import WvletServerIdentityTest.*

  override protected def fuzzConfig = super
    .fuzzConfig
    .withSeed(1)
    .withSlowInputMillis(2000)
    .withCorpusDir("wvlet-server/src/test/resources/fuzz")

  private val folder =
    // Deep, since requests have paths such as ../../x
    val work = Files.createDirectories(Files.createTempDirectory("wv-http-fuzz").resolve("a/b/c/w"))
    // Without a .wv file, the server would use the cache in the home folder
    Files.writeString(work.resolve("a.wv"), "from [[1]] as t(a)")
    work.getParent

  initDesign:
    _.add(
      WvletServer.testDesign(
        WvletServerConfig(
          workDir = folder.resolve("w").toString,
          jobsDir = Some(folder.resolve("jobs").toString),
          projectsDir = Some(folder.resolve("projects").toString),
          apiKeys = Some(apiKeyFile),
          accessPolicy = Some(policyFile)
        )
      )
    )

  private val requests = HttpRequestGen(routes, rootKey, aliceKey)
  // Ids that the server gave out, which the requests name as $0 ... $9
  private val ids = mutable.ArrayDeque.fill(10)("0" * 26)

  private def withIds(request: String): String =
    ids.indices.foldLeft(request)((s, i) => s.replace(s"$$${i}", ids(i)))

  /** The answer, or None when the server closed the connection before all was sent */
  private def answerOf(request: String): Option[String] =
    val (head, body) =
      request.indexOf("\n\n") match
        case -1 =>
          (request, "")
        case i =>
          (request.take(i), request.drop(i + 2))
    val bytes = body.getBytes(UTF_8)
    val lines = head.split("\n", -1).toList
    val sent  =
      s"${lines.head.filter(_ > ' ' || lines.head.contains(' '))} HTTP/1.1" :: "Host: localhost" ::
        "Connection: close" :: s"Content-Length: ${bytes.length}" :: lines.tail
    Using.resource(Socket("127.0.0.1", dep[HttpServer].localPort)) { s =>
      s.setSoTimeout(AnswerMillis)
      try
        s.getOutputStream.write(sent.mkString("", "\r\n", "\r\n\r\n").getBytes(ISO_8859_1) ++ bytes)
        s.getOutputStream.flush()
        Some(String(s.getInputStream.readAllBytes(), UTF_8))
      catch
        case _: SocketException =>
          None
    }

  private def send(request: String): String = answerOf(request).getOrElse("")

  private def statusOf(answer: String): Int = answer.slice(9, 12).toIntOption.getOrElse(0)

  /** What a refused request must leave as it is: tokens, projects, and files of the work folder */
  private def state: Seq[(String, Long)] =
    def filesOf(p: Path): Seq[(String, Long)] =
      if Files.isDirectory(p) then
        Using.resource(Files.walk(p)) {
          _.iterator()
            .asScala
            .filter(Files.isRegularFile(_))
            .map(f => f.toString -> Files.size(f))
            .toSeq
            .sorted
        }
      else if Files.exists(p) then
        Seq(p.toString -> Files.size(p))
      else
        Nil
    val work = Using.resource(Files.list(folder.resolve("w")))(_.iterator().asScala.toSeq)
    (
      folder.resolve("jobs").resolve(WvletServer.TokenFile) :: folder.resolve("projects") ::
        work.filterNot(_.endsWith("target")).toList
    ).flatMap(filesOf)

  private def check(request: String, counts: Counts): Unit =
    val sent     = withIds(request)
    val before   = state
    val start    = System.nanoTime()
    val received =
      try
        answerOf(sent)
      catch
        case e: java.net.SocketTimeoutException =>
          fail(s"No answer in ${AnswerMillis} ms to:\n${sent}")
    val answer = received.getOrElse("")
    val status = statusOf(answer)
    counts.add(status)
    if received.isDefined && status == 0 then
      fail(s"An end without an answer (${answer.take(100)}) to:\n${sent}")
    // 501 is an answer to something that the server doesn't do
    if status >= 500 && status != 501 || answer.contains("\tat ") then
      fail(s"${answer}\nis the answer to:\n${sent}")
    if (status >= 400 || received.isEmpty) && state != before then
      fail(s"Refused with ${status}, but changed the state:\n${sent}")
    if status == 200 then
      IdFields
        .findAllMatchIn(answer)
        .map(_.group(1))
        .take(2)
        .filterNot(ids.contains)
        .foreach { id =>
          ids.removeHead()
          ids.append(id)
        }

  end check

  private def isHealthy: Boolean = statusOf(send("GET /health\n\n")) == 200

  test("should answer requests with changed paths, headers, and bodies") {
    // The first request starts the server
    isHealthy shouldBe true
    val counts = Counts()
    fuzzGen("http-request-changed", Gen(p => requests.next(randomOf(p)))) { request =>
      check(request, counts)
    }
    isHealthy shouldBe true
    info(s"http-request-changed: ${counts}")
    // Fewer would mean that the requests only test the first check
    counts.accepted >= 30 shouldBe true
  }

  // Replay the saved requests, which don't depend on the generator above
  test("should answer any request") {
    isHealthy shouldBe true
    fuzzString("http-request").withSeeds(
      s"POST ${routes.head.path}\nAuthorization: Bearer ${rootKey}\n\n{\"request\":{}}",
      s"POST /v1/tokens/list\nAuthorization: Bearer ${rootKey}\n\n{}"
    ) { request =>
      check(request, Counts())
    }
    isHealthy shouldBe true
  }

  test("should refuse bodies that are nested too deeply") {
    val auth = s"Authorization: Bearer ${rootKey}"
    for
      path <- routes.head.path :: List("/v1/queries", "/v1/statement", "/v1/tokens", "/v1/usage")
      n    <- List(1000, 30000, 60000)
      body <- List(
        s"""{"request":${"[" * n}""",
        s"""{"request":{"request":${"{\"a\":" * (n / 6)}null${"}" * (n / 6)}}}""",
        s"""{"params":${"[" * (n / 2)}${"]" * (n / 2)}}"""
      )
    do
      val answer = send(s"POST ${path}\n${auth}\n\n${body}")
      if !Set(400, 404).contains(statusOf(answer)) then
        fail(s"${path} answered ${n} levels of ${body.take(30)} with: ${answer.take(300)}")
    isHealthy shouldBe true
  }

  test("should refuse every call without a token") {
    val before = state
    routes.foreach { route =>
      def statusWith(header: String): Int = statusOf(
        send(s"POST ${route.path}\n${header}\n{\"request\":{}}")
      )
      statusWith("") shouldBe 401
      statusWith("Authorization: Bearer x\n") shouldBe 401
      statusWith("Authorization: Bearer \n") shouldBe 400
    }
    state shouldBe before
  }

end HttpFuzzTest

object HttpFuzzTest:
  private val AnswerMillis = 5000

  private val IdFields =
    "\"(?:jobId|queryId|sessionId|id|attemptId|runId|deployId|nextPageToken)\":\"([^\"]{1,80})\"".r

  // Only the descriptions of the methods are used
  private val routes = IndexedSeq(
    RPCRouter.of[FrontendApi](null.asInstanceOf[FrontendApi]),
    RPCRouter.of[FileApi](null.asInstanceOf[FileApi]),
    RPCRouter.of[TaskApi](null.asInstanceOf[TaskApi]),
    RPCRouter.of[ProjectApi](null.asInstanceOf[ProjectApi]),
    RPCRouter.of[FlowApi](null.asInstanceOf[FlowApi]),
    RPCRouter.of[AccessApi](null.asInstanceOf[AccessApi]),
    RPCRouter.of[JobApi](null.asInstanceOf[JobApi]),
    RPCRouter.of[QueueApi](null.asInstanceOf[QueueApi]),
    RPCRouter.of[MachineApi](null.asInstanceOf[MachineApi]),
    RPCRouter.of[MonitorApi](null.asInstanceOf[MonitorApi])
  ).flatMap(_.routes)

  /** From all bytes of the input: with those of one Long, most changes give the same request */
  private def randomOf(p: wvlet.uni.test.check.Params): Random = Random(
    (1 to 16).foldLeft(0L)((seed, _) => seed * 0x5851f42d4c957f2dL + p.rng.nextLong())
  )

  private class Counts:
    private val statuses = mutable.TreeMap.empty[Int, Int]

    def add(status: Int): Unit = statuses(status) = statuses.getOrElse(status, 0) + 1

    def accepted: Int = statuses.getOrElse(200, 0)

    override def toString: String = statuses
      .map((s, n) => s"${n} with ${s}")
      .mkString(s"${statuses.values.sum} requests, ", ", ", "")

end HttpFuzzTest
