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

import com.sun.net.httpserver.HttpExchange
import com.sun.net.httpserver.HttpServer
import wvlet.lang.server.job.AwsJsonApi.*
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.*

import java.net.InetAddress
import java.net.InetSocketAddress
import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.Executors
import scala.collection.mutable

/** The part of the ECS API that [[EcsApi]] calls, as its documentation describes it */
class FakeEcs extends AutoCloseable:
  import FakeEcs.*

  private val pool   = Executors.newCachedThreadPool()
  private val server = HttpServer.create(InetSocketAddress(InetAddress.getLoopbackAddress, 0), 0)
  server.createContext("/", handle(_))
  server.setExecutor(pool)
  server.start()

  val endpoint: String = s"http://localhost:${server.getAddress.getPort}"

  private val containers = mutable.LinkedHashMap.empty[String, Container]
  private val received   = mutable.ListBuffer.empty[Call]
  private val faults     = mutable.ListBuffer.empty[(String, Fault)]

  /** Called with each container that starts, outside the lock */
  @volatile
  var onStart: Container => Unit = _ => ()

  /** Called with the ARN of each container that is asked to stop, outside the lock */
  @volatile
  var onStop: String => Unit = _ => ()

  def calls(action: String): Seq[Call] = synchronized(received.filter(_.action == action).toSeq)
  def all: Seq[Container]              = synchronized(containers.values.toSeq)
  def running: Seq[Container]          = all.filter(_.stopped.isEmpty)

  /** How the next calls of an action go wrong, one after the other */
  def failNext(action: String, fs: Fault*): Unit = synchronized(faults ++= fs.map(action -> _))

  /** Ends a container, as ECS would tell */
  def end(arn: String, stopped: Stopped): Unit = synchronized {
    containers.get(arn).filter(_.stopped.isEmpty).foreach(_.stopped = Some(stopped))
  }

  def forget(arn: String): Unit = synchronized(containers -= arn)

  def add(startedBy: String, token: String = "", request: JSONObject = obj()): Container =
    synchronized {
      val arn = s"arn:aws:ecs:us-east-1:123456789012:task/c/${containers.size + 1}"
      val c   = Container(arn, startedBy, token, request)
      containers += arn -> c
      c
    }

  override def close(): Unit =
    server.stop(0)
    pool.shutdownNow()

  private def handle(x: HttpExchange): Unit =
    try
      val action = x.getRequestHeaders.getFirst("X-Amz-Target").split("\\.").last
      val body   = JSON.parse(String(x.getRequestBody.readAllBytes, UTF_8)).asInstanceOf[JSONObject]
      val fault  = synchronized {
        received += Call(action, body, x.getRequestHeaders.getFirst("Authorization"))
        val i = faults.indexWhere(_._1 == action)
        Option.when(i >= 0)(faults.remove(i)._2)
      }
      fault match
        case Some(Refused(status, code, message)) =>
          reply(x, status, obj("__type" -> JSONString(code), "message" -> JSONString(message)))
        case Some(LostAnswer) =>
          answer(action, body)
          // Closes the connection without an answer
          x.close()
        case Some(NothingStarted(reason)) =>
          val failure = obj("arn" -> JSONString("arn:x"), "reason" -> JSONString(reason))
          reply(
            x,
            200,
            obj("tasks" -> JSONArray(IndexedSeq()), "failures" -> JSONArray(IndexedSeq(failure)))
          )
        case Some(Slow(millis)) =>
          val (status, json) = answer(action, body)
          Thread.sleep(millis)
          reply(x, status, json)
        case None =>
          val (status, json) = answer(action, body)
          reply(x, status, json)
    finally
      x.close()

  private def reply(x: HttpExchange, status: Int, json: JSONObject): Unit =
    val bytes = json.toJSON.getBytes(UTF_8)
    x.sendResponseHeaders(status, bytes.length)
    x.getResponseBody.write(bytes)

  private def answer(action: String, body: JSONObject): (Int, JSONObject) =
    action match
      case "RunTask" =>
        val token        = body.string("clientToken").get
        val (c, isFresh) = synchronized {
          all.find(_.token == token) match
            case Some(c) =>
              (c, false)
            case None =>
              (add(body.string("startedBy").get, token, body), true)
        }
        if isFresh then
          onStart(c)
        if c.request.toJSON != body.toJSON then
          (400, obj("__type" -> JSONString("ConflictException")))
        else
          (200, obj("tasks" -> JSONArray(IndexedSeq(c.toJSON)), "failures" -> arr(Nil)))
      case "DescribeTasks" =>
        val arns = body.strings("tasks")
        require(arns.nonEmpty && arns.size <= 100)
        val (known, missing) = synchronized(arns.partition(containers.contains))
        val failures         = missing.map(a =>
          obj("arn" -> JSONString(a), "reason" -> JSONString("MISSING"))
        )
        (
          200,
          obj(
            "tasks"    -> JSONArray(synchronized(known.map(containers(_).toJSON)).toIndexedSeq),
            "failures" -> JSONArray(failures.toIndexedSeq)
          )
        )
      case "ListTasks" =>
        val found =
          body.string("startedBy") match
            case Some(by) =>
              // No other filter may be given with it
              require((body.v.map(_._1).toSet - "nextToken") == Set("cluster", "startedBy"))
              running.filter(_.startedBy == by)
            case None =>
              require(
                body.string("family").contains("queriers") || body.string("family").contains("q")
              )
              running
        val from = body.string("nextToken").fold(0)(_.toInt)
        val page = found.slice(from, from + 100)
        val next = Option.when(found.size > from + 100)(JSONString(s"${from + 100}"))
        (200, obj("taskArns" -> arr(page.map(_.arn)), "nextToken" -> next))
      case "StopTask" =>
        val arn = body.string("task").get
        onStop(arn)
        end(arn, Stopped(body.string("reason").get, "UserInitiated"))
        (200, obj("task" -> obj("taskArn" -> JSONString(arn))))

end FakeEcs

object FakeEcs:
  case class Call(action: String, body: JSONObject, authorization: String)

  sealed trait Fault
  case class Refused(status: Int, code: String, message: String = "") extends Fault

  /** The call is done, and its answer never comes */
  case object LostAnswer extends Fault

  /** An answer without a container */
  case class NothingStarted(reason: String) extends Fault
  case class Slow(millis: Long)             extends Fault

  case class Stopped(
      reason: String,
      code: String = "EssentialContainerExited",
      containerReason: Option[String] = None,
      exitCode: Option[Int] = None,
      // Only the container has ended, and its network not yet
      isDeprovisioning: Boolean = false
  )

  class Container(
      val arn: String,
      val startedBy: String,
      val token: String,
      val request: JSONObject
  ):
    @volatile
    var stopped = Option.empty[Stopped]

    private def overrides: JSONObject =
      request.field("overrides").get.asInstanceOf[JSONObject].objects("containerOverrides").head

    def command: Seq[String] = overrides.strings("command")

    def environment: Map[String, String] =
      overrides.objects("environment").map(v => v.string("name").get -> v.string("value").get).toMap

    def toJSON: JSONObject = obj(
      "taskArn"    -> JSONString(arn),
      "startedBy"  -> JSONString(startedBy),
      "overrides"  -> request.field("overrides"),
      "lastStatus" ->
        JSONString(
          if stopped.isEmpty then
            "RUNNING"
          else if stopped.exists(_.isDeprovisioning) then
            "DEPROVISIONING"
          else
            "STOPPED"
        ),
      "stopCode"      -> stopped.map(s => JSONString(s.code)),
      "stoppedReason" -> stopped.map(s => JSONString(s.reason)),
      "containers"    ->
        JSONArray(
          IndexedSeq(
            obj("name" -> JSONString("sidecar"), "exitCode" -> JSONLong(0)),
            obj(
              "name"       -> JSONString("querier"),
              "lastStatus" ->
                JSONString(
                  if stopped.isEmpty then
                    "RUNNING"
                  else
                    "STOPPED"
                ),
              "reason"   -> stopped.flatMap(_.containerReason).map(JSONString(_)),
              "exitCode" -> stopped.flatMap(_.exitCode).map(JSONLong(_))
            )
          )
        )
    )

  end Container

end FakeEcs
