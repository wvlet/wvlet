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

import java.net.InetAddress
import java.net.InetSocketAddress
import java.nio.charset.StandardCharsets.UTF_8
import java.util.concurrent.Executors
import java.util.concurrent.LinkedBlockingQueue
import java.util.concurrent.TimeUnit
import scala.collection.mutable

/**
  * AWS Lambda with one function, as its documentation describes it: `Invoke` for the launcher, and
  * the runtime API for `runner.py --lambda`
  */
class FakeLambda(timeoutSeconds: Int = 900) extends AutoCloseable:
  import FakeLambda.*

  private val pool   = Executors.newCachedThreadPool()
  private val server = HttpServer.create(InetSocketAddress(InetAddress.getLoopbackAddress, 0), 0)
  server.createContext("/", handle(_))
  server.setExecutor(pool)
  server.start()

  val address: String  = s"localhost:${server.getAddress.getPort}"
  val endpoint: String = s"http://${address}"

  private val events = LinkedBlockingQueue[String]()
  private val faults = mutable.Queue.empty[Fault]

  val invocations = mutable.ListBuffer.empty[Invocation]

  /** The ids of the deliveries that the runtime has finished */
  val finished = mutable.ListBuffer.empty[String]

  /** How long before the deadlines, by the ids of the deliveries */
  val millisLeft = mutable.HashMap.empty[String, Long]

  /** How often an event is delivered */
  @volatile
  var deliveries = 1

  def failNext(fs: Fault*): Unit = synchronized(faults ++= fs)
  def send(event: String): Unit  = events.add(event)

  override def close(): Unit =
    server.stop(0)
    pool.shutdownNow()

  private def handle(x: HttpExchange): Unit =
    try
      val body = String(x.getRequestBody.readAllBytes, UTF_8)
      x.getRequestURI.getPath match
        case s"/2015-03-31/functions/${name}/invocations" =>
          val fault = synchronized {
            invocations +=
              Invocation(
                name,
                Option(x.getRequestURI.getRawQuery),
                x.getRequestHeaders.getFirst("X-Amz-Invocation-Type"),
                body,
                x.getRequestHeaders.getFirst("Authorization")
              )
            faults.removeHeadOption()
          }
          fault match
            case Some(Refused(status, code, message)) =>
              x.getResponseHeaders.add("x-amzn-ErrorType", s"${code}:http://internal.amazon.com/")
              reply(x, status, s"""{"Type": "User", "Message": "${message}"}""")
            case lost =>
              (1 to deliveries).foreach(_ => events.add(body))
              if lost.isEmpty then
                x.sendResponseHeaders(202, -1)
        case "/2018-06-01/runtime/invocation/next" =>
          val event    = events.poll(1, TimeUnit.HOURS)
          val deadline = System.currentTimeMillis() + timeoutSeconds * 1000L
          val id       = java.util.UUID.randomUUID().toString
          x.getResponseHeaders.add("Lambda-Runtime-Aws-Request-Id", id)
          x.getResponseHeaders.add("Lambda-Runtime-Invocation-Id", s"attempt-${id}")
          x.getResponseHeaders.add("Lambda-Runtime-Deadline-Ms", deadline.toString)
          synchronized(millisLeft(id) = deadline)
          reply(x, 200, event)
        case s"/2018-06-01/runtime/invocation/${id}/response" =>
          require(x.getRequestHeaders.getFirst("Lambda-Runtime-Invocation-Id") == s"attempt-${id}")
          synchronized {
            millisLeft(id) -= System.currentTimeMillis()
            finished += id
          }
          reply(x, 202, "{}")
      end match
    catch
      case _: InterruptedException =>
        ()
    finally
      x.close()

  private def reply(x: HttpExchange, status: Int, text: String): Unit =
    val bytes = text.getBytes(UTF_8)
    x.sendResponseHeaders(status, bytes.length)
    x.getResponseBody.write(bytes)

end FakeLambda

object FakeLambda:
  case class Invocation(
      function: String,
      query: Option[String],
      invocationType: String,
      event: String,
      authorization: String
  )

  sealed trait Fault
  case class Refused(status: Int, code: String, message: String = "") extends Fault

  /** The event is taken, and the connection closed without an answer */
  case object LostAnswer extends Fault

end FakeLambda
