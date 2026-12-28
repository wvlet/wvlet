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
package wvlet.lang.engine.distributed

import wvlet.lang.api.StatusCode
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.*

import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.time.Duration

import scala.util.control.NonFatal

/**
  * The private address of the AWS ECS task that this process runs in, from the task's metadata.
  * Other hosts can't be sure to resolve the host name of a container
  */
object EcsTaskAddress:
  /** Set by ECS in each container */
  final val MetadataEnv = "ECS_CONTAINER_METADATA_URI_V4"

  /** None outside of ECS, and in a task that has no network interface of its own */
  def find(env: Map[String, String] = sys.env, pauseMillis: Long = 1_000): Option[String] = env
    .get(MetadataEnv)
    .filter(_.nonEmpty)
    .flatMap(uri => addressOf(read(uri, pauseMillis)))

  // The endpoint may need a moment as the container starts
  private def read(uri: String, pauseMillis: Long): String =
    val client  = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(2)).build()
    val request = HttpRequest.newBuilder(URI(uri)).timeout(Duration.ofSeconds(2)).build()

    def attempt(left: Int): String =
      val answer =
        try
          val r = client.send(request, HttpResponse.BodyHandlers.ofString())
          if r.statusCode() == 200 then
            Right(r.body())
          else
            Left(s"HTTP ${r.statusCode()}")
        catch
          case NonFatal(e) =>
            Left(e.toString)
      answer match
        case Right(body) =>
          body
        case Left(_) if left > 0 =>
          Thread.sleep(pauseMillis)
          attempt(left - 1)
        case Left(why) =>
          fail(s"the task metadata at ${uri} can't be read (${why})")
    attempt(5)

  private[distributed] def addressOf(metadata: String): Option[String] =
    def field(v: JSONValue, name: String): Option[JSONValue] =
      v match
        case o: JSONObject =>
          o.v.find(_._1 == name).map(_._2)
        case _ =>
          None
    def items(v: Option[JSONValue]): Seq[JSONValue] = v
      .collect { case JSONArray(vs) =>
        vs
      }
      .getOrElse(Nil)
    val networks = items(field(JSON.parse(metadata), "Networks")).filter(n =>
      field(n, "NetworkMode").contains(JSONString("awsvpc"))
    )
    Option.when(networks.nonEmpty)(
      networks
        .flatMap(n => items(field(n, "IPv4Addresses")))
        .collectFirst { case JSONString(a) =>
          a
        }
        .getOrElse(fail("the task has no IPv4 address"))
    )

  private def fail(why: String): Nothing =
    throw StatusCode
      .INVALID_ARGUMENT
      .newException(s"Can't tell the address of this ECS task: ${why}. Set it with --advertise")

end EcsTaskAddress
