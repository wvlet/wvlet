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
package wvlet.lang.cli

import wvlet.lang.api.StatusCode
import wvlet.uni.http.Http
import wvlet.uni.http.HttpException
import wvlet.uni.http.Request
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.*

/** Calls the public HTTP API of a wvlet server */
private[cli] object ServerHttpApi:
  /** The text of a field; "-" without one */
  def text(o: JSONObject, name: String): String =
    o.get(name) match
      case Some(s: JSONString) =>
        s.v
      case _ =>
        "-"

  /** Post `body` to a path of the API. An error of the server is thrown with its code */
  def post(url: String, token: Option[String], path: String, body: JSONObject): JSONObject =
    val client = Http.client.noRetry.newSyncClient
    try
      val request = Request.post(s"${url}${path}").withJsonContent(body.toJSON)
      val answer  = client.send(
        token.fold(request)(t => request.setHeader("Authorization", s"Bearer ${t}"))
      )
      objectOf(answer.contentAsString).getOrElse(
        throw StatusCode
          .UNEXPECTED_STATE
          .newException(s"${url} has no ${path.split('/').take(3).mkString("/")}")
      )
    catch
      case e: HttpException if e.status.isDefined =>
        val error = objectOf(e.contentAsString).flatMap(_.get("error"))
        error match
          case Some(o: JSONObject) =>
            val code = StatusCode
              .values
              .find(_.name == text(o, "code"))
              .getOrElse(StatusCode.UNEXPECTED_STATE)
            throw code.newException(text(o, "message"))
          case _ if e.statusCode.contains(404) =>
            throw StatusCode.INVALID_ARGUMENT.newException(s"${url} has no ${path}")
          case _ =>
            throw StatusCode.UNEXPECTED_STATE.newException(s"${url} answered ${e.status.get}", e)
    finally
      client.close()

  end post

  private def objectOf(json: Option[String]): Option[JSONObject] =
    try
      json
        .map(JSON.parse(_))
        .collect { case o: JSONObject =>
          o
        }
    catch
      case _: Exception =>
        None

end ServerHttpApi
