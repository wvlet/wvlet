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
import wvlet.uni.cli.launcher.argument
import wvlet.uni.cli.launcher.command
import wvlet.uni.cli.launcher.option
import wvlet.uni.http.Http
import wvlet.uni.http.HttpException
import wvlet.uni.http.Request
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.*

/**
  * The `wvlet token` group, shared by the JVM, npm, and Native CLIs: makes, lists, and revokes the
  * API tokens of a wvlet server
  */
class WvletTokenCommand(opts: WvletCliGlobalOption):
  import WvletTokenCommand.*

  @command(description = "Show the usage of token commands", isDefault = true)
  def help: Unit = println(
    "Usage: wvlet token create <name> [--days n] [--service account [--org name]] | list |" +
      " revoke <id> (with --server <url> or -p <profile>)"
  )

  @command(description = "Make an API token that expires, and print it. It is shown only once")
  def create(
      server: WvletProjectServerOption,
      @argument(description = "What the token is for, such as nightly-load")
      name: String,
      @option(prefix = "--days", description = "Days until it expires (default: 90, at most 365)")
      days: Option[Int] = None,
      @option(
        prefix = "--service",
        description = "Make it for this service account of the org instead of you (org admins only)"
      )
      service: Option[String] = None,
      @option(
        prefix = "--org",
        description = "Org of the service account, if not yours (server admins only)"
      )
      org: Option[String] = None
  ): Unit =
    val fields =
      Seq("name" -> JSONString(name)) ++ days.map(d => "expiresInDays" -> JSONLong(d.toLong)) ++
        service.map(s => "service" -> JSONString(s)) ++ org.map(o => "org" -> JSONString(o))
    val t = post(server, "", JSONObject(fields))
    // Only the token goes to stdout, so that a script can take it
    Console
      .err
      .println(
        s"Token ${text(t, "id")} acts as ${text(t, "user")} until ${text(t, "expiresAt")}. " +
          "Store it now: it can't be shown again"
      )
    println(text(t, "token"))

  end create

  @command(description = "List your API tokens, and those of your org if you administer it")
  def list(server: WvletProjectServerOption): Unit =
    post(server, "/list", JSONObject(Nil)).get("tokens") match
      case Some(JSONArray(tokens)) =>
        tokens.foreach {
          case t: JSONObject =>
            println(describe(t))
          case _ =>
        }
      case _ =>

  @command(description = "Revoke an API token, which stops it at its next use")
  def revoke(
      server: WvletProjectServerOption,
      @argument(description = "Id of the token, as wvlet token list shows it")
      id: String
  ): Unit =
    if !id.matches("[A-Za-z0-9]+") then
      throw StatusCode.INVALID_ARGUMENT.newException(s"Not the id of a token: ${id.take(20)}")
    println(describe(post(server, s"/${id}/revoke", JSONObject(Nil))))

end WvletTokenCommand

object WvletTokenCommand:
  /** One line of `wvlet token list` */
  private[cli] def describe(t: JSONObject): String = Seq(
    Some(text(t, "id")),
    Some(text(t, "name")),
    Some(text(t, "user")),
    Some(s"expires ${text(t, "expiresAt")}"),
    Some(t.get("lastUsedAt").fold("never used")(_ => s"last used ${text(t, "lastUsedAt")}")),
    t.get("revokedAt").map(_ => s"revoked ${text(t, "revokedAt")}")
  ).flatten.mkString("\t")

  private def text(o: JSONObject, name: String): String =
    o.get(name) match
      case Some(s: JSONString) =>
        s.v
      case _ =>
        "-"

  private def post(server: WvletProjectServerOption, path: String, body: JSONObject): JSONObject =
    val (url, token) = server.endpoint
    post(url, token, path, body)

  private[cli] def post(
      url: String,
      token: Option[String],
      path: String,
      body: JSONObject
  ): JSONObject =
    val client = Http.client.noRetry.newSyncClient
    try
      val request = Request.post(s"${url}/v1/tokens${path}").withJsonContent(body.toJSON)
      val answer  = client.send(
        token.fold(request)(t => request.setHeader("Authorization", s"Bearer ${t}"))
      )
      objectOf(answer.contentAsString).getOrElse(
        throw StatusCode.UNEXPECTED_STATE.newException(s"${url} has no API tokens")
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
            throw StatusCode.TOKEN_NOT_FOUND.newException(s"${url} has no such token")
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

end WvletTokenCommand
