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

import wvlet.uni.http.rpc.RPCRoute
import wvlet.uni.json.JSON
import wvlet.uni.surface.Surface

import java.net.URLEncoder
import java.nio.charset.StandardCharsets.UTF_8
import scala.util.Random

/**
  * Makes requests to a server: to its RPC methods, with values of their parameters' types, and to
  * its HTTP APIs. Most are nearly valid, so that they get past the first check of a handler.
  *
  * A request is a text: the request line and headers, an empty line, and the body. `$0` ... `$9`
  * stand for ids that the server gave out earlier
  */
class HttpRequestGen(routes: IndexedSeq[RPCRoute], adminKey: String, userKey: String):
  import HttpRequestGen.*

  def next(r: Random): String =
    val (method, path, body) =
      if r.nextInt(3) > 0 then
        rpcRequest(r)
      else
        apiRequest(r)
    val changedBody =
      r.nextInt(12) match
        case 0 =>
          body.take(r.nextInt(body.length + 1))
        case 1 if body.nonEmpty =>
          body.updated(r.nextInt(body.length), r.nextInt(0x3000).toChar)
        case _ =>
          body
    val changedPath =
      if r.nextInt(12) == 0 then
        path + pick(r, "/", "?", "?a=%", "?=&&", "//", "/..", "#x", "%", ";a=b", "?a=1&a=2")
      else
        path
    val changedMethod =
      if r.nextInt(10) == 0 then
        pick(r, "GET", "PUT", "DELETE", "HEAD", "OPTIONS", "PATCH", "TRACE")
      else
        method
    val authorization =
      r.nextInt(14) match
        case 0 =>
          Nil
        case 1 =>
          List(s"Authorization: ${pick(r, authorizations*)}")
        case 2 | 3 =>
          List(s"Authorization: Bearer ${userKey}")
        case _ =>
          List(s"Authorization: Bearer ${adminKey}")
    val header =
      if r.nextInt(5) == 0 then
        List(pick(r, headers*))
      else
        Nil
    (s"${changedMethod} ${changedPath}" :: authorization ::: header).mkString("\n") +
      s"\n\n${changedBody}"

  end next

  private def rpcRequest(r: Random): (String, String, String) =
    val route = pick(r, routes*)
    val args  = route
      .codec
      .wireParameters
      .map(p => s"${str(p.name)}:${valueOf(r, p.surface, p.name, 0)}")
    ("POST", route.path, args.mkString("""{"request":{""", ",", "}}"))

  private def apiRequest(r: Random): (String, String, String) =
    val (method, template) = pick(r, apiPaths*)
    val path               = template
      .split("@", -1)
      .reduce { (a, b) =>
        val name =
          if r.nextInt(3) == 0 then
            pick(r, "%", "%zz", "%00", "%ff", "..", "%2F", "a%1Fb", "wvlet", "main")
          else
            URLEncoder.encode(text(r, "name"), UTF_8).replace("%24", "$").take(300)
        a + name + b
      }
    val fields = List
      .fill(r.nextInt(5))(pick(r, fieldNames*))
      .distinct
      .map { f =>
        val value =
          f match
            case "waitMillis" =>
              pick(r, "0", "10", "-1", "\"x\"", "1.5")
            case "query" | "statement" =>
              str(text(r, f))
            case _ =>
              anyValue(r, 1)
        s"${str(f)}:${value}"
      }
    (method, path, fields.mkString("{", ",", "}"))

  /** A JSON value of the type, or sometimes one that isn't */
  private def valueOf(r: Random, s: Surface, field: String, depth: Int): String =
    val name = s.rawType.getSimpleName
    if r.nextInt(25) == 0 then
      pick(r, oddValues*)
    else if s.isOption then
      if r.nextInt(3) == 0 then
        "null"
      else
        valueOf(r, s.typeArgs.head, field, depth)
    else if s.typeArgs.size == 1 then
      List.fill(r.nextInt(3))(elementOf(r, s.typeArgs.head, field, depth)).mkString("[", ",", "]")
    else if s.typeArgs.size == 2 then
      List
        .fill(r.nextInt(3))(s"${str(text(r, "key"))}:${elementOf(r, s.typeArgs(1), field, depth)}")
        .mkString("{", ",", "}")
    else if name == "boolean" then
      pick(r, "true", "false")
    else if Set("int", "long", "double", "float").contains(name) then
      // A request that asks to wait isn't a hang
      if field == "waitMillis" || field == "timeoutMillis" then
        pick(r, "0", "-1", "10", "50", s"${Long.MinValue}", "1.5")
      else
        pick(r, numbers*)
    else if s.params.nonEmpty && depth < 6 && name != "ULID" then
      s.params
        .filter(_ => r.nextInt(6) > 0)
        .map(p => s"${str(p.name)}:${valueOf(r, p.surface, p.name, depth + 1)}")
        .mkString("{", ",", "}")
    else
      str(text(r, field))
    end if

  end valueOf

  /** The codec takes a null in a list or a map of any type */
  private def elementOf(r: Random, s: Surface, field: String, depth: Int): String =
    if r.nextInt(8) == 0 then
      "null"
    else
      valueOf(r, s, field, depth + 1)

  private def anyValue(r: Random, depth: Int): String =
    r.nextInt(
      if depth > 3 then
        6
      else
        8
    ) match
      case 0 =>
        pick(r, numbers*)
      case 1 =>
        pick(r, "true", "false", "null")
      case 6 =>
        List.fill(r.nextInt(3))(anyValue(r, depth + 1)).mkString("[", ",", "]")
      case 7 =>
        List
          .fill(r.nextInt(3))(s"${str(pick(r, fieldNames*))}:${anyValue(r, depth + 1)}")
          .mkString("{", ",", "}")
      case _ =>
        str(text(r, "name"))

  private def text(r: Random, field: String): String =
    if field.toLowerCase.contains("query") && field != "queryId" || field == "statement" then
      pick(r, queries*)
    else
      r.nextInt(3) match
        case 0 =>
          s"$$${r.nextInt(10)}"
        case 1 =>
          pick(r, oddTexts*)
        case _ =>
          pick(r, knownTexts*)

end HttpRequestGen

object HttpRequestGen:
  private def pick[A](r: Random, xs: A*): A = xs(r.nextInt(xs.size))

  private def str(s: String): String = JSON.JSONString(s).toJSON

  // They read no table, file, or other server
  private val queries = Seq(
    "select 1",
    "from [[1, 2]] as t(a, b) select a",
    "selec",
    "",
    "from nosuch",
    "show tables",
    "'",
    "select 1; select 2",
    "from ("
  )

  private val oddTexts = Seq(
    "",
    " ",
    "\n",
    "'",
    "*",
    "a\"b",
    "a\u0000b",
    "\ud800",
    "日本",
    "../x",
    "a/../../x",
    "/nonexistent/x",
    "%2e%2e",
    "[",
    "{}",
    "x=1",
    "-1",
    "99999999999999999999",
    "x" * 5000
  )

  private val knownTexts = Seq(
    "a",
    "a.wv",
    "acme",
    "default",
    "query",
    "task",
    "QUEUED",
    "RUNNING",
    "completed",
    "failed",
    "succeeded",
    "0",
    "1_0_0",
    "0-0",
    "read",
    "AAAA",
    "2026-01-01T00:00:00Z",
    "+1000000000-12-31T23:59:59Z",
    "-1000000000-01-01T00:00:00Z",
    "01JGFJJZ00TESTTESTTESTTEST"
  )

  private val numbers = Seq(
    "0",
    "1",
    "-1",
    "1.5",
    "1000",
    s"${Int.MaxValue}",
    s"${Int.MinValue}",
    s"${Long.MaxValue}",
    s"${Long.MinValue}",
    "\"1\""
  )

  private val oddValues = Seq(
    "null",
    "{}",
    "[]",
    "[null]",
    "1",
    "\"x\"",
    "true",
    "-0.0",
    "1e999",
    "123456789012345678901234567890",
    "{\"\":null}",
    "[" * 2000 + "]" * 2000,
    "{\"a\":" * 500 + "1" + "}" * 500
  )

  private val authorizations = Seq(
    "Bearer",
    "Bearer ",
    "Bearer a b",
    "Bearer a.b.c",
    "Bearer e30.e30.e30",
    "Bearer wvlet_01_x",
    "Bearer \u00ff",
    "bearer x",
    "Basic QQ==",
    "Basic %"
  )

  private val headers = Seq(
    "Accept: ,",
    "Accept: text/event-stream",
    "Accept-Encoding: ;q=x",
    "Accept-Encoding: gzip",
    "Content-Encoding: gzip",
    "Content-Encoding: x",
    "Content-Type: ;",
    "Content-Type: application/x-msgpack",
    "Cookie: a=b; ;=;",
    "Expect: 100-continue",
    "If-Modified-Since: x",
    "If-None-Match: *",
    "Origin: http://%",
    "Origin: null",
    "Range: bytes=5-1",
    "Sec-Fetch-Site: cross-site",
    "Transfer-Encoding: x",
    "Upgrade: websocket",
    "X-Request-Id: \u00ff"
  )

  private val apiPaths = Seq(
    "POST" -> "/v1/queries",
    "POST" -> "/v1/queries/@/status",
    "POST" -> "/v1/queries/@/results",
    "POST" -> "/v1/queries/@/cancel",
    "POST" -> "/v1/tokens",
    "POST" -> "/v1/tokens/list",
    "POST" -> "/v1/tokens/@/revoke",
    "POST" -> "/v1/usage",
    "POST" -> "/v1/statement",
    "POST" -> "/v1/statement/@/@/batch/0",
    "POST" -> "/v1/statement/@/@/cancel",
    "GET"  -> "/iceberg/v1/config?warehouse=@",
    "GET"  -> "/iceberg/v1/@/namespaces?parent=@",
    "GET"  -> "/iceberg/v1/@/namespaces/@",
    "GET"  -> "/iceberg/v1/@/namespaces/@/tables",
    "GET"  -> "/iceberg/v1/@/namespaces/@/tables/@",
    "GET"  -> "/v1/auth/login-config",
    "GET"  -> "/health",
    "GET"  -> "/metrics",
    "GET"  -> "/",
    "GET"  -> "/assets/@",
    "GET"  -> "/@/@"
  )

  private val fieldNames = Seq(
    "query",
    "statement",
    "profile",
    "catalog",
    "schema",
    "sessionId",
    "requestId",
    "queue",
    "clientTag",
    "source",
    "language",
    "params",
    "waitMillis",
    "pageToken",
    "maxRows",
    "name",
    "service",
    "expiresInDays",
    "from",
    "to",
    "groupBy",
    "limit",
    "user",
    "org"
  )

end HttpRequestGen
