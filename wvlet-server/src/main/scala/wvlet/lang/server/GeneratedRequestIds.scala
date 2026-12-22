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
import wvlet.uni.json.JSON.JSONNull
import wvlet.uni.json.JSON.JSONObject
import wvlet.uni.json.JSON.JSONString
import wvlet.uni.surface.CName
import wvlet.uni.util.ULID

import scala.util.control.NonFatal

/**
  * Gives each RPC request that leaves out a generated id (`requestId: ULID = ULID.newULID`) one of
  * its own. uni's codec evaluates a field's default once per process, so all such requests would
  * share one id, and the server would answer them as retries of the first.
  */
private[server] class GeneratedRequestIds(route: RPCRoute):
  // The ULID fields with a default, by the parameter that holds them
  private val fields: Map[String, Seq[String]] =
    route
      .codec
      .method
      .args
      .map { arg =>
        CName.toCanonicalName(arg.name) ->
          arg
            .surface
            .params
            .filter(p => p.surface.rawType == classOf[ULID] && p.getDefaultValue.isDefined)
            .map(_.name)
      }
      .filter(_._2.nonEmpty)
      .toMap

  /** `body` with an id in each such field it lacks */
  def fill(body: String): String =
    if fields.isEmpty then
      body
    else
      try
        JSON.parse(body) match
          case o: JSONObject =>
            val filled = JSONObject(
              o.v
                .map {
                  case ("request", args: JSONObject) =>
                    "request" -> JSONObject(args.v.map((k, v) => k -> fillArg(k, v)))
                  case other =>
                    other
                }
            )
            if filled == o then
              body
            else
              filled.toJSON
          case _ =>
            body
      catch
        // The codec reports what is wrong with it
        case NonFatal(_) =>
          body

  private def fillArg(name: String, value: JSON.JSONValue): JSON.JSONValue =
    value match
      case o: JSONObject =>
        val sent =
          o.v.filterNot(_._2.isInstanceOf[JSONNull]).map((k, _) => CName.toCanonicalName(k)).toSet
        fields
          .getOrElse(CName.toCanonicalName(name), Nil)
          .filterNot(f => sent.contains(CName.toCanonicalName(f))) match
          case Nil =>
            o
          case missing =>
            val names = missing.map(CName.toCanonicalName).toSet
            JSONObject(
              o.v.filterNot((k, _) => names.contains(CName.toCanonicalName(k))) ++
                missing.map(_ -> JSONString(ULID.newULIDString))
            )
      case _ =>
        value

end GeneratedRequestIds
