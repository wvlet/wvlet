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

import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.JSONNull
import wvlet.uni.json.JSON.JSONObject
import wvlet.uni.surface.CName

import scala.util.control.NonFatal

/**
  * Lets RPC clients send `"requestId": null` for a request without an id. uni's codec rejects null
  * for a field that isn't optional, and fills in the default only when the field is absent.
  */
private[server] object NullRequestIds:
  private val requestId = CName.toCanonicalName("requestId")

  /** `body` without the null request ids of its arguments */
  def drop(body: String): String =
    if !body.contains("null") then
      body
    else
      try
        JSON.parse(body) match
          case o: JSONObject =>
            val dropped = JSONObject(
              o.v
                .map {
                  case ("request", args: JSONObject) =>
                    "request" -> JSONObject(args.v.map((k, v) => k -> dropFrom(v)))
                  case other =>
                    other
                }
            )
            if dropped == o then
              body
            else
              dropped.toJSON
          case _ =>
            body
      catch
        // The codec reports what is wrong with it
        case NonFatal(_) =>
          body

  private def dropFrom(arg: JSON.JSONValue): JSON.JSONValue =
    arg match
      case o: JSONObject =>
        JSONObject(
          o.v.filterNot((k, v) => v.isInstanceOf[JSONNull] && CName.toCanonicalName(k) == requestId)
        )
      case _ =>
        arg

end NullRequestIds
