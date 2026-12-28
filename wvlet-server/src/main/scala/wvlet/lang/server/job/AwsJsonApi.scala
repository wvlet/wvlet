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

import wvlet.uni.cloud.AwsCredentialsProvider
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.*

import scala.util.control.NonFatal

/** Calls of an AWS service with the JSON 1.1 protocol */
class AwsJsonApi(
    service: String,
    targetPrefix: String,
    region: String,
    endpoint: String,
    credentials: AwsCredentialsProvider
) extends AwsApi(service, region, endpoint, credentials):
  import AwsJsonApi.*

  def call(action: String, body: JSONObject): JSONObject =
    val headers = Seq("content-type" -> ContentType, "x-amz-target" -> s"${targetPrefix}.${action}")
    parseObject(post("/", headers, body.toJSON)).getOrElse(
      throw AwsApiException("NoAnswer", "The answer is no JSON", canRetry = true)
    )

end AwsJsonApi

object AwsJsonApi:
  private val ContentType = "application/x-amz-json-1.1"

  /** The object that a text holds, if it is one */
  def parseObject(text: String): Option[JSONObject] =
    try
      JSON.parse(text) match
        case o: JSONObject =>
          Some(o)
        case _ =>
          None
    catch
      case NonFatal(_) =>
        None

  extension (o: JSONObject)
    def field(name: String): Option[JSONValue] = o.v.find(_._1 == name).map(_._2)

    def string(name: String): Option[String] = field(name).collect { case JSONString(s) =>
      s
    }

    def objects(name: String): Seq[JSONObject] = field(name)
      .collect { case JSONArray(vs) =>
        vs.collect { case o: JSONObject =>
          o
        }
      }
      .getOrElse(Nil)

    def strings(name: String): Seq[String] = field(name)
      .collect { case JSONArray(vs) =>
        vs.collect { case JSONString(s) =>
          s
        }
      }
      .getOrElse(Nil)

  end extension

  /** An object without the fields that are None */
  def obj(fields: (String, JSONValue | Option[JSONValue])*): JSONObject = JSONObject(
    fields.flatMap {
      case (k, Some(v: JSONValue)) =>
        Some(k -> v)
      case (k, v: JSONValue) =>
        Some(k -> v)
      case _ =>
        None
    }
  )

  def arr(values: Seq[String]): JSONArray = JSONArray(values.map(JSONString(_)).toIndexedSeq)

end AwsJsonApi
