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
import wvlet.uni.json.JSON.*

/**
  * Compares JSON with the schemas of an OpenAPI file, for the parts of OpenAPI that Wvlet's file
  * uses. A schema with another keyword fails, so that nothing in the file goes unchecked. The tests
  * compare the limits of the fields with those of the server ([[requestLimits]])
  */
class OpenApiCheck(spec: JSONObject):
  import OpenApiCheck.*

  val paths: Seq[String] = at(spec, "paths").asInstanceOf[JSONObject].v.map(_._1)

  private def operation(path: String): JSONValue = at(spec, "paths", path, "post")

  /** The statuses that the file lists for `path` */
  def statusesOf(path: String): Set[Int] =
    at(operation(path), "responses").asInstanceOf[JSONObject].v.map(_._1.toInt).toSet

  /** What is wrong with an answer of `path`, or nothing */
  def problemsOfResponse(path: String, status: Int, body: String): Seq[String] =
    at(operation(path), "responses").asInstanceOf[JSONObject].get(status.toString) match
      case None =>
        Seq(s"${path} has no status ${status} in the file")
      case Some(r) =>
        problems(at(r, "content", "application/json", "schema"), JSON.parse(body), "$")

  /** What is wrong with a request to `path`, or nothing */
  def problemsOfRequest(path: String, body: String): Seq[String] = problems(
    at(operation(path), "requestBody", "content", "application/json", "schema"),
    JSON.parse(body),
    "$"
  )

  private def requestProperties(path: String): Seq[(String, JSONValue)] =
    resolve(at(operation(path), "requestBody", "content", "application/json", "schema"))
      .get("properties")
      .get
      .asInstanceOf[JSONObject]
      .v

  /** The fields of the request of `path` */
  def requestFields(path: String): Set[String] = requestProperties(path).map(_._1).toSet

  /** The numbers that the file gives for a field of the request of `path`, such as its `maximum` */
  def requestLimits(path: String, field: String): Map[String, Long] =
    resolve(requestProperties(path).toMap.apply(field))
      .v
      .collect { case (k, JSONLong(n)) =>
        k -> n
      }
      .toMap

  private def resolve(schema: JSONValue): JSONObject =
    val o = schema.asInstanceOf[JSONObject]
    o.get("$ref") match
      case Some(JSONString(ref)) =>
        resolve(at(spec, ref.stripPrefix("#/").split("/").toSeq*))
      case _ =>
        o

  private def problems(schema: JSONValue, v: JSONValue, where: String): Seq[String] =
    val s = resolve(schema)
    s.v
      .map(_._1)
      .filterNot(known.contains)
      .foreach(k => throw IllegalArgumentException(s"OpenApiCheck doesn't know ${k} (${where})"))
    def wrong(what: String) = Seq(s"${where} ${what}: ${v.toJSON.take(200)}")
    val isNull              = v.isInstanceOf[JSONNull]
    if isNull then
      if s.get("nullable").contains(JSONBoolean(true)) then
        Nil
      else
        wrong("is null")
    else
      val inEnum =
        s.get("enum") match
          case Some(JSONArray(values)) if !values.contains(v) =>
            wrong("isn't one of the enum")
          case _ =>
            Nil
      inEnum ++ (
        (s.get("type"), v) match
          case (None, _) =>
            Nil
          case (Some(JSONString("object")), o: JSONObject) =>
            val props    = s.get("properties").map(_.asInstanceOf[JSONObject].v.toMap).get
            val required = s
              .get("required")
              .toSeq
              .flatMap { case JSONArray(names) =>
                names.map { case JSONString(n) =>
                  n
                }
              }
            required.filter(o.get(_).isEmpty).map(n => s"${where} has no ${n}") ++
              o.v
                .flatMap { (name, x) =>
                  props.get(name) match
                    case Some(p) =>
                      problems(p, x, s"${where}.${name}")
                    case None =>
                      Seq(s"${where} has the unlisted field ${name}")
                }
          case (Some(JSONString("array")), JSONArray(xs)) =>
            xs.zipWithIndex.flatMap((x, i) => problems(s.get("items").get, x, s"${where}[${i}]"))
          case (Some(JSONString("string")), JSONString(x)) =>
            if s.get("format").contains(JSONString("date-time")) &&
              scala.util.Try(java.time.OffsetDateTime.parse(x)).isFailure
            then
              wrong("isn't a date-time")
            else
              Nil
          case (Some(JSONString("integer")), _: JSONLong) =>
            Nil
          case (Some(JSONString("boolean")), _: JSONBoolean) =>
            Nil
          case (Some(t), _) =>
            wrong(s"isn't of type ${t.toJSON}")
      )
    end if

  end problems

end OpenApiCheck

object OpenApiCheck:
  private val known = Set(
    "type",
    "format",
    "enum",
    "nullable",
    "properties",
    "required",
    "additionalProperties",
    "items",
    "description",
    "default",
    "minimum",
    "maximum",
    "minLength",
    "maxLength"
  )

  private def at(v: JSONValue, path: String*): JSONValue =
    path.foldLeft(v) { (x, name) =>
      x.asInstanceOf[JSONObject]
        .get(name)
        .getOrElse(throw IllegalArgumentException(s"No ${name} of ${path.mkString("/")}"))
    }

end OpenApiCheck
