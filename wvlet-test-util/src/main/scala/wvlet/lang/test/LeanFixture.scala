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
package wvlet.lang.test

import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.JSONArray
import wvlet.uni.json.JSON.JSONBoolean
import wvlet.uni.json.JSON.JSONLong
import wvlet.uni.json.JSON.JSONObject
import wvlet.uni.json.JSON.JSONString
import wvlet.uni.json.JSON.JSONValue

import scala.io.Source
import scala.util.Using

/**
  * Reads the JSON fixtures that the Lean models export (`lake exe <name>-traces` in formal/). Each
  * reader fails the test when a value has another type
  */
object LeanFixture:

  /** The fixture at the absolute resource path, from the class path of the given test */
  def load(test: Class[?], path: String): Map[String, JSONValue] =
    val in = Option(test.getResourceAsStream(path)).getOrElse(
      throw AssertionError(s"No fixture at ${path}")
    )
    parse(Using.resource(Source.fromInputStream(in, "UTF-8"))(_.mkString))

  def parse(text: String): Map[String, JSONValue] = obj(JSON.parse(text))

  def obj(v: JSONValue): Map[String, JSONValue] =
    v match
      case JSONObject(entries) =>
        entries.toMap
      case other =>
        unexpected("an object", other)

  def arr(v: JSONValue): List[JSONValue] =
    v match
      case JSONArray(elems) =>
        elems.toList
      case other =>
        unexpected("an array", other)

  def str(v: JSONValue): String =
    v match
      case JSONString(s) =>
        s
      case other =>
        unexpected("a string", other)

  def long(v: JSONValue): Long =
    v match
      case JSONLong(n) =>
        n
      case other =>
        unexpected("an integer", other)

  def int(v: JSONValue): Int = long(v).toInt

  def bool(v: JSONValue): Boolean =
    v match
      case JSONBoolean(b) =>
        b
      case other =>
        unexpected("a boolean", other)

  extension (m: Map[String, JSONValue])
    def list(key: String): List[JSONValue]                 = arr(m(key))
    def objects(key: String): List[Map[String, JSONValue]] = m.list(key).map(obj)
    def str(key: String): String                           = LeanFixture.str(m(key))
    def int(key: String): Int                              = LeanFixture.int(m(key))
    def bool(key: String): Boolean                         = LeanFixture.bool(m(key))

  private def unexpected(expected: String, v: JSONValue): Nothing =
    throw AssertionError(s"Expected ${expected}: ${v.toJSON}")

end LeanFixture
