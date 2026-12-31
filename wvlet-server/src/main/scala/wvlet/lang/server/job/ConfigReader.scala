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

import wvlet.lang.api.UrlRedaction
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.*

import scala.util.control.NonFatal

/**
  * Reads the values of a JSONC settings file, and fails with a message for its author.
  *
  * @param file
  *   the kind and the path of the file, for the messages
  */
private[server] class ConfigReader(file: String):
  def fail(msg: String): Nothing =
    throw StatusCode.INVALID_ARGUMENT.newException(ConfigReader.visible(s"Invalid ${file}: ${msg}"))

  /** The fields of the object that `text` holds */
  def parse(text: String, known: Set[String]): Map[String, JSONValue] =
    try
      fields(JSON.parse(text), "the file", known)
    catch
      case e: WvletLangException =>
        throw e
      case NonFatal(e) =>
        fail(s"malformed JSON (${e.getMessage})")

  /** The fields of an object. With an empty `known`, any name will do */
  def fields(v: JSONValue, what: String, known: Set[String]): Map[String, JSONValue] =
    v match
      case o: JSONObject =>
        val names = o.v.map(_._1)
        names
          .find(k => known.nonEmpty && !known.contains(k))
          .foreach { k =>
            val shown =
              if ConfigReader.mayHoldSecret(k) then
                "***"
              else
                k
            fail(s"unknown key '${shown}' in ${what} (known: ${known.toSeq.sorted.mkString(", ")})")
          }
        names.diff(names.distinct).headOption.foreach(k => fail(s"'${k}' repeats in ${what}"))
        o.v.toMap
      case _ =>
        fail(s"${what} must be an object")

  def int(v: Option[JSONValue], what: String, max: Long): Int =
    v match
      case Some(JSONLong(n)) if n >= 1 && n <= max =>
        n.toInt
      case _ =>
        fail(s"${what} must be an integer within 1 and ${max}")

  def textOf(v: JSONValue, what: String): String =
    v match
      case JSONString(s) if s.trim.nonEmpty =>
        s
      case _ =>
        fail(s"${what} must be a text")

  def textsOf(v: JSONValue, what: String): Seq[String] =
    v match
      case JSONArray(vs) if vs.nonEmpty =>
        vs.map(textOf(_, s"each of ${what}"))
      case _ =>
        fail(s"${what} must be a list of names")

end ConfigReader

private[server] object ConfigReader:
  /** Whether `text` holds a URL with a user name or parameters, which a message must not quote */
  def mayHoldSecret(text: String): Boolean =
    // Also with typos that hide a URL: `https://us er:password@host`, `https:/user:password@host`
    val ends   = UrlRedaction.endsToken
    val joined = Seq(
      text,
      text.filterNot(ends),
      text.map(c =>
        if ends(c) then
          '_'
        else
          c
      )
    )
    (joined ++ joined.map(HttpScheme.replaceFirstIn(_, "http://"))).exists(t =>
      UrlRedaction.redact(t) != t
    )

  private val HttpScheme = "^(?i)https?:/*".r

  /**
    * `text` with its control and formatting characters as `\uXXXX`. The author of a file may use
    * them to hide or fake a message on the reader's terminal
    */
  def visible(text: String): String = text.flatMap { c =>
    if c.isControl || c.getType == Character.FORMAT || c == '\u2028' || c == '\u2029' then
      f"\\u${c.toInt}%04x"
    else
      c.toString
  }

end ConfigReader
