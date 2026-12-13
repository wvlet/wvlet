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
package wvlet.lang.engine.udf

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.exec.QueryToken
import wvlet.lang.engine.vector.*
import wvlet.lang.model.expr.UdfScript
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.*

/**
  * The script functions (`def f(...): T = native '<path>'`) of an engine session. Each runs as
  * long-lived processes of its script, started when a statement first calls it and stopped by
  * [[close]], which the host calls when a statement ends
  */
trait ScriptFunctions:
  /**
    * The function running `script`: a scalar function returning `returnType`, or, when `columns` is
    * non-empty, a table function returning them
    */
  def function(
      name: String,
      script: UdfScript,
      returnType: String,
      columns: Seq[UserFunctionParam]
  ): UserFunction

  /** Stop the processes of every function, which start again when called again */
  def close(): Unit

  /** Stop the processes that queries of `scope` ([[QueryToken.scoped]]) started */
  def close(scope: QueryToken): Unit

/** Creates the [[ScriptFunctions]] of a session, on platforms that can start processes */
trait ScriptFunctionsCompat:
  def newScriptFunctions(): ScriptFunctions

  /**
    * Fail with PERMISSION_DENIED when a query would write the local file `path` under a folder that
    * scripts run from (`--allow-udf-dir`), so that no query can plant or change a script
    */
  def checkSaveTarget(path: String): Unit

object ScriptFunctions extends ScriptFunctionsCompatImpl

/**
  * The JSON Lines rows scripts read and write. A script reads one JSON object per input row, keyed
  * by parameter name, and writes one line per input line, in order: a JSON value for a scalar
  * function, a JSON array of row objects for a table function. NULL is `null`; NaN and infinities,
  * which JSON numbers can't hold, are the strings "NaN", "Infinity", and "-Infinity"; dates and
  * timestamps are strings in the engine's text form, e.g. "2026-12-12" and "2026-12-12 10:00:00"
  */
object ScriptRows:

  /** The input line of row `row` of `args`, keyed by the names of `params` */
  def inputLine(params: Seq[UserFunctionParam], args: IndexedSeq[Vec], row: Int): String =
    val fields = params
      .indices
      .map { i =>
        params(i).name -> toJSON(args(i).get(row), params(i).ptype)
      }
    JSONObject(fields).toJSON

  /** The JSON value of an engine value of type `t` */
  private[udf] def toJSON(v: Any, t: PType): JSONValue =
    (v, t) match
      case (null, _) =>
        JSONNull()
      case (b: Boolean, _) =>
        JSONBoolean(b)
      case (i: Int, PType.Int32) =>
        JSONLong(i.toLong)
      case (l: Long, PType.Int64) =>
        JSONLong(l)
      case (d: Double, _) if d.isNaN || d.isInfinite =>
        JSONString(d.toString)
      case (d: Double, _) =>
        JSONDouble(d)
      case (s: String, _) =>
        JSONString(s)
      case (other, _) =>
        JSONString(ValueOps.cast(other, t, PType.Str).toString)

  /** The value of one output line of scalar function `name` */
  def scalarValue(name: String, line: String, t: PType): Any = value(name, parse(name, line), t)

  /**
    * The rows of one output line of table function `name`: a JSON array of objects keyed by column
    * name. A column missing from an object is NULL
    */
  def tableRows(name: String, line: String, columns: Seq[UserFunctionParam]): Seq[IndexedSeq[Any]] =
    parse(name, line) match
      case a: JSONArray =>
        a.v
          .map {
            case o: JSONObject =>
              val m = o.v.toMap
              columns
                .map { c =>
                  m.get(c.name) match
                    case Some(x) =>
                      value(name, x, c.ptype)
                    case None =>
                      null
                }
                .toIndexedSeq
            case other =>
              throw error(name, s"a row that is not a JSON object: ${other.toJSON}")
          }
          .toSeq
      case other =>
        throw error(name, s"a line that is not a JSON array of rows: ${abbreviate(line)}")

  private def parse(name: String, line: String): JSONValue =
    // The parser takes only arrays and objects at the top, so a scalar answer is read in an array
    try
      JSON.parse(s"[${line}]") match
        case a: JSONArray if a.v.size == 1 =>
          a.v.head
        case _ =>
          throw error(name, s"a line that is not one JSON value: ${abbreviate(line)}")
    catch
      case e: WvletLangException =>
        throw e
      case e: Exception =>
        throw error(name, s"a line that is not JSON: ${abbreviate(line)}")

  /** The engine value of type `t` that function `name` returned as `v` */
  private[udf] def value(
      name: String,
      v: JSONValue,
      t: PType,
      kind: String = "Script function"
  ): Any =
    val raw: Any =
      v match
        case _: JSONNull =>
          null
        case b: JSONBoolean =>
          b.v
        case l: JSONLong =>
          l.v
        case d: JSONDouble =>
          d.v
        case s: JSONString =>
          s.v
        case other =>
          throw error(
            name,
            s"${other.toJSON}, which is not a ${t.toString.toLowerCase} value",
            kind
          )
    if raw == null then
      null
    else
      try
        raw match
          case s: String if t != PType.Str =>
            ValueOps.cast(s, PType.Str, t)
          case other =>
            ValueOps.cast(other, PType.AnyT, t)
      catch
        case e: WvletLangException =>
          throw error(name, s"${v.toJSON}: ${e.getMessage}", kind)

  end value

  private def abbreviate(s: String): String =
    if s.length > 200 then
      s"${s.take(200)}..."
    else
      s

  private def error(
      name: String,
      what: String,
      kind: String = "Script function"
  ): WvletLangException = StatusCode.UDF_ERROR.newException(s"${kind} ${name} returned ${what}")

end ScriptRows
