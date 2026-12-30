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
package wvlet.lang.sdk.js

import wvlet.lang.api.v1.compile.CompileError
import wvlet.lang.compiler.QueryCancel
import wvlet.lang.embedded.QueryLanguage
import wvlet.lang.embedded.WvletEmbed
import wvlet.lang.embedded.WvletEmbedResult
import wvlet.uni.weaver.Weaver

import scala.scalajs.js
import scala.scalajs.js.JSConverters.*
import scala.scalajs.js.annotation.JSExport
import scala.scalajs.js.annotation.JSExportTopLevel

/**
  * The engine of the TypeScript SDK, called from its worker thread (`src/worker.ts`). A worker
  * holds one engine, since the cancel flag of [[QueryCancel]] belongs to the whole thread
  */
@JSExportTopLevel("EngineRunner")
object EngineRunner:
  private var engine: Option[WvletEmbed] = None

  /** The cancel flag: another thread stores 1 in Int32 slot 0 to ask the running query to stop */
  @JSExport
  def cancelBuffer: js.Any = QueryCancel.sharedBuffer

  @JSExport
  def open(baseDir: String): js.Object = respond {
    engine = Some(WvletEmbed.open(baseDir))
    js.undefined
  }

  /**
    * Run `text` and respond with `{result: {columns, values}}` or `{error}`
    *
    * @param isCancelled
    *   whether the query was cancelled before it could see [[cancelBuffer]]
    */
  @JSExport
  def query(text: String, language: String, isCancelled: js.Function0[Boolean]): js.Object =
    respond {
      QueryCancel.arm()
      try resultOf(engine.get.query(text, languageOf(language), () => isCancelled()))
      finally QueryCancel.disarm()
    }

  @JSExport
  def close(): js.Object = respond {
    engine.foreach(_.close())
    js.undefined
  }

  private def languageOf(name: String): QueryLanguage =
    name match
      case "sql" =>
        QueryLanguage.Sql
      case "auto" =>
        QueryLanguage.Auto
      case _ =>
        QueryLanguage.Wvlet

  private def respond(body: => js.Any): js.Object =
    try
      js.Dynamic.literal(result = body)
    catch
      case e: Throwable =>
        val error = Weaver.of[CompileError].toJson(CompileError.of(e))
        js.Dynamic.literal(error = js.JSON.parse(error))

  private def resultOf(r: WvletEmbedResult): js.Any = js
    .Dynamic
    .literal(
      columns =
        r.columns.map(c => js.Dynamic.literal(name = c.name, `type` = c.typeName)).toJSArray,
      values = r.rows.map(_.map(JSValues.toJS).toJSArray).toJSArray
    )

end EngineRunner

/** Values of a [[WvletEmbedResult]] as JavaScript values */
private[js] object JSValues:
  // Number.MAX_SAFE_INTEGER
  private val maxSafeInteger = 9007199254740991L

  /**
    * A long is a number, or a bigint when a number can't hold it exactly. Arrays become arrays, and
    * maps and structs become objects
    */
  def toJS(v: Any): js.Any =
    v match
      case l: Long =>
        if l >= -maxSafeInteger && l <= maxSafeInteger then
          l.toDouble
        else
          js.BigInt(l.toString)
      case s: Seq[?] =>
        s.map(toJS).toJSArray
      case m: Map[?, ?] =>
        // Unlike an assignment, fromEntries also keeps a key named __proto__
        js.Dynamic
          .global
          .Object
          .fromEntries(
            m.iterator.map((k, x) => js.Array[js.Any](String.valueOf(k), toJS(x))).toJSArray
          )
      case null =>
        null
      case s: String =>
        s
      case b: Boolean =>
        b
      case d: Double =>
        d
      case other =>
        other.toString

end JSValues
