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
import wvlet.lang.embedded.WvletEmbed
import wvlet.lang.embedded.WvletEmbedColumn
import wvlet.lang.embedded.WvletEmbedConfig
import wvlet.lang.embedded.WvletEmbedCursor
import wvlet.lang.embedded.WvletEmbedResult
import wvlet.lang.embedded.WvletQueryOptions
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
  private var cursors                    = Map.empty[Int, WvletEmbedCursor]
  private var lastCursorId               = 0

  // The rows sent at a time from a cursor
  private val rowsPerRead = 4096

  /** The cancel flag: another thread stores 1 in Int32 slot 0 to ask the running query to stop */
  @JSExport
  def cancelBuffer: js.Any = QueryCancel.sharedBuffer

  /** Open the engine with the options of [[WvletEmbedConfig.fromJson]] */
  @JSExport
  def open(configJson: String): js.Object = respond {
    engine = Some(WvletEmbed.open(WvletEmbedConfig.fromJson(configJson)))
    js.undefined
  }

  /**
    * Run `text` with the options of [[WvletQueryOptions.fromJson]], and respond with `{result:
    * {columns, values}}` or `{error}`
    *
    * @param isCancelled
    *   whether the query was cancelled before it could see [[cancelBuffer]]
    */
  @JSExport
  def query(text: String, optionsJson: String, isCancelled: js.Function0[Boolean]): js.Object =
    startQuery(isCancelled) {
      val r = engine.get.query(text, WvletQueryOptions.fromJson(optionsJson))
      resultOf(r.columns, r.rows)
    }

  /**
    * Run `text`, and respond with its first rows as `{result: {columns, values, cursor}}`. `cursor`
    * is the id for [[read]], and absent when there are no more rows
    */
  @JSExport
  def openCursor(text: String, optionsJson: String, isCancelled: js.Function0[Boolean]): js.Object =
    startQuery(isCancelled) {
      val options = WvletQueryOptions.fromJson(optionsJson).withStream(true)
      val cursor  = engine.get.openQuery(text, options)
      lastCursorId += 1
      cursors += lastCursorId -> cursor
      closingOnError(lastCursorId)(nextRows(lastCursorId, cursor))
    }

  /** Respond with the next rows of a cursor, as [[openCursor]] does */
  @JSExport
  def read(id: Int, isCancelled: js.Function0[Boolean]): js.Object = respond {
    closingOnError(id)(cancellable(isCancelled)(nextRows(id, cursors(id))))
  }

  /** Release a cursor, stopping its query. Does nothing if it has ended */
  @JSExport
  def closeCursor(id: Int): js.Object = respond {
    closeCursorOf(id)
    js.undefined
  }

  private def closeCursorOf(id: Int): Unit =
    val cursor = cursors.get(id)
    cursors -= id
    cursor.foreach(_.close())

  private def closingOnError(id: Int)(body: => js.Any): js.Any =
    try
      body
    catch
      case e: Throwable =>
        closeCursorOf(id)
        throw e

  private def nextRows(id: Int, cursor: WvletEmbedCursor): js.Any =
    val rows   = cursor.take(rowsPerRead).toIndexedSeq
    val result = resultOf(cursor.columns, rows)
    if cursor.hasNext then
      result.updateDynamic("cursor")(id)
    else
      closeCursorOf(id)
    result

  @JSExport
  def close(): js.Object = respond {
    engine.foreach(_.close())
    js.undefined
  }

  private def respond(body: => js.Any): js.Object =
    try
      js.Dynamic.literal(result = body)
    catch
      case e: Throwable =>
        val error = Weaver.of[CompileError].toJson(CompileError.of(e))
        js.Dynamic.literal(error = js.JSON.parse(error))

  private def startQuery(isCancelled: js.Function0[Boolean])(body: => js.Any): js.Object = respond {
    // Before the cancel flag is armed, so that cancelling this query doesn't stop the open streams
    engine.foreach(_.spoolOpenStreams())
    cancellable(isCancelled)(body)
  }

  private def cancellable(isCancelled: js.Function0[Boolean])(body: => js.Any): js.Any =
    QueryCancel.arm()
    try
      // Arming clears a cancel that came before
      if isCancelled() then
        throw QueryCancel.cancelled()
      body
    finally
      QueryCancel.disarm()

  private def resultOf(
      columns: IndexedSeq[WvletEmbedColumn],
      rows: IndexedSeq[IndexedSeq[Any]]
  ): js.Dynamic = js
    .Dynamic
    .literal(
      columns = columns.map(c => js.Dynamic.literal(name = c.name, `type` = c.typeName)).toJSArray,
      values = rows.map(_.map(JSValues.toJS).toJSArray).toJSArray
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
