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
package wvlet.lang.ui.server

import wvlet.lang.api.LinePosition
import wvlet.lang.api.v1.frontend.FrontendApi.QueryInfoRequest
import wvlet.lang.api.v1.query.QueryInfo
import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.api.v1.query.QuerySelection
import wvlet.lang.api.v1.query.QueryStatus
import wvlet.uni.dom.RxElement
import wvlet.uni.dom.all.{*, given}
import wvlet.uni.rx.Rx
import wvlet.uni.rx.RxVar

import scala.scalajs.js

/** A run from the editor or a cell: the submitted query, then its state until it finishes */
case class EditorRun(
    label: String,
    queryId: Option[String] = None,
    info: Option[QueryInfo] = None,
    error: Option[String] = None
):
  /** The query's status, or the state before there is one */
  def status: String = info
    .map(_.status.toString.toLowerCase)
    .getOrElse(
      if error.nonEmpty then
        "failed"
      else
        "queued"
    )

  /** Why the run failed, as boxes to show in place of a result. Empty without an error */
  def problems: Seq[RxElement] =
    error match
      case Some(e) =>
        Seq(div(cls -> "wv-error", role -> "alert", pre(cls -> "wv-pre", e)))
      case None =>
        info
          .toSeq
          .flatMap(_.errors)
          .map { e =>
            div(
              cls  -> "wv-error-box",
              role -> "alert",
              div(cls -> "wv-error-box__code", e.statusCode.toString),
              pre(cls -> "wv-pre", e.message)
            )
          }

  /** What to show for a finished query without an error, rows, or other output */
  def endText: String =
    if info.exists(_.status == QueryStatus.CANCELED) then
      "Canceled."
    else
      "Done."

end EditorRun

/**
  * Runs queries of one place of the page, such as the editor or a notebook cell, in `sessionId`.
  * `run` is the state of the latest one: a newer run supersedes the one before, whose late answers
  * are ignored
  */
class QueryRun(conn: ServerConnection, sessionId: String):
  val run: RxVar[Option[EditorRun]]                        = Rx.variable(None)
  private var nextPoll: Option[js.timers.SetTimeoutHandle] = None
  private var runSeq: Long                                 = 0L

  /** Submits a query, and calls `onSubmitted` with its id once the server has taken it */
  def submit(
      label: String,
      query: String,
      selection: QuerySelection,
      position: LinePosition = LinePosition.NoPosition
  )(onSubmitted: String => Unit): Unit =
    clear()
    val seq              = runSeq
    def current: Boolean = runSeq == seq
    run := Some(EditorRun(label))
    conn
      .rpc
      .FrontendApi
      .submitQuery(
        QueryRequest(
          query = query,
          querySelection = selection,
          linePosition = position,
          isDebugRun = false,
          sessionId = Some(sessionId),
          source = Some("wvlet-ui"),
          groupPreview = true
        )
      )
      .map { r =>
        if current then
          val submitted = EditorRun(label, queryId = Some(r.queryId))
          run := Some(submitted)
          onSubmitted(r.queryId)
          // Asks again only after an answer, so that no older answer can replace a newer one
          def check(): Unit = conn
            .rpc
            .FrontendApi
            .getQueryInfo(QueryInfoRequest(r.queryId, "0"))
            .map { info =>
              if current then
                run := Some(submitted.copy(info = Some(info)))
                if !info.status.isFinished then
                  nextPoll = Some(js.timers.setTimeout(QueryRun.PollMillis.toDouble)(check()))
            }
            .recover { case e: Throwable =>
              if current then
                run := Some(submitted.copy(error = Some(conn.errorMessage(e))))
            }
            .run()
          check()
      }
      .recover { case e: Throwable =>
        if current then
          run := Some(EditorRun(label, error = Some(conn.errorMessage(e))))
      }
      .run()

  end submit

  /** Forgets the latest run and its result */
  def clear(): Unit =
    nextPoll.foreach(js.timers.clearTimeout)
    nextPoll = None
    runSeq += 1
    run := None

end QueryRun

object QueryRun:
  val PollMillis: Int = 500
