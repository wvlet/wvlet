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

import wvlet.lang.api.v1.editor.EditorApi.EditorPositionRequest
import wvlet.lang.api.v1.editor.EditorApi.EditorTextRequest
import wvlet.lang.ui.component.monaco.MonacoEditor
import wvlet.uni.rx.Rx

import scala.collection.mutable
import scala.scalajs.js

/**
  * Completion, hover, and compile errors for the Wvlet editors of the page, answered by the server
  * in each editor's session, so they see the same tables and `use` context as its runs
  */
object EditorServices:
  // The session of each editor, by its element id
  private val sessions                    = mutable.Map.empty[String, String]
  private var registered                  = false
  private var conn: ServerConnection      = null
  private def sessionOf(editorId: String) = sessions.get(editorId)

  /** Answer completion and hover for the page's editors through `connection` */
  def register(connection: ServerConnection): Unit =
    conn = connection
    if !registered then
      registered = true
      MonacoEditor.followDocumentTheme()
      Highlight.warmUp()
      MonacoEditor.registerAsyncLanguageServices(
        (text, offset, editorId) =>
          promiseOf(
            conn
              .rpc
              .EditorApi
              .hoverQuery(EditorPositionRequest(text, offset, sessionOf(editorId)))
              .map { h =>
                if h.content.isEmpty then
                  null
                else
                  js.Dynamic
                    .literal(
                      content = h.content,
                      startLine = h.startLine,
                      startColumn = h.startColumn,
                      endLine = h.endLine,
                      endColumn = h.endColumn
                    )
                    .asInstanceOf[js.Any]
              },
            null
          ),
        (text, offset, editorId) =>
          promiseOf(
            conn
              .rpc
              .EditorApi
              .completeQuery(EditorPositionRequest(text, offset, sessionOf(editorId)))
              .map(r =>
                js.Array(
                  r.items
                    .map(i =>
                      js.Dynamic.literal(label = i.label, kind = i.kind, detail = i.detail)
                    )*
                )
              ),
            js.Array[js.Dynamic]()
          ),
        js.Array[String]()
      )
    end if

  end register

  /** Run language requests of `editorId` in `sessionId` */
  def attach(editorId: String, sessionId: String): Unit = sessions(editorId) = sessionId

  def detach(editorId: String): Unit = sessions.remove(editorId)

  /** A promise of the value of `rx`, or `fallback` when the call fails */
  private def promiseOf[A](rx: Rx[A], fallback: A): js.Promise[A] = js.Promise[A] { (resolve, _) =>
    rx.map(a => resolve(a))
      .recover { case _: Throwable =>
        resolve(fallback)
      }
      .run()
  }

  /**
    * Underline compile errors of `editor` as its text changes: the text is checked in `sessionId`'s
    * session after a pause in typing. Answers to older texts are dropped.
    */
  class LiveCheck(editor: MonacoEditor, sessionId: String, delayMillis: Int = 400):
    private var timer: Option[js.timers.SetTimeoutHandle] = None
    private var seq                                       = 0L

    /** Check the current text after the delay */
    def schedule(): Unit =
      timer.foreach(js.timers.clearTimeout)
      timer = Some(js.timers.setTimeout(delayMillis.toDouble)(checkNow()))

    /** Check the current text now */
    def checkNow(): Unit = Option(conn).foreach { c =>
      seq += 1
      val mine = seq
      c.rpc
        .EditorApi
        .checkQuery(EditorTextRequest(editor.getText(), Some(sessionId)))
        .map { r =>
          if mine == seq then
            editor.setDiagnostics(
              js.Array(
                r.diagnostics
                  .map(d =>
                    js.Dynamic.literal(line = d.line, column = d.column, message = d.message)
                  )*
              )
            )
        }
        .recover { case _: Throwable =>
          ()
        }
        .run()
    }

    def stop(): Unit =
      timer.foreach(js.timers.clearTimeout)
      timer = None
      seq += 1

  end LiveCheck

end EditorServices
