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
package wvlet.lang.api.v1.editor

import wvlet.uni.http.router.RxRouter
import wvlet.uni.http.router.RxRouterProvider

/**
  * Language services for editors on the server: compile errors, completion, and hover for Wvlet
  * text, and the tables a session can read. Each call compiles the text in the given session's
  * catalog and `use` context without running it, so the answers match what a run in that session
  * would see.
  */
trait EditorApi:
  import EditorApi.*

  /** Compile `text` without running it, and report its first error, if any */
  def checkQuery(request: EditorTextRequest): EditorCheck

  /** Completion candidates at a 0-origin offset of the text, best first */
  def completeQuery(request: EditorPositionRequest): EditorCompletions

  /** The tooltip at a 0-origin offset: a column's type, a step's schema, or a function's docs */
  def hoverQuery(request: EditorPositionRequest): EditorHover

  /**
    * The schemas of the session's current catalog, and the tables of one schema (the session's
    * current schema when none is given) with their columns
    */
  def listCatalog(request: CatalogRequest): CatalogListing

end EditorApi

object EditorApi extends RxRouterProvider:
  override def router = RxRouter.of[EditorApi]

  /** Wvlet text of an editor, compiled in `sessionId`'s session (the default one when absent) */
  case class EditorTextRequest(text: String, sessionId: Option[String] = None)

  /** A 0-origin UTF-16 offset in the text of an editor */
  case class EditorPositionRequest(text: String, offset: Int, sessionId: Option[String] = None)

  /**
    * A compile error at a 1-origin line and column. `line` is 0 when the compiler gave no position
    */
  case class EditorDiagnostic(line: Int, column: Int, code: String, message: String)

  /** The errors of a compiled text; empty when it compiles */
  case class EditorCheck(diagnostics: Seq[EditorDiagnostic] = Nil)

  /** A completion candidate; `kind` is an LSP CompletionItemKind number */
  case class EditorCompletion(label: String, kind: Int, detail: String)

  case class EditorCompletions(items: Seq[EditorCompletion] = Nil)

  /**
    * A tooltip in markdown over a 1-origin range. `content` is empty when there is nothing to show
    */
  case class EditorHover(
      content: String = "",
      startLine: Int = 0,
      startColumn: Int = 0,
      endLine: Int = 0,
      endColumn: Int = 0
  )

  case class CatalogRequest(sessionId: Option[String] = None, schema: Option[String] = None)

  case class CatalogColumn(name: String, dataType: String)

  case class CatalogTable(name: String, columns: Seq[CatalogColumn] = Nil)

  /**
    * The session's catalog: its schemas, and the tables of `schema`. `truncated` is set when the
    * schema has more tables than are listed. `error` reports a catalog that could not be read
    */
  case class CatalogListing(
      catalog: String,
      currentSchema: String,
      schema: String,
      schemas: Seq[String] = Nil,
      tables: Seq[CatalogTable] = Nil,
      truncated: Boolean = false,
      error: Option[String] = None
  )

end EditorApi
