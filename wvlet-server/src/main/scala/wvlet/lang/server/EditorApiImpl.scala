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

import wvlet.lang.api.v1.editor.EditorApi
import wvlet.lang.api.v1.editor.EditorApi.*

/**
  * [[EditorApi]] over the sessions' language services: each call compiles in the session the
  * request names, on a compiler apart from the one its statements run on
  */
class EditorApiImpl(sessions: ScriptRunnerSessions) extends EditorApi:
  private def service(sessionId: Option[String]) = sessions.runnerFor(sessionId).languageService

  override def checkQuery(request: EditorTextRequest): EditorCheck = service(request.sessionId)
    .check(request.text)

  override def completeQuery(request: EditorPositionRequest): EditorCompletions = service(
    request.sessionId
  ).complete(request.text, request.offset)

  override def hoverQuery(request: EditorPositionRequest): EditorHover = service(request.sessionId)
    .hover(request.text, request.offset)

  override def listCatalog(request: CatalogRequest): CatalogListing = service(request.sessionId)
    .listCatalog(request.schema)
