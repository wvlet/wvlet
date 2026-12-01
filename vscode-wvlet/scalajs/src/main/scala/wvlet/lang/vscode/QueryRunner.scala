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
package wvlet.lang.vscode

import wvlet.lang.api.LinePosition
import wvlet.lang.compiler.QueryCancel
import wvlet.lang.runner.editor.EditorResponse
import wvlet.lang.runner.editor.EditorSession
import wvlet.uni.weaver.Weaver

import scala.scalajs.js
import scala.scalajs.js.annotation.JSExport
import scala.scalajs.js.annotation.JSExportTopLevel

/**
  * The query runner of the VS Code extension, called from its worker thread (`src/worker.ts`)
  */
@JSExportTopLevel("QueryRunner")
object QueryRunner:
  private var sessions = Map.empty[String, EditorSession]

  /**
    * The cancel flag: another thread stores 1 in Int32 slot 0 to ask the running query to stop
    */
  @JSExport
  def cancelBuffer: js.Any = QueryCancel.sharedBuffer

  /**
    * Run the statement at the 1-origin `line` and `column`, or the whole text when `line` is 0.
    * Returns an [[EditorResponse]] as JSON
    */
  @JSExport
  def run(
      text: String,
      path: String,
      baseDir: String,
      hasWorkspace: Boolean,
      line: Int,
      column: Int,
      maxRows: Int
  ): String =
    val session = sessions.getOrElse(
      baseDir, {
        val s = EditorSession(baseDir, Option.when(hasWorkspace)(baseDir))
        sessions += baseDir -> s
        s
      }
    )
    val position = Option.when(line > 0)(LinePosition(line, column))
    QueryCancel.arm()
    try Weaver.of[EditorResponse].toJson(session.run(text, path, position, maxRows))
    finally QueryCancel.disarm()

end QueryRunner
