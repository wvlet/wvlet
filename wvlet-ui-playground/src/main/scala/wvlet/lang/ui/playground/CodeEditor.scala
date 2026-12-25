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
package wvlet.lang.ui.playground

import wvlet.lang.api.LinePosition
import wvlet.lang.ui.component.editor.WvletSyntax
import wvlet.uni.dom.RxElement
import wvlet.uni.dom.all.{*, given}
import wvlet.uni.rx.Rx
import wvlet.uni.rx.RxVar
import wvlet.uni.text.syntax.Language
import wvlet.uni.ui.LineMarker
import wvlet.uni.ui.CodeEditor as UniCodeEditor

/**
  * A playground code editor: uni's CodeEditor with the playground's languages and key bindings.
  *
  * @param text
  *   the editor text: edits are written to it, and a new value replaces the editor's text
  * @param language
  *   the language for syntax highlighting (`wvlet` or `sql`)
  * @param onAction
  *   called with the id of an action bound to a key, e.g. `run-query` for Cmd/Ctrl+Enter, and with
  *   `focus` when the editor gets the focus
  * @param markers
  *   gutter markers to show, e.g. the outcome of each `test` line
  * @param onMarkerClick
  *   called with a clickable marker that was clicked
  * @param autoHeight
  *   the min and max height in pixels, for an editor sized to its text (a notebook cell); without
  *   it, the editor fills its container
  * @param lineNumbers
  *   whether the editor shows line numbers
  */
class CodeEditor(
    text: RxVar[String],
    language: Rx[String],
    readOnly: Boolean = false,
    onAction: String => Unit = _ => (),
    markers: Rx[Seq[LineMarker]] = Rx.const(Nil),
    onMarkerClick: LineMarker => Unit = _ => (),
    autoHeight: Option[(Int, Int)] = None,
    lineNumbers: Boolean = false
) extends RxElement:
  // The markers last shown, to find a clicked one by its index
  private var shownMarkers: Seq[LineMarker] = Nil

  private val editor: UniCodeEditor =
    val actions = Seq(
      "Mod-Enter"       -> "run-query",
      "Ctrl-J Ctrl-R"   -> "run-query",
      "Shift-Mod-Enter" -> "run-production-query",
      "Ctrl-Enter"      -> "run-subquery",
      "Shift-Enter"     -> "describe-query",
      "Ctrl-J Ctrl-D"   -> "describe-query"
    )
    val base = UniCodeEditor(text)
      .withLanguage(language.map(CodeEditor.languageOf))
      .withReadOnly(readOnly)
      .withMarkers(
        markers.map { ms =>
          shownMarkers = ms
          ms
        }
      )
      .onMarkerClick(i => shownMarkers.lift(i).filter(_.clickable).foreach(onMarkerClick))
      .onFocus(() => onAction("focus"))
    val withKeys =
      actions.foldLeft(base) { case (e, (keys, action)) =>
        e.withKeyBinding(keys, () => onAction(action))
      }
    val sized    = autoHeight.fold(withKeys)((min, max) => withKeys.withAutoHeight(min, max))
    val numbered =
      if lineNumbers then
        sized.withLineNumbers()
      else
        sized
    if readOnly then
      numbered.withWordWrap()
    else
      numbered

  end editor

  /** The 1-origin line and column of the cursor */
  def cursor: LinePosition =
    val p = editor.cursor
    LinePosition(p.line, p.column)

  def focus(): Unit = editor.focus()

  /** Scroll to a 1-origin line, select it, and focus the editor */
  def revealLine(line: Int): Unit = editor.revealLine(line)

  override def render: RxElement = div(
    cls -> (
      if autoHeight.isDefined then
        "pg-editor pg-editor--auto"
      else
        "pg-editor"
    ),
    editor
  )

end CodeEditor

object CodeEditor:
  /**
    * The Wvlet language of the playground's editors, with hover and completion once
    * [[PlaygroundUI]] sets them up
    */
  var wvlet: Language = WvletSyntax.language()

  def languageOf(name: String): Language =
    name match
      case "sql" =>
        Language.sql
      case _ =>
        wvlet

end CodeEditor
