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
import wvlet.lang.ui.component.monaco.MonacoEditor
import wvlet.uni.dom.RxElement
import wvlet.uni.dom.all.{*, given}
import wvlet.uni.rx.Cancelable
import wvlet.uni.rx.Rx
import wvlet.uni.rx.RxVar
import wvlet.uni.ui.ColorScheme
import org.scalajs.dom

import scala.scalajs.js

/**
  * A marker in the editor's gutter at a 1-origin line: `kind` picks its look, `message` its hover
  * text, and `clickable` whether a click on it calls the editor's `onMarkerClick`
  */
case class LineMarker(line: Int, kind: String, message: String, clickable: Boolean = false)

/**
  * A Monaco editor that fills its container (Monaco's automatic layout follows the pane sizes).
  *
  * @param text
  *   the editor text: edits are written to it, and a new value replaces the editor's text
  * @param language
  *   the language for syntax highlighting (`wvlet` or `sql`)
  * @param onAction
  *   called with the id of a Monaco action bound to a key, e.g. `run-query` for Cmd/Ctrl+Enter
  * @param markers
  *   gutter markers to show, e.g. the outcome of each `test` line
  * @param onMarkerClick
  *   called with a clickable marker that was clicked
  * @param autoHeight
  *   the min and max height in pixels, for an editor sized to its text (a notebook cell); without
  *   it, the editor fills its container
  * @param lineNumbers
  *   whether an auto-height editor shows line numbers
  */
class CodeEditor(
    editorId: String,
    text: RxVar[String],
    language: Rx[String],
    theme: Rx[ColorScheme],
    readOnly: Boolean = false,
    onAction: String => Unit = _ => (),
    markers: Rx[Seq[LineMarker]] = Rx.const(Nil),
    onMarkerClick: LineMarker => Unit = _ => (),
    autoHeight: Option[(Int, Int)] = None,
    lineNumbers: Boolean = false
) extends RxElement:
  private val editor = new MonacoEditor(editorId, "wvlet", text.get, action = cmd => onAction(cmd))

  private var subscriptions: Seq[Cancelable] = Nil
  private var shownMarkers: Seq[LineMarker]  = Nil

  /** The 1-origin line and column of the cursor */
  def cursor: LinePosition = LinePosition(
    editor.getLinePosition().toInt,
    editor.getColumnPosition().toInt
  )

  def focus(): Unit = editor.focus()

  /** Scroll to a 1-origin line, select it, and focus the editor */
  def revealLine(line: Int): Unit = editor.revealLine(line)

  override def onMount(node: Any): Unit =
    editor.render()
    autoHeight.foreach((min, max) => editor.enableAutoHeight(min, max, lineNumbers))
    if readOnly then
      editor.setReadOnly()
      editor.enableWordWrap()
    editor.onMarkerClick { i =>
      shownMarkers.lift(i).filter(_.clickable).foreach(onMarkerClick)
    }
    subscriptions = Seq(
      language.run(l => editor.setLanguage(l)),
      // Under the System theme, also follow an OS switch while the page is open
      Rx.join(theme, CodeEditor.systemDark).run((t, _) => editor.setDarkMode(CodeEditor.isDark(t))),
      markers.run { ms =>
        shownMarkers = ms
        editor.setLineMarkers(
          js.Array(
            ms.map(m =>
              js.Dynamic
                .literal(line = m.line, kind = m.kind, message = m.message, clickable = m.clickable)
            )*
          )
        )
      },
      text.run { t =>
        if editor.getText() != t then
          editor.setText(t)
      },
      // Monaco has no change callback in our facade; poll the text while mounted
      Rx.intervalMillis(150)
        .map { _ =>
          val t = editor.getText()
          if !readOnly && t != text.get then
            text := t
        }
        .subscribe()
    )

  end onMount

  override def beforeUnmount: Unit =
    subscriptions.foreach(_.cancel)
    subscriptions = Nil
    editor.dispose()

  override def render: RxElement = div(
    cls -> (
      if autoHeight.isDefined then
        "pg-editor pg-editor--auto"
      else
        "pg-editor"
    ),
    id -> editorId
  )

end CodeEditor

object CodeEditor:
  private val darkQuery = dom.window.matchMedia("(prefers-color-scheme: dark)")

  /** Whether the OS asks for dark colors, updated when the user switches it */
  val systemDark: Rx[Boolean] =
    val v = Rx.variable(darkQuery.matches)
    darkQuery.addEventListener("change", (_: dom.Event) => v := darkQuery.matches)
    v

  /** Whether the page shows dark colors: a forced scheme, or the OS preference for System */
  def isDark(scheme: ColorScheme): Boolean =
    scheme match
      case ColorScheme.Dark =>
        true
      case ColorScheme.Light =>
        false
      case ColorScheme.System =>
        darkQuery.matches
