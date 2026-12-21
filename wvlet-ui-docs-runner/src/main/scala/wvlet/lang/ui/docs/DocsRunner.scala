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
package wvlet.lang.ui.docs

import org.scalajs.dom
import wvlet.lang.ui.playground.Check
import wvlet.lang.ui.playground.CodeEditor
import wvlet.lang.ui.playground.PlaygroundEngine
import wvlet.lang.ui.playground.PlaygroundUI
import wvlet.lang.ui.playground.RunOutput
import wvlet.uni.dom.DomRenderer
import wvlet.uni.rx.Rx

import scala.scalajs.js
import scala.scalajs.js.JSConverters.*
import scala.scalajs.js.annotation.JSExportTopLevel

/**
  * Runs the runnable examples of the docs site on the playground's engine, in the browser. The site
  * loads this module on a reader's first click of Run, so pages load without the engine.
  */
object DocsRunner:
  /** The rows a result shows under an example */
  val rowLimit: Int = 100

  private lazy val engine = PlaygroundEngine()

  /**
    * The error of a run: a compile or engine error, or the first failing `test` line. None when the
    * example ran and its tests passed
    */
  def errorOf(out: RunOutput): Option[String] = out
    .error
    .orElse {
      out
        .checks
        .find(_.isFailure)
        .map {
          case t: Check.Test =>
            s"Test failed at line ${t.line}: ${t.source}\n${t.message}"
          case d: Check.Debug =>
            s"debug at line ${d.line} failed: ${d.result.left.getOrElse("")}"
        }
    }
    .orElse {
      Option.when(out.missingFiles.nonEmpty)(
        s"The docs runner can't read ${out.missingFiles.mkString(", ")}. Open it in the Playground."
      )
    }

  /** Run the last statement of `query` and return the result for the site to render */
  def run(query: String, target: PlaygroundEngine): js.Object =
    val out = target.run(query, rowLimit = rowLimit)
    errorOf(out) match
      case Some(e) =>
        js.Dynamic.literal(error = e, elapsedMillis = out.elapsedMillis)
      case None =>
        val t = out.result.get
        js.Dynamic
          .literal(
            columns =
              t.columns
                .map(c =>
                  js.Dynamic.literal(name = c.name, typeName = c.typeName, numeric = c.isNumeric)
                )
                .toJSArray,
            rows = t.rows.map(_.map(_.orNull).toJSArray).toJSArray,
            totalRows = t.totalRows,
            elapsedMillis = out.elapsedMillis
          )

  /** The entry point the site calls: `(await import(url)).runWvlet(query)` */
  @JSExportTopLevel("runWvlet")
  def runWvlet(query: String): js.Object = run(query, engine)

  // Hovers and completions compile against the engine's tables, so the engine starts on the first
  // hover or completion, not on mount
  private lazy val editorLanguage = PlaygroundUI.wvletLanguage(engine)

  /**
    * Mount the playground's Wvlet editor into `element`: highlighting, hover, and completion, sized
    * to its text. The site calls it when a reader clicks into an example's code.
    *
    * @param options
    *   `{onChange(text), onRun(), minHeight, maxHeight}`: onChange gets each edit, onRun is called
    *   on Cmd/Ctrl+Enter, and the heights (pixels) bound the editor's size
    * @return
    *   `{focus(offset), unmount()}`: focus puts the caret at a 0-origin offset of the text
    */
  @JSExportTopLevel("mountEditor")
  def mountEditor(element: dom.HTMLElement, text: String, options: js.Dynamic): js.Object =
    def callback(name: String): Option[js.Dynamic] = options
      .selectDynamic(name)
      .asInstanceOf[js.UndefOr[js.Dynamic]]
      .toOption
      .filter(f => js.typeOf(f) == "function")
    def height(name: String, default: Int): Int =
      options.selectDynamic(name).asInstanceOf[js.UndefOr[Double]].toOption.fold(default)(_.toInt)
    val onChange = callback("onChange")
    val onRun    = callback("onRun")

    CodeEditor.wvlet = editorLanguage
    val content = Rx.variable(text)
    val editor  = CodeEditor(
      content,
      Rx.const("wvlet"),
      onAction = {
        case "run-query" =>
          onRun.foreach(_.apply())
        case _ =>
      },
      autoHeight = Some((height("minHeight", 40), height("maxHeight", 100000)))
    )
    var last    = text
    val changes = content.run { t =>
      if t != last then
        last = t
        onChange.foreach(_.apply(t))
    }
    val rendered = DomRenderer.renderTo(element, editor)
    js.Dynamic
      .literal(
        focus = { (offset: js.UndefOr[Int]) =>
          // The editor's textarea holds the caret; uni's focus() waits for its own onMount
          Option(element.querySelector("textarea"))
            .map(_.asInstanceOf[dom.HTMLTextAreaElement])
            .foreach { input =>
              val at = math.max(0, math.min(offset.getOrElse(0), input.value.length))
              input.focus()
              input.setSelectionRange(at, at)
            }
        }: js.Function1[js.UndefOr[Int], Unit],
        unmount = { () =>
          changes.cancel
          rendered.cancel
          element.replaceChildren()
        }: js.Function0[Unit]
      )

  end mountEditor

end DocsRunner
