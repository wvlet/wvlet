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

import wvlet.lang.ui.playground.Check
import wvlet.lang.ui.playground.PlaygroundEngine
import wvlet.lang.ui.playground.RunOutput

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

end DocsRunner
