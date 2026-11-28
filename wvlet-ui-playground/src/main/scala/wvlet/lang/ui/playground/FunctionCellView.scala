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

import org.scalajs.dom
import wvlet.lang.compiler.lsp.StdLibEntry
import wvlet.lang.compiler.lsp.StdLibReferenceSection
import wvlet.uni.dom.RxElement
import wvlet.uni.dom.all.{*, given}
import wvlet.uni.rx.Rx

import scala.scalajs.js

/** A cell of a function category page: its header, or or a function */
class FunctionCellView(state: PlaygroundState, c: Cell, doc: FunctionDoc) extends RxElement:
  private val pages = state.functionPages

  private def header(s: StdLibReferenceSection): RxElement = div(
    cls -> "pg-cell__md pg-md",
    h2(s"${s.category.title} functions"),
    p(s.category.intro),
    div(
      cls -> "pg-docs__chips",
      s.entries
        .map { e =>
          button(
            tpe       -> "button",
            cls       -> "pg-docs__chip",
            titleAttr -> e.description,
            onclick   -> { () =>
              pages.openFunction(e)
            },
            span(cls -> "pg-fn-name", e.name),
            span(cls -> "pg-fn-args", e.label.drop(e.name.length))
          )
        }
    )
  )

  private def entry(e: StdLibEntry): RxElement = div(
    cls              -> "pg-cell__md pg-fn-entry",
    data("function") -> e.key,
    Markdown.render(FunctionPage.entryText(e)),
    div(cls -> "pg-fn-entry__detail", Markdown.render(FunctionPage.detailText(e)))
  )

  override def render: RxElement = div(
    cls -> "pg-cell pg-cell--text",
    div(cls -> "pg-cell__gutter"),
    div(
      cls -> "pg-cell__body",
      doc match
        case FunctionDoc.Header(s) =>
          header(s)
        case FunctionDoc.Entry(e) =>
          entry(e)
        case _: FunctionDoc.Example =>
          span()
    ),
    // The page's own cells have no delete button, so a jump always has its target
    div(cls -> "pg-cell__toolbar", NotebookView.addButtons(state, Some(c)))
  )

end FunctionCellView

/** The result of an example in one line, until the reader runs the example's cell */
class ExampleResult(state: PlaygroundState, x: FunctionExample) extends RxElement:
  override def render: RxElement =
    if x.isStarter then
      span()
    else
      div(
        cls -> "pg-fn-result",
        state
          .functionPages
          .result(x.entry.examples(x.index))
          .map {
            case None =>
              span(cls -> "pg-fn-result__arrow", "→ …")
            case Some(Right(v)) =>
              span(span(cls -> "pg-fn-result__arrow", "→ "), v.replace("\n", "\\n"))
            case Some(Left(err)) =>
              span(cls -> "pg-fn-result__error", titleAttr -> err, "→ error")
          }
      )

/**
  * An element built when it comes near the visible part of the page, so a page of many editors
  * opens fast. Until then, `placeholder` holds its place.
  */
class WhenNear(placeholder: RxElement, content: RxElement) extends RxElement:
  private val isNear                 = Rx.variable(false)
  private var disconnect: () => Unit = () => ()

  override def onMount(node: Any): Unit =
    if !isNear.get then
      node match
        case e: dom.Element =>
          val callback: js.Function1[js.Array[js.Dynamic], Unit] =
            entries =>
              if entries.exists(_.isIntersecting.asInstanceOf[Boolean]) then
                disconnect()
                isNear := true
          val observer =
            js.Dynamic
              .newInstance(js.Dynamic.global.IntersectionObserver)(
                callback,
                js.Dynamic.literal(rootMargin = "300px")
              )
          disconnect = () => observer.disconnect()
          observer.observe(e)
        case _ =>
          isNear := true

  override def beforeUnmount: Unit = disconnect()

  override def render: RxElement = div(
    isNear.map { near =>
      if near then
        content
      else
        placeholder
    }
  )

end WhenNear
