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

import wvlet.lang.compiler.lsp.StdLibEntry
import wvlet.lang.compiler.lsp.StdLibReferenceSection
import wvlet.uni.dom.RxElement
import wvlet.uni.dom.all.{*, given}

/** A cell of a function category page: its header, or a function with its examples and results */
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
    div(cls -> "pg-fn-entry__detail", Markdown.render(FunctionPage.detailText(e))),
    if e.examples.isEmpty then
      Seq(example(FunctionExample(e, 0), span(cls -> "pg-cell__hint", "No example yet")))
    else
      e.examples
        .zipWithIndex
        .map((x, i) =>
          example(
            FunctionExample(e, i),
            div(
              cls -> "pg-fn-example__text pg-md",
              div(cls -> "pg-fn-example__query", Markdown.render(s"`${x}`")),
              div(
                cls -> "pg-fn-example__result",
                pages
                  .result(x)
                  .map {
                    case None =>
                      span(cls -> "pg-fn-example__arrow", "→ …")
                    case Some(Right(v)) =>
                      span(span(cls -> "pg-fn-example__arrow", "→ "), v.replace("\n", "\\n"))
                    case Some(Left(err)) =>
                      span(cls -> "pg-fn-example__error", titleAttr -> err, "→ error")
                  }
              )
            )
          )
        )
  )

  private def example(x: FunctionExample, content: RxElement): RxElement = div(
    cls -> "pg-fn-example",
    button(
      tpe       -> "button",
      cls       -> "pg-cell-btn pg-fn-example__try",
      titleAttr -> "Open as a query cell here",
      onclick   -> { () =>
        pages.tryExample(x)
      },
      "Try"
    ),
    content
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
    ),
    // The page's own cells have no delete button, so a jump always has its target
    div(cls -> "pg-cell__toolbar", NotebookView.addButtons(state, Some(c)))
  )

end FunctionCellView
