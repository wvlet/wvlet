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

import org.scalajs.dom
import wvlet.lang.api.v1.editor.EditorApi.CatalogListing
import wvlet.lang.api.v1.editor.EditorApi.CatalogRequest
import wvlet.lang.api.v1.editor.EditorApi.CatalogTable
import wvlet.uni.dom.RxElement
import wvlet.uni.dom.all.{*, given}
import wvlet.uni.rx.Rx
import wvlet.uni.rx.RxVar
import wvlet.uni.ui.ButtonVariant
import wvlet.uni.ui.IconButton
import wvlet.uni.ui.Select

/**
  * The tables of the notebook session's catalog, beside the Explore cells: pick a schema, filter by
  * name, unfold a table for its columns. Clicking a table shows its first rows above the cells;
  * **Insert** and clicking a column put the name into the cell typed in last.
  */
class CatalogBrowser(conn: ServerConnection, nb: Notebook) extends RxElement:
  private val listing: RxVar[Option[CatalogListing]] = Rx.variable(None)
  private val error: RxVar[Option[String]]           = Rx.variable(None)
  private val schema: RxVar[String]                  = Rx.variable("")
  private val filter: RxVar[String]                  = Rx.variable("")
  private val open: RxVar[Set[String]]               = Rx.variable(Set.empty)

  private def load(target: Option[String]): Unit = conn
    .rpc
    .EditorApi
    .listCatalog(CatalogRequest(Some(nb.sessionId), target))
    .map { l =>
      listing := Some(l)
      error   := l.error
      if schema.get != l.schema then
        schema := l.schema
    }
    .recover { case e: Throwable =>
      error := Some(conn.errorMessage(e))
    }
    .run()

  override def onMount(node: Any): Unit = load(None)

  private def qualified(l: CatalogListing, t: CatalogTable): String =
    if l.schema == l.currentSchema then
      t.name
    else
      s"${l.schema}.${t.name}"

  private def tableRow(l: CatalogListing, t: CatalogTable, unfolded: Boolean): RxElement = li(
    cls -> "wv-catalog__table",
    div(
      cls -> "wv-catalog__row",
      button(
        tpe       -> "button",
        cls       -> "wv-catalog__fold",
        ariaLabel ->
          s"${
              if unfolded then
                "Hide"
              else
                "Show"
            } the columns of ${t.name}",
        aria("expanded") -> unfolded.toString,
        onclick          -> { (_: dom.MouseEvent) =>
          open.update(s =>
            if s(t.name) then
              s - t.name
            else
              s + t.name
          )
        },
        if unfolded then
          "▾"
        else
          "▸"
      ),
      button(
        tpe       -> "button",
        cls       -> "wv-catalog__name",
        titleAttr -> s"Show the first rows of ${qualified(l, t)}",
        // Keep the focus in the editor being typed in
        onmousedown -> { (e: dom.MouseEvent) =>
          e.preventDefault()
        },
        onclick -> { (_: dom.MouseEvent) =>
          nb.previewTable(qualified(l, t))
        },
        t.name
      ),
      button(
        tpe       -> "button",
        cls       -> "wv-catalog__query",
        titleAttr -> s"Insert ${qualified(l, t)} into the cell typed in last",
        onclick   -> { (_: dom.MouseEvent) =>
          nb.insert(qualified(l, t))
        },
        "Insert"
      )
    ),
    if unfolded then
      ul(
        cls -> "wv-catalog__columns",
        t.columns
          .map(col =>
            li(
              button(
                tpe       -> "button",
                cls       -> "wv-catalog__column",
                titleAttr -> s"Insert ${col.name}",
                onclick   -> { (_: dom.MouseEvent) =>
                  nb.insert(col.name)
                },
                span(col.name),
                span(cls -> "wv-catalog__type", col.dataType)
              )
            )
          )
      )
    else
      span()
  )

  override def render: RxElement = aside(
    cls       -> "wv-catalog",
    ariaLabel -> "Catalog",
    listing.map {
      case None =>
        div(cls -> "wv-muted wv-catalog__head", "Loading the catalog…")
      case Some(l) =>
        div(
          cls -> "wv-catalog__head",
          div(
            cls -> "wv-catalog__title",
            span(cls -> "wv-eyebrow", "Catalog"),
            span(cls -> "wv-catalog__catalog", l.catalog),
            IconButton("Reload the catalog", span("↻"))
              .withVariant(ButtonVariant.Ghost)
              .onClick(() => load(Some(schema.get)))
          ),
          if l.schemas.size > 1 then
            Select(schema, options = l.schemas, optionLabel = (s: String) => s)
              .withLabel("Schema")
              .onChange(_ => load(Some(schema.get)))
          else
            span(cls -> "wv-tag", l.schema)
        )
    },
    input(
      tpe         -> "search",
      cls         -> "wv-catalog__filter",
      placeholder -> "Filter tables",
      ariaLabel   -> "Filter tables",
      spellcheck  -> "false",
      oninput     -> { (e: dom.Event) =>
        filter := e.target.asInstanceOf[dom.html.Input].value
      }
    ),
    error.map {
      case Some(e) =>
        div(cls -> "wv-error", role -> "alert", e)
      case None =>
        span()
    },
    Rx.join(listing, filter, open)
      .map { (lOpt, f, unfolded) =>
        lOpt match
          case None =>
            span()
          case Some(l) =>
            val needle = f.trim.toLowerCase
            val shown  = l.tables.filter(t => needle.isEmpty || t.name.toLowerCase.contains(needle))
            if l.tables.isEmpty then
              div(cls -> "wv-muted wv-catalog__empty", s"No tables in ${l.schema}.")
            else if shown.isEmpty then
              div(cls -> "wv-muted wv-catalog__empty", s"No table matches “${f.trim}”.")
            else
              div(
                ul(cls -> "wv-catalog__tables", shown.map(t => tableRow(l, t, unfolded(t.name)))),
                if l.truncated then
                  div(
                    cls -> "wv-muted wv-catalog__empty",
                    s"Showing the first ${l.tables.size} tables."
                  )
                else
                  span()
              )
      }
  )

end CatalogBrowser
