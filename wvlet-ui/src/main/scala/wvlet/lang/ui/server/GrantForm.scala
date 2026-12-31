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
import wvlet.lang.api.v1.access.AccessApi.AccessOverview
import wvlet.uni.dom.RxElement
import wvlet.uni.dom.all.{*, given}
import wvlet.uni.rx.Rx
import wvlet.uni.rx.RxVar
import wvlet.uni.ui.Button
import wvlet.uni.ui.ButtonSize
import wvlet.uni.ui.ButtonVariant

/**
  * The form that grants a privilege on `o`. Its fields stay mounted while they change, since a
  * replaced one would lose the focus; only what shows their values is rendered again
  */
class GrantForm(
    fields: GrantForm.Fields,
    o: AccessObject,
    ov: AccessOverview,
    busy: Rx[Boolean],
    submit: Either[String, String] => Unit,
    cancel: () => Unit
) extends RxElement:
  import GrantForm.*

  private val privileges = ReachMap.privilegesFor(o.kind)

  private def privilegeOf(chosen: String): String = Some(chosen)
    .filter(privileges.contains)
    .getOrElse(
      // The least privilege that applies, never ownership by default
      privileges.filterNot(_ == "ownership").headOption.getOrElse(privileges.head)
    )

  private def statement(privilege: String, kind: String, grantee: String) = GrantStatement.grant(
    privilegeOf(privilege),
    o,
    GranteeRef(kind, grantee)
  )

  private def choice(label: String, values: Seq[String], selected: String, field: RxVar[String]) =
    select(
      ariaLabel -> label,
      onchange  -> { (e: dom.Event) =>
        field := e.target.asInstanceOf[dom.html.Select].value
      },
      values.map(v => option(value -> v, isSelected -> (v == selected), v))
    )

  override def render: RxElement = div(
    cls -> "wv-grant",
    div(
      cls -> "wv-grant__line",
      span("Grant"),
      choice("Privilege", privileges, privilegeOf(fields.privilege.get), fields.privilege),
      span("to"),
      choice("Grantee kind", granteeKinds.map(_._1), fields.kind.get, fields.kind),
      input(
        tpe         -> "text",
        cls         -> "wv-grant__name",
        ariaLabel   -> "Grantee name",
        placeholder -> fields.kind.map(k => granteeKinds.toMap.getOrElse(k, "")),
        spellcheck  -> "false",
        value       -> fields.grantee.get,
        wvlet.uni.dom.HtmlTags.attr("list") -> "wv-grantees",
        oninput                             -> { (e: dom.Event) =>
          fields.grantee := e.target.asInstanceOf[dom.html.Input].value
        }
      ),
      fields
        .kind
        .map { k =>
          val names = ReachMap.grantees(ov).filter(_.kind == k).map(_.name)
          datalist(id -> "wv-grantees", names.map(n => option(value -> n)))
        }
    ),
    div(
      cls -> "wv-grant__line",
      code(
        cls -> "wv-grant__stmt",
        Rx.join(fields.privilege, fields.kind, fields.grantee)
          .map { (p, k, g) =>
            span(statement(p, k, g).orElse(statement(p, k, "…")).getOrElse(""))
          }
      ),
      div(cls -> "wv-grow"),
      Button("Cancel").withVariant(ButtonVariant.Ghost).withSize(ButtonSize.Small).onClick(cancel),
      busy.map { isBusy =>
        Button(
          if isBusy then
            "Granting…"
          else
            "Grant"
        ).withVariant(ButtonVariant.Primary)
          .withSize(ButtonSize.Small)
          .onClick(() =>
            submit(statement(fields.privilege.get, fields.kind.get, fields.grantee.get))
          )
      }
    )
  )

end GrantForm

object GrantForm:
  private val isSelected = wvlet.uni.dom.HtmlTags.attr("selected").boolean

  /** The kinds of grantees, each with an example */
  private val granteeKinds = Seq(
    "user"  -> "alice@example.com",
    "group" -> "analysts",
    "org"   -> "acme"
  )

  /** What the form holds, kept while switching objects */
  class Fields:
    val privilege: RxVar[String] = Rx.variable("read")
    val kind: RxVar[String]      = Rx.variable("group")
    val grantee: RxVar[String]   = Rx.variable("")

    def clear(): Unit =
      privilege := "read"
      kind      := "group"
      grantee   := ""

end GrantForm
