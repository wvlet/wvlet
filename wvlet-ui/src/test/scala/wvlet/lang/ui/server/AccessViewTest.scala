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
import wvlet.lang.api.v1.access.AccessApi.GrantInfo
import wvlet.lang.api.v1.access.AccessApi.WhoAmI
import wvlet.uni.dom.DomRenderer
import wvlet.uni.test.UniTest

class AccessViewTest extends UniTest:
  private val orders = AccessObject("table", List("wvlet", "sales", "orders"))

  /** The page of a server admin with `orders` selected */
  private def withView(body: (AccessState, dom.Element) => Unit): Unit =
    val conn            = ServerConnection()
    val state           = AccessState(conn)
    val (node, unmount) = DomRenderer.renderToNode("access-view", AccessView(conn, state, None))
    try
      conn.identity  := Some(WhoAmI("root", serverAdmin = true, accessControlled = true))
      state.overview := Some(AccessOverview(scope = "server"))
      state.selected := Some(orders)
      body(state, node.asInstanceOf[dom.Element])
    finally
      unmount.cancel
      node.parentNode.removeChild(node)

  test("should ask again before a revoke on another object") {
    withView { (state, page) =>
      def grant(table: String) = GrantInfo("read", "table", table, "group", "analysts")
      state.overview :=
        Some(
          AccessOverview(
            scope = "server",
            grants = List(grant("wvlet.sales.orders"), grant("wvlet.sales.items"))
          )
        )
      page.querySelector(".wv-chip__remove").asInstanceOf[dom.html.Button].click()
      page.querySelector(".wv-confirm").textContent shouldContain
        "Revoke read on table wvlet.sales.orders from group analysts?"
      state.selected := Some(AccessObject("table", List("wvlet", "sales", "items")))
      page.querySelector(".wv-confirm") shouldBe null
    }
  }

  test("should keep the focus in the grant form while someone types") {
    withView { (state, page) =>
      page
        .querySelectorAll("button")
        .find(_.textContent == "Grant…")
        .get
        .asInstanceOf[dom.html.Button]
        .click()

      def nameBox = page.querySelector(".wv-grant__name").asInstanceOf[dom.html.Input]
      val box     = nameBox
      box.focus()
      for text <- Seq("a", "al", "ali") do
        box.value = text
        box.dispatchEvent(
          dom.Event(
            "input",
            new dom.EventInit:
              bubbles = true
          )
        )
        // A reply of the server that arrives in between
        state.objectEvents := Nil
        (dom.document.activeElement eq nameBox) shouldBe true
        nameBox.value shouldBe text
      page.querySelector(".wv-grant__stmt").textContent shouldContain "to group 'ali'"
    }
  }

  test("should say which lists of the tree are cut") {
    withView { (state, page) =>
      page.textContent.contains("Only the first") shouldBe false
      state.cut := Set(None)
      page.textContent shouldContain "Only the first 10,000 of the catalogs are listed"
    }
  }

  test("should ask for more rows than a preview has when listing objects") {
    StatementRunner.request("show catalogs", "s", Some(AccessState.MaxListed)).maxRows shouldBe
      Some(10000)
  }

end AccessViewTest
