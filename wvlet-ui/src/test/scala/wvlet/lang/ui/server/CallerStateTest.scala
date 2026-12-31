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
import wvlet.uni.dom.DomRenderer
import wvlet.uni.rx.Rx
import wvlet.uni.test.UniTest

import scala.concurrent.Future
import scala.concurrent.Promise
import scala.scalajs.concurrent.JSExecutionContext.Implicits.queue
import scala.scalajs.js

/** What the page keeps when another caller signs in, or when another tab changes the notebook */
class CallerStateTest extends UniTest:

  private def after(millis: Int): Future[Unit] =
    val p = Promise[Unit]()
    js.timers.setTimeout(millis)(p.success(()))
    p.future

  /** Runs `body` with a server that answers every call with `status` and `json` after 100 ms */
  private def withServer[A](json: String)(body: => Future[A]): Future[A] =
    val window   = js.Dynamic.global.window
    val original = window.fetch
    val fake: js.Function2[js.Any, dom.RequestInit, js.Promise[dom.Response]] =
      (_, _) =>
        js.Promise[dom.Response] { (resolve, _) =>
          js.timers
            .setTimeout(100) {
              resolve(
                dom.Response(
                  json,
                  new dom.ResponseInit:
                    status = 200
                    headers = js.Dictionary("Content-Type" -> "application/json")
                )
              )
            }
        }
    window.fetch = fake
    body.andThen { case _ =>
      window.fetch = original
      dom.window.localStorage.removeItem(Notebook.StorageKey)
    }

  test("should drop the results of the last caller, and keep the text of the cells") {
    withServer("{}") {
      val conn = ServerConnection()
      val nb   = Notebook(conn)
      nb.add(CellKind.Query, "from orders")
      val cell = nb.cells.get.last
      cell.run := Some(EditorRun("cell", Some("q1")))
      val editor = EditorState(ConsoleState(conn))
      editor.run := Some(EditorRun("all", Some("q1")))
      nb.clearRuns()
      editor.clearRun()
      nb.cells.get.map(_.run.get).flatten shouldBe Nil
      nb.cells.get.last.text.get shouldBe "from orders"
      editor.run.get shouldBe None
      after(0)
    }
  }

  test("should drop an answer that arrives after another caller has signed in") {
    withServer("{}") {
      val conn                             = ServerConnection()
      var n                                = 0
      def call(answer: Future[Unit]): Unit = conn
        .forCaller(Rx.future(answer))
        .map(_ => n += 1)
        .recover { case _: Throwable =>
          n += 10
        }
        .run()
      def calls(): Unit =
        call(after(50))
        call(after(50).map(_ => throw IllegalStateException("refused")))

      calls()
      after(100)
        .flatMap { _ =>
          n shouldBe 11
          calls()
          conn.setToken("another")
          after(100)
        }
        .map { _ =>
          conn.signOut()
          n shouldBe 11
        }
    }
  }

  test("should clear the page's state when another caller signs in") {
    withServer("{}") {
      val conn            = ServerConnection()
      val ui              = ServerUI(conn)
      val (node, unmount) = DomRenderer.renderToNode("caller-state", ui)
      val cell            = ui.notebook.cells.get.head
      cell.run         := Some(EditorRun("cell", Some("q1")))
      ui.state.checked := Set("q1")
      ui.state.text    := "orders"
      conn.setToken("another")
      after(20)
        .map { _ =>
          cell.run.get shouldBe None
          ui.state.checked.get shouldBe Set.empty
          ui.state.text.get shouldBe ""
        }
        .andThen { case _ =>
          conn.signOut()
          unmount.cancel
          node.parentNode.removeChild(node)
        }
    }
  }

  test("should keep the cells that another tab adds") {
    withServer("{}") {
      val conn = ServerConnection()
      dom.window.localStorage.removeItem(Notebook.StorageKey)
      val a = Notebook(conn)
      val b = Notebook(conn)
      a.add(CellKind.Query, "from added_in_a")
      val shared = b.cells.get.last
      shared.run := Some(EditorRun("cell", Some("q1")))
      // A browser tells only the other tabs, and b stands for one
      b.readOtherTab(
        dom.StorageEvent(
          "storage",
          new dom.StorageEventInit:
            key = Notebook.StorageKey
            newValue = dom.window.localStorage.getItem(Notebook.StorageKey)
        )
      )
      // A cell with the same text keeps its run
      b.cells.get.find(_.id == shared.id).flatMap(_.run.get.flatMap(_.queryId)) shouldBe Some("q1")
      b.add(CellKind.Query, "from added_in_b")
      Notebook(conn).cells.get.map(_.text.get).takeRight(2) shouldBe
        Seq("from added_in_a", "from added_in_b")
      after(0)
    }
  }

end CallerStateTest
