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

import wvlet.uni.rx.Rx
import wvlet.uni.test.UniTest

import scala.scalajs.js

/** What the right panel and the status bar show as the focus moves */
class PlaygroundStateTest extends UniTest:

  // The tests run in Node.js: this window has what the state needs of a browser
  private def open[A](text: String)(body: PlaygroundState => A): A =
    val global                                        = js.Dynamic.global.globalThis
    val nothing: js.Function2[js.Any, js.Any, js.Any] = (_, _) => null
    global.window = js
      .Dynamic
      .literal(
        localStorage = js
          .Dynamic
          .literal(getItem = nothing, setItem = nothing, removeItem = nothing),
        addEventListener = nothing,
        innerWidth = 1200
      )
    try
      val s = PlaygroundState()
      s.scaleFactor := 0.001
      s.openText(text, InputMode.Wvlet)
      body(s)
    finally
      js.special.delete(global, "window")

  test("should show nothing for a cell that never ran") {
    open("-- %%\nfrom nation limit 2\n-- %%\n") { s =>
      s.focus(s.cells.get.head)
      s.output.get.sql shouldContain "nation"
      s.focus(s.cells.get.last)
      s.output.get.sql shouldBe ""
      s.status.get shouldBe ""
    }
  }

  test("should keep the last SQL of a cell while it has errors, but not of another cell") {
    open("-- %%\nfrom nation limit 2\n-- %%\nfrom nation where") { s =>
      val sql = Rx.variable("")
      s.followOutput(sql, "")(_.sql)
      val cells = s.cells.get
      s.focus(cells(0))
      sql.get shouldContain "nation"
      s.focus(cells(1))
      s.output.get.hasError shouldBe true
      sql.get shouldBe ""
      s.focus(cells(0))
      cells(0).text := "from nation limit"
      s.runCell(cells(0))
      s.output.get.hasError shouldBe true
      sql.get shouldContain "nation"
    }
  }

  test("should leave no example selected after opening a text") {
    open("from nation limit 1") { s =>
      s.selectedExample := Some("01_tutorial/03_columns.wv")
      s.openText("from region", InputMode.Wvlet)
      s.selectedExample.get shouldBe None
    }
  }

end PlaygroundStateTest
