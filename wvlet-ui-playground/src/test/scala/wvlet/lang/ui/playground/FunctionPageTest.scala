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
import wvlet.lang.compiler.lsp.StdLibReference
import wvlet.lang.engine.StdLibExamples
import wvlet.uni.test.UniTest

/** The function category pages: their cells, the entry text, the tried examples, and share links */
class FunctionPageTest extends UniTest:
  private def entry(name: String): StdLibEntry = StdLibReference.entries.find(_.name == name).get

  private val text = FunctionPage.find("text").get

  private def page: Seq[Cell] = FunctionPage
    .docs(text)
    .zipWithIndex
    .map((d, i) => Cell(i, CellKind.Markdown, "", doc = Some(d)))

  private def tried(x: FunctionExample): Cell =
    val c = Cell(100, CellKind.Code, "")
    c.tries = Some(x)
    c.text := x.query
    c

  test("should list every function once, below the header of its category") {
    val docs = StdLibReference.sections.flatMap(FunctionPage.docs)
    docs.count(_.isInstanceOf[FunctionDoc.Header]) shouldBe StdLibReference.sections.size
    docs.collect { case FunctionDoc.Entry(e) =>
      e.key
    } shouldBe StdLibReference.entries.map(_.key)
    FunctionPage.find("no-such-category") shouldBe None
  }

  test("should describe a function with its signature and the examples that call it") {
    FunctionPage.entryText(entry("lower")) shouldContain "string.lower: string"
    FunctionPage.detailText(entry("lower")) shouldContain "(#example=01_tutorial/11_functions.wv)"
  }

  test("should compute a result for every example") {
    val runner = StdLibExamples()
    val failed = StdLibReference.entries.flatMap(_.examples).filter(runner.run(_).isLeft)
    failed shouldBe Nil
  }

  test("should open an example as a formatted query, or a starter without one") {
    FunctionExample(entry("upper"), 0).query shouldBe "select 'Wvlet'.upper"
    val none = StdLibReference.entries.find(_.examples.isEmpty).get
    val x    = FunctionExample(none, 0)
    x.isStarter shouldBe true
    x.query shouldContain none.name
  }

  test("should share only the added cells, once one of them is edited") {
    val c     = tried(FunctionExample(entry("upper"), 0))
    val cells = page :+ c
    FunctionPage.sharedCells(text, page) shouldBe None
    FunctionPage.sharedCells(text, cells) shouldBe None
    c.text := "select 'a'.upper"
    val shared = FunctionPage.sharedCells(text, cells).get
    shared.size shouldBe 2
    shared.head.text shouldContain "(#functions=text)"
    shared.last.text shouldBe "select 'a'.upper"
  }

end FunctionPageTest
