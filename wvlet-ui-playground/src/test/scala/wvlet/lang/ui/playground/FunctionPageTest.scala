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

  private def page: IndexedSeq[Cell] =
    FunctionPage
      .docs(text)
      .zipWithIndex
      .map { (d, i) =>
        d match
          case FunctionDoc.Example(x) =>
            Cell(i, CellKind.Code, x.query, doc = Some(d))
          case _ =>
            Cell(i, CellKind.Markdown, "", doc = Some(d))
      }
      .toIndexedSeq

  private def example(cells: Seq[Cell], name: String): Cell =
    cells.find(_.example.exists(_.entry.name == name)).get

  test("should open the function list from a link that names no function or category") {
    val first = StdLibReference.sections.head
    FunctionPage.fromLink(Some(""), None) shouldBe Some(Left(first))
    FunctionPage.fromLink(None, Some("")) shouldBe Some(Left(first))
    FunctionPage.fromLink(Some("no_such_function"), None) shouldBe Some(Left(first))
    FunctionPage.fromLink(None, Some("text")) shouldBe Some(Left(text))
    FunctionPage.fromLink(Some(entry("upper").key), None) shouldBe Some(Right(entry("upper")))
    FunctionPage.fromLink(None, None) shouldBe None
  }

  test("should list every function once, below the header of its category") {
    val docs = StdLibReference.sections.flatMap(FunctionPage.docs)
    docs.count(_.isInstanceOf[FunctionDoc.Header]) shouldBe StdLibReference.sections.size
    docs.collect { case FunctionDoc.Entry(e) =>
      e.key
    } shouldBe StdLibReference.entries.map(_.key)
    FunctionPage.find("no-such-category") shouldBe None
  }

  test("should describe a function with its signature and the examples that call it") {
    FunctionPage.headingRest(entry("lower")) shouldBe ": string"
    FunctionPage.detailText(entry("lower")) shouldContain "On string"
    FunctionPage.headingRest(entry("concat")) shouldBe "(other: string): string"
    FunctionPage.headingRest(entry("row_number")) shouldBe ": long"
    // T stands for the types listed in the details
    FunctionPage.headingRest(entry("abs")) shouldBe ": T"
    FunctionPage.detailText(entry("abs")) shouldContain "On T: "
    FunctionPage.detailText(entry("lower")) shouldContain "(#example=01_tutorial/11_functions.wv)"
  }

  test("should start every heading with the function's name") {
    val wrong = StdLibReference
      .entries
      .filterNot { e =>
        val receiver = e.signature.stripSuffix(s"${e.name}${FunctionPage.headingRest(e)}")
        receiver.isEmpty || (receiver != e.signature && receiver.endsWith("."))
      }
    wrong.map(_.signature) shouldBe Nil
  }

  test("should compute a result for every example") {
    val runner = StdLibExamples()
    val failed = StdLibReference.entries.flatMap(_.examples).filter(runner.run(_).isLeft)
    failed shouldBe Nil
  }

  test("should open an example as a formatted query, or a starter without one") {
    FunctionExample(entry("upper"), 0).query shouldBe "select 'tokyo'.upper"
    val none = StdLibReference.entries.find(_.examples.isEmpty).get
    val x    = FunctionExample(none, 0)
    x.isStarter shouldBe true
    x.query shouldContain none.name
  }

  test("should have a query cell for every example") {
    val examples = StdLibReference
      .sections
      .flatMap(FunctionPage.docs)
      .collect { case FunctionDoc.Example(x) =>
        x
      }
    examples.filterNot(_.isStarter).map(x => x.entry.examples(x.index)) shouldBe
      StdLibReference.entries.flatMap(_.examples)
    examples.filter(_.isStarter).map(_.entry) shouldBe
      StdLibReference.entries.filter(_.examples.isEmpty)
  }

  test("should know how many rows an example returns before it runs") {
    val engine = PlaygroundEngine(0.001)
    val wrong  = StdLibReference
      .entries
      .flatMap(FunctionPage.examplesOf)
      // How many groups there are isn't known
      .filterNot(x => x.isStarter || x.query.contains("group by"))
      .filter { x =>
        val out = engine.run(x.query, InputMode.Wvlet, SqlDialect.DuckDB)
        out.hasError || !out.result.exists(_.rows.size == x.expectedRows)
      }
    wrong.map(x => x.query) shouldBe Nil
  }

  test("should share only the added and the changed cells") {
    val cells = page
    FunctionPage.sharedCells(text, cells) shouldBe None
    example(cells, "upper").text := "select 'a'.upper"
    val shared = FunctionPage.sharedCells(text, cells).get
    shared.size shouldBe 2
    shared.head.text shouldContain "(#functions=text)"
    shared.last.text shouldBe "select 'a'.upper"
  }

  test("should compile an unchanged example alone, and other cells without it") {
    val cells = page
    val i     = cells.indexOf(example(cells, "upper"))
    val last  = cells.indexOf(example(cells, "lower"))
    cells(i).text := "val k = 1\nselect k"
    // The unchanged `lower` doesn't see the changed `upper` above it
    FunctionPage.compiledWith(cells, last).take(last).exists(_.kind == CellKind.Code) shouldBe false
    // Once changed, it sees that cell only, at the same line
    cells(last).text := "select k + 1"
    val srcs = FunctionPage.compiledWith(cells, last)
    srcs.take(last).filter(_.kind == CellKind.Code).map(_.text) shouldBe Seq("val k = 1\nselect k")
    NotebookText.upToCell(srcs, last)._2 shouldBe
      NotebookText.upToCell(cells.map(_.source), last)._2
  }

end FunctionPageTest
