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

import wvlet.lang.api.LinePosition
import wvlet.lang.api.v1.query.QuerySelection
import wvlet.uni.test.UniTest

/** The notebook's text form, its markdown, and running a cell with the cells above it */
class NotebookTest extends UniTest:
  import CellKind.*

  test("should read a plain example as a text cell and a query cell") {
    val cells = NotebookText.parse("-- Read a table\n-- A query starts with `from`.\nfrom nation\n")
    cells shouldBe
      Seq(
        CellSource(Markdown, "## Read a table\n\nA query starts with `from`."),
        CellSource(Code, "from nation")
      )
  }

  test("should keep a notebook of one query cell as plain text") {
    val l = NotebookText.render(Seq(CellSource(Code, "from nation")))
    l.text shouldBe "from nation"
    l.startLines shouldBe IndexedSeq(1)
  }

  test("should round-trip cells through the marker format with their start lines") {
    val cells = Seq(
      CellSource(Markdown, "## Title\n\nSome `code`"),
      CellSource(Code, "val x = 1"),
      CellSource(Code, "from nation\nlimit 1")
    )
    val l = NotebookText.render(cells)
    l.text shouldContain "-- %% [markdown]\n-- ## Title\n--\n-- Some `code`"
    l.startLines shouldBe IndexedSeq(2, 6, 8)
    l.text.split("\n")(7) shouldBe "from nation"
    NotebookText.parse(l.text) shouldBe cells
  }

  test("should keep a text line that looks like a marker in its cell") {
    val cells = Seq(CellSource(Markdown, "a\n%% b\n%% [markdown]"), CellSource(Code, "from nation"))
    val text  = NotebookText.render(cells).text
    val read  = NotebookText.parse(text)
    read shouldBe
      Seq(CellSource(Markdown, "a\n %% b\n %% [markdown]"), CellSource(Code, "from nation"))
    NotebookText.render(read).text shouldBe text
  }

  test("should quote only the copied values that would break the rows") {
    val columns = List("s", "t").map(ResultColumn(_, "string"))
    ResultPanel.toTsv(
      ResultTable(
        columns,
        IndexedSeq(
          IndexedSeq(Some("a\tb"), Some("5\" pipe")),
          IndexedSeq(Some("x\ny"), None),
          IndexedSeq(Some("\"q\" z"), Some("plain"))
        ),
        3
      )
    ) shouldBe "s\tt\n\"a\tb\"\t5\" pipe\n\"x\ny\"\t\n\"\"\"q\"\" z\"\tplain"
  }

  test("should keep a commented query cell a query cell through its text") {
    val cells = Seq(CellSource(Code, "-- my note\nfrom nation"))
    NotebookText.parse(NotebookText.render(cells).text) shouldBe cells
  }

  test("should put top-level clauses of a one-line example on their own lines") {
    NotebookText.formatQuery("from [[1], [2]] as t(x) agg x.sum") shouldBe
      "from [[1], [2]] as t(x)\nagg x.sum"
    // Clauses inside parentheses and strings stay
    NotebookText.formatQuery("select x.lag over (order by x) as ' select '") shouldBe
      "select x.lag over (order by x) as ' select '"
  }

  test("should parse markdown blocks and inline spans") {
    wvlet
      .lang
      .ui
      .playground
      .Markdown
      .parse("## Title `x`\n\nOne\ntwo [link](#a=b)\n\n- a\n- **b**") shouldBe
      Seq(
        MdBlock.Heading(2, Seq(MdInline.Text("Title "), MdInline.Code("x"))),
        MdBlock.Paragraph(Seq(MdInline.Text("One two "), MdInline.Link("link", "#a=b"))),
        MdBlock.Bullets(Seq(Seq(MdInline.Text("a")), Seq(MdInline.Bold("b"))))
      )
  }

  test("should color the function, types, and literals of a signature") {
    val ts = wvlet.lang.ui.playground.Markdown.tokens("string.substring(start: int): string")
    ts.filter(_.kind == "fn").map(_.text) shouldBe Seq("substring")
    ts.filter(_.kind == "type").map(_.text) shouldBe Seq("string", "int", "string")
    wvlet.lang.ui.playground.Markdown.tokens("'Wvlet'.upper").map(_.kind) shouldBe
      Seq("string", "punct", "fn")
  }

  private val engine = PlaygroundEngine(0.001)

  test("should run a cell with the definitions of the cells above it") {
    val cells = Seq(
      CellSource(Markdown, "## Vals"),
      CellSource(Code, "val n = 3"),
      CellSource(Code, "from nation\nlimit n")
    )
    val l   = NotebookText.render(cells)
    val out = engine.run(l.text, position = LinePosition(l.startLines(2) + 1, 1))
    out.error shouldBe None
    out.result.get.totalRows shouldBe 3
  }

  private def code(texts: String*): Seq[CellSource] = texts.map(CellSource(CellKind.Code, _))

  // Runs the last cell, as the playground does, with the cursor on a line of it or at its end
  private def runLast(
      cells: Seq[CellSource],
      line: Option[Int] = None,
      selection: QuerySelection = QuerySelection.Single,
      column: Int = 1
  ): RunOutput =
    val (text, above) = NotebookText.upToCell(cells, cells.size - 1)
    engine.run(
      text,
      position = LinePosition(above + line.getOrElse(cells.last.lastLine), column),
      selection = selection,
      firstLine = above + 1
    )

  test("should run only the statements of a cell that ends in a comment") {
    Seq("val x = 1\n-- note", "-- TODO").foreach { t =>
      val out = runLast(code("from nation", t))
      out.error shouldBe None
      out.result.get.columns shouldBe Nil
      out.sql shouldNotContain "nation"
    }
    val out = runLast(code("from nation", "from region\n-- where r_regionkey = 1"))
    out.result.get.totalRows shouldBe 5
    out.sql shouldNotContain "nation"
    out.statementLine shouldBe Some(4)
  }

  test("should run the nearest statement of a cell for a position on a comment or a blank line") {
    val cells           = code("from nation", "-- the regions\nfrom region\n\nfrom orders\nlimit 3")
    def rows(line: Int) = runLast(cells, Some(line)).result.get.totalRows
    rows(1) shouldBe 5
    rows(3) shouldBe 3
    rows(5) shouldBe 3
    // The lines of the query above its save
    val save = code("from nation", "from region\nsave to r\n\nfrom orders\nlimit 3")
    runLast(save, Some(1)).sql shouldContain "region"
  }

  test("should describe the statement above a comment, and nothing but the cell for a val") {
    val query = runLast(
      code("from nation", "from region\n-- note"),
      selection = QuerySelection.Describe
    )
    query.error shouldBe None
    query.result.get.rows.flatten.flatten shouldContain "r_name"
    val definition = runLast(code("from nation", "val x = 1"), selection = QuerySelection.Describe)
    definition.error shouldBe None
    definition.result.get.columns shouldBe Nil
  }

  test("should describe the query at the cursor, also in a save") {
    def columns(cell: String, line: Int, column: Int = 1): Seq[String] =
      val out = runLast(code("from nation", cell), Some(line), QuerySelection.Describe, column)
      out.error shouldBe None
      out.result.get.rows.flatMap(_.head)
    val save = "from region\nselect r_name\nsave to r"
    // On the name of the table
    columns(save, 1, column = 7) shouldContain "r_comment"
    columns(save, 1) shouldBe Seq("r_name")
    columns(save, 2) shouldBe Seq("r_name")
    columns(save, 3) shouldBe Seq("r_name")
    // From a comment, the whole query
    columns("-- names\nfrom region\nselect r_name", 1) shouldBe Seq("r_name")
  }

  test("should convert a cell to SQL below a cell that doesn't compile") {
    val cells = code("from nation where", "from region", "from no_such_table")
    engine.sqlOf(cells, 1).get shouldContain "region"
    engine.sqlOf(cells, 2) shouldBe None
  }

  test("should not run the tests of the cells above") {
    val cells = code("from nation\ntest _.size should be 1", "from region\ntest _.size should be 5")
    runLast(cells).checks.size shouldBe 1
    // Nor their debug blocks, whose rows nobody would see
    runLast(code("from nation\ndebug {\n  limit 1\n}", "from region")).checks shouldBe Nil
  }

  test("should convert the cells that read names of the cells above to SQL that runs") {
    Seq("01_tutorial/02_inline_data.wv", "01_tutorial/09_composing_queries.wv").foreach { path =>
      val cells = NotebookText.parse(Examples.find(path).get.text)
      cells
        .zipWithIndex
        .filter(_._1.kind == CellKind.Code)
        .foreach { (c, i) =>
          val sql = engine.sqlOf(cells, i)
          debug(s"${path} cell ${i}: ${sql}")
          // A cell of definitions has no SQL
          if ExampleCell
              .of(Examples.find(path).get)
              .exists(e => e.cellText == c.text && e.run(engine).result.exists(_.columns.nonEmpty))
          then
            val out = engine.run(sql.get, InputMode.SQL)
            out.error shouldBe None
            out.result.get.columns.nonEmpty shouldBe true
        }
    }
  }

end NotebookTest
