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

import wvlet.uni.test.UniTest

class LanguageSwitchTest extends UniTest:
  private val engine = PlaygroundEngine(0.001)

  private def cellsOf(texts: String*): Seq[Cell] = texts
    .zipWithIndex
    .map((t, i) => Cell(i, CellKind.Code, t))

  private def switch(cells: Seq[Cell], m: InputMode): Seq[String] =
    LanguageSwitch.switch(cells, m, engine).foreach((c, t) => c.text := t)
    cells.map(_.text.get)

  private val nearest =
    """from [['a', [1.0, 0.0]], ['b', [0.0, 1.0]]] as t(id, v)
                          |apply nearest(v, [1.0, 0.0], 1)""".stripMargin

  test("should keep a query that has no SQL") {
    val out = engine.run(nearest)
    out.error shouldBe None
    out.hasSQL shouldBe false
    out.sql shouldContain "Cannot generate DuckDB SQL"

    val cells = cellsOf(nearest)
    switch(cells, InputMode.SQL) shouldBe Seq(nearest)
    switch(cells, InputMode.Wvlet) shouldBe Seq(nearest)
  }

  test("should convert each query of a cell") {
    val cells = cellsOf("from nation\nlimit 1;\n\nfrom region\nlimit 2")
    val sql   = switch(cells, InputMode.SQL).head
    sql shouldContain "nation"
    sql shouldContain "region"
    // A run of the cell selects its last query
    val out = engine.run(sql, InputMode.SQL)
    out.error shouldBe None
    out.result.get.totalRows shouldBe 2
  }

  test("should keep a cell when one of its queries has no SQL") {
    val text = s"from nation;\n\n${nearest}"
    switch(cellsOf(text), InputMode.SQL) shouldBe Seq(text)
  }

  test("should bring the text of unedited cells back") {
    val texts = Seq(
      "-- how many\nval n = 3",
      "-- the first ones\nfrom nation\nlimit n\ntest _.size should be 3",
      "from region"
    )
    val cells = cellsOf(texts*)
    val sqls  = switch(cells, InputMode.SQL)
    sqls(1) shouldContain "select"
    cells(2).text := "select r_name from region"
    val back = switch(cells, InputMode.Wvlet)
    back.take(2) shouldBe texts.take(2)
    back(2) shouldContain "r_name"
    back(2) shouldNotContain "select r_name from"
  }

  test("should convert the SQL of a cell whose names are gone") {
    val cells = cellsOf("val n = 3", "from nation\nlimit n")
    switch(cells, InputMode.SQL)
    val rest = cells.drop(1)
    val back = switch(rest, InputMode.Wvlet).head
    back shouldContain "limit 3"
    engine.run(back).error shouldBe None
  }

  test("should run SQL that has no Wvlet form") {
    val sql = "select * from nation order by n_nationkey limit 5 offset 5"
    val out = engine.run(sql, InputMode.SQL)
    out.error shouldBe None
    out.result.get.totalRows shouldBe 5
    out.wvlet shouldContain "-- Cannot convert to Wvlet"
    // It stays as it is
    val cell = Cell(0, CellKind.Code, sql)
    switch(Seq(cell), InputMode.Wvlet) shouldBe Seq(sql)
  }

  test("should read the parameters of a link") {
    NotebookLink.parse("wvlet=from%20nation&new") shouldBe
      Some(Map("wvlet" -> "from nation", "new" -> ""))
    NotebookLink.parse("wvlet=a=b").get("wvlet") shouldBe "a=b"
    // Cut in the middle of an escape, and a % that isn't one
    NotebookLink.parse("wvlet=from%20nation%2") shouldBe None
    NotebookLink.parse("wvlet=like '10%'") shouldBe None
  }

end LanguageSwitchTest
