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

/** The example library: tutorial pages, their titles, and links to removed examples */
class ExamplesTest extends UniTest:

  test("should read a page's title and description from its first text cell") {
    val e = Examples.parse(
      "01_tutorial/01_x.wv",
      "-- %% [markdown]\n-- # Joins\n--\n-- Combine `rows`\n-- of two inputs.\n--\n-- More.\n-- %%\nfrom t"
    )
    e.title shouldBe "Joins"
    e.description shouldBe "Combine rows of two inputs."
    e.category shouldBe "01_tutorial"
  }

  test("should read a plain file's title from its first comment line") {
    val e = Examples.parse("x/01_a.wv", "-- Read a table\n-- From a table.\nfrom nation")
    e.title shouldBe "Read a table"
    e.description shouldBe "From a table."
  }

  test("should give every page a title and a description") {
    Examples
      .all
      .foreach { e =>
        e.title.nonEmpty shouldBe true
        if e.description.isEmpty then
          fail(s"${e.path} has no description")
      }
  }

  test("should open the page that replaced a removed example") {
    Examples.find("04_joins/06_asof_join.wv").map(_.path) shouldBe Some("01_tutorial/06_joins.wv")
    Examples.find("08_expressions/09_lambda.wv").map(_.path) shouldBe
      Some("01_tutorial/10_nested_data.wv")
    Examples.find("10_tpch/q01.wv").map(_.path) shouldBe Some("01_tutorial/14_sales_analysis.wv")
    Examples.find("01_tutorial/12_sales_analysis.wv").map(_.path) shouldBe
      Some("01_tutorial/14_sales_analysis.wv")
    Examples.find("01_tutorial/13_sales_analysis.wv").map(_.path) shouldBe
      Some("01_tutorial/14_sales_analysis.wv")
    Examples.find("01_tutorial/12_dates_and_times.wv").map(_.path) shouldBe
      Some("01_tutorial/13_dates_and_times.wv")
    Examples.find("99_none/01_x.wv") shouldBe None
    Examples
      .movedTo
      .foreach { (from, to) =>
        if !Examples.all.exists(_.path == to) then
          fail(s"${from} moves to a missing page ${to}")
      }
  }

  test("should link each page to pages that exist") {
    val link = """\(#example=([^)]+)\)""".r
    Examples
      .all
      .foreach { e =>
        link
          .findAllMatchIn(e.text)
          .foreach { m =>
            if !Examples.all.exists(_.path == m.group(1)) then
              fail(s"${e.path} links to a missing page ${m.group(1)}")
          }
      }
  }

  test("should start with the getting started page") {
    Examples.default.path shouldBe "01_tutorial/01_getting_started.wv"
    Examples.categories.map(_.label) shouldBe
      Seq("Tutorial", "Pipelines & Testing", "Coming from SQL")
  }

end ExamplesTest
