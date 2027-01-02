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

/** The Lineage tab's graph of tables, seeds, models, and queries */
class ModelLineageTest extends UniTest:
  private val engine = PlaygroundEngine(0.001)

  private val models = "02_pipelines/01_models.wv"

  // The lineage the Lineage tab shows for a cell: the notebook up to that cell
  private def lineageOf(path: String, fragment: String): ModelLineage =
    val out = ExampleCell.find(path, fragment).run(engine)
    out.error shouldBe None
    out.lineage

  // The queries reading a node
  private def readers(l: ModelLineage, id: String): Seq[String] = l
    .edges
    .collect {
      case LineageEdge(`id`, to) if to.startsWith("query:") =>
        to
    }

  test("should connect layered models from source tables to the query") {
    val l = lineageOf(models, "model customer_value")
    l.edges shouldContain LineageEdge("table:customer", "model:customers")
    l.edges shouldContain LineageEdge("table:lineitem", "model:order_lines")
    l.edges shouldContain LineageEdge("model:order_lines", "model:sales")
    l.edges shouldContain LineageEdge("model:customers", "model:sales")
    val query = readers(l, "model:customer_value")
    query.size shouldBe 1
    l.depth("table:customer") shouldBe 0
    l.depth("model:customers") shouldBe 1
    l.depth("model:sales") shouldBe 2
    l.depth("model:customer_value") shouldBe 3
    l.depth(query.head) shouldBe 4
    l.related("model:order_lines") shouldContain query.head
    l.related("model:order_lines").contains("model:customers") shouldBe false
    // Nothing is materialized, so wvlet build has nothing to build
    l.buildOrder shouldBe Nil
  }

  test("should show materializations and the build order") {
    val l     = lineageOf(models, "model monthly_sales")
    val daily = l.nodes.find(_.id == "model:daily_sales").get
    daily.materialized shouldBe true
    daily.detail shouldBe "table"
    l.nodes.find(_.id == "model:monthly_sales").get.detail shouldBe "table in reports"
    l.nodes.find(_.id == "model:sales").get.detail shouldBe "ephemeral"
    l.buildOrder shouldBe Seq("daily_sales", "monthly_sales")
  }

  test("should show a materialized view") {
    val out = engine.run("""model big_orders with { materialized: 'view' } = {
        |  from orders
        |  where o_totalprice > 100000
        |}
        |
        |from big_orders
        |limit 5
        |""".stripMargin)
    out.error shouldBe None
    out.lineage.nodes.find(_.id == "model:big_orders").get.detail shouldBe "view"
  }

  test("should show seeds and parameterized models") {
    val l = lineageOf(models, "val region_owner")
    l.nodes.find(_.id == "seed:region_owner").get.kind shouldBe LineageKind.Seed
    readers(l, "seed:region_owner").size shouldBe 1
    l.nodes.find(_.id == "model:top_customers").get.label shouldBe "top_customers(region_name, n)"
    readers(l, "model:top_customers").size shouldBe 1
  }

  test("should leave out with aliases and keep a node per query") {
    val l = lineageOf("01_tutorial/09_composing_queries.wv", "with big_orders")
    l.nodes.map(_.id) shouldBe Seq("query:1", "table:orders")
    val tests = lineageOf("02_pipelines/02_testing.wv", "model dim_suppliers")
    readers(tests, "model:dim_suppliers").size shouldBe 3
  }

  test("should not show scalar vals as seeds") {
    // val min_balance = 9500 and val segment = 'MACHINERY' are values, not tables
    val ids = lineageOf("01_tutorial/02_inline_data.wv", "val min_balance").nodes.map(_.id)
    ids shouldContain "seed:fruit"
    ids shouldContain "table:customer"
    ids.exists(id => id.contains("min_balance") || id.contains("segment")) shouldBe false
  }

  test("should draw a placeholder source for inline rows and select without from") {
    val inlineData = "01_tutorial/02_inline_data.wv"
    // from [[...]] as fruit(...) reads no table: the query reads an "inline values" node
    val l = lineageOf(inlineData, "] as fruit(id, name, price)")
    l.nodes.map(_.id) shouldBe Seq("inline:1", "query:1")
    val node = l.nodes.head
    node.kind shouldBe LineageKind.Inline
    node.label shouldBe "inline values"
    l.edges shouldBe Seq(LineageEdge("inline:1", "query:1"))
    l.depth("query:1") shouldBe 1

    // A select without from gets one too; queries reading a seed or a table don't
    val all     = lineageOf(inlineData, "'42'::int as i")
    val inlines = all.nodes.filter(_.kind == LineageKind.Inline)
    inlines.map(_.label) shouldBe Seq("inline values", "constants")
    inlines.flatMap(n => readers(all, n.id)).distinct.size shouldBe 2
    readers(all, "seed:fruit").size shouldBe 2
    readers(all, "table:customer").size shouldBe 1
  }

  test("should mark the statement that ran") {
    val out   = ExampleCell.find(models, "model customer_value").run(engine)
    val query = readers(out.lineage, "model:customer_value").head
    out.statementLine shouldBe out.lineage.nodes.find(_.id == query).get.line
  }

end ModelLineageTest
