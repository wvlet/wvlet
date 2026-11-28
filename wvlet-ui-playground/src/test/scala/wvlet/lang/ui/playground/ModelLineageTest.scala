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
    val l = lineageOf(models, "model dim_customers")
    l.edges shouldContain LineageEdge("table:customer", "model:stg_customers")
    l.edges shouldContain LineageEdge("model:stg_orders", "model:int_customer_orders")
    l.edges shouldContain LineageEdge("table:nation", "model:int_customer_orders")
    val query = readers(l, "model:dim_customers")
    query.size shouldBe 1
    l.depth("table:customer") shouldBe 0
    l.depth("model:stg_customers") shouldBe 1
    l.depth("model:int_customer_orders") shouldBe 2
    l.depth("model:dim_customers") shouldBe 3
    l.depth(query.head) shouldBe 4
    l.related("model:stg_orders") shouldContain query.head
    l.related("model:stg_orders").contains("model:stg_customers") shouldBe false
    // Nothing is materialized, so wvlet build has nothing to build
    l.buildOrder shouldBe Nil
  }

  test("should show materializations and the build order") {
    val l   = lineageOf(models, "model fct_monthly_revenue")
    val stg = l.nodes.find(_.id == "model:stg_lineitem").get
    stg.materialized shouldBe true
    stg.detail shouldBe "view"
    l.nodes.find(_.id == "model:fct_monthly_revenue").get.detail shouldBe "table in marts"
    l.nodes.find(_.id == "model:dim_customers").get.detail shouldBe "ephemeral"
    l.buildOrder shouldBe Seq("stg_lineitem", "fct_monthly_revenue")
  }

  test("should show seeds and parameterized models") {
    val l = lineageOf(models, "val region_owner")
    l.nodes.find(_.id == "seed:region_owner").get.kind shouldBe LineageKind.Seed
    readers(l, "seed:region_owner").size shouldBe 1
    l.nodes.find(_.id == "model:revenue_by").get.label shouldBe "revenue_by(year)"
    readers(l, "model:revenue_by").size shouldBe 1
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
    val out   = ExampleCell.find(models, "model dim_customers").run(engine)
    val query = readers(out.lineage, "model:dim_customers").head
    out.statementLine shouldBe out.lineage.nodes.find(_.id == query).get.line
  }

end ModelLineageTest
