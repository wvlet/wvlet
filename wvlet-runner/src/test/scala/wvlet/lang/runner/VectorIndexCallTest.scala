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
package wvlet.lang.runner

import wvlet.lang.api.WvletLangException
import wvlet.lang.embedded.WvletEmbed
import wvlet.uni.test.UniTest

/**
  * `call create_vector_index()`, `build_vector_index()`, and `drop_vector_index()` on L-Store
  * databases
  */
class VectorIndexCallTest extends UniTest:
  private def withDocs[A](body: WvletEmbed => A): A =
    val root = s"target/engine-warehouse/${System.nanoTime()}-${scala.util.Random.nextInt(1000000)}"
    val e    = WvletEmbed.open(".")
    try
      e.query(s"create database '${root}' as prod")
      e.query("use prod")
      e.query("from [[1, [1.0, 0.0], 'a'], [2, [0.6, 0.8], 'b']] as t(id, v, title)\nsave to docs")
      body(e)
    finally
      e.close()

  private def call(e: WvletEmbed, q: String): String =
    val rows = e.query(s"${q}\nselect status, content").rows
    rows.map(_.head) shouldBe Seq("ok")
    rows.head(1).toString

  test("should declare an index, and build it for the files that writes add") {
    withDocs { e =>
      val created = call(e, "call create_vector_index('docs', column: 'v')")
      created shouldContain "\"columns\":[\"v\"]"
      created shouldContain "\"metric\":\"cosine\""
      created shouldContain "\"files_built\":1"
      e.query("from [[3, [0.0, 1.0], 'c']] as t(id, v, title)\nappend to docs")
      call(e, "call build_vector_index('docs')") shouldContain "\"files\":2,\"files_built\":0"
      call(e, "call build_vector_index('docs', rebuild: true)") shouldContain "\"files_built\":2"
      call(e, "call create_text_index('docs', columns: 'title')") shouldContain "\"files_built\":2"
      call(e, "call prod.check()") shouldContain "\"ok\":true"
      e.query("from docs\napply nearest(v, [0.0, 1.0], 2)\nselect id").rows shouldBe
        Seq(Seq(3L), Seq(2L))
      val other = call(e, "call create_vector_index('docs', column: 'v', metric: 'euclidean')")
      other shouldContain "\"metric\":\"euclidean\""
      call(e, "call DROP_VECTOR_INDEX('docs', column: 'v')") shouldContain "\"dropped\":true"
      call(e, "call BUILD_TEXT_INDEX('docs')") shouldContain "\"files_built\":0"
    }
  }

  test("should search through the index, and explain it") {
    withDocs { e =>
      val search                     = "apply nearest(v, [0.0, 1.0], 2)"
      def explain(q: String): String =
        val out = java.io.ByteArrayOutputStream()
        Console.withOut(out)(e.query(s"explain ${q}"))
        val plan = out.toString("UTF-8")
        plan shouldContain "Sort"
        plan
      explain(s"from docs\n${search}") shouldNotContain "NearestIndex"
      call(e, "call create_vector_index('docs', column: 'v')")
      e.query("from [[3, [0.0, 1.0], 'c']] as t(id, v, title)\nappend to docs")
      val plan = explain(s"from docs\n${search}")
      plan shouldContain "NearestIndex(k=2, cosine, 2 dimensions, approximate, effort=0.1"
      plan shouldContain "index files=2, scanned files=0"
      Seq("where id < 3", "select id, v as v", "where title != 'c'\nselect v, id").foreach { q =>
        explain(s"from docs\n${q}\n${search}") shouldContain "NearestIndex"
      }
      e.query(s"from docs\nwhere id < 3\n${search}\nselect id, title").rows shouldBe
        Seq(Seq(2L, "b"), Seq(1L, "a"))
      e.query(s"from docs\nselect v, id as n\n${search}\nselect n").rows shouldBe
        Seq(Seq(3L), Seq(2L))
      // The query vector of a row, and of another search through the index
      val like = "apply nearest(v, (from docs where id = 3 select v), 2)"
      explain(s"from docs\n${like}") shouldContain "NearestIndex"
      e.query(s"from docs\n${like}\nselect id").rows shouldBe Seq(Seq(3L), Seq(2L))
      e.query(
          "from docs\napply nearest(v, (from docs apply nearest(v, [1.0, 0.0], 1) select v), 1)\nselect id"
        )
        .rows shouldBe Seq(Seq(1L))
      // Compared one by one
      Seq(
        "apply nearest(v, [0.0, 1.0], 2, exact = true)",
        "apply nearest(v, [0.0, 1.0], 2, metric = 'euclidean')",
        "apply nearest(v, [0.0, 1.0], 1001)",
        "limit 3\napply nearest(v, [0.0, 1.0], 2)",
        "add v.cosine_distance([0.0, 1.0]) as d\norder by d\nlimit 2"
      ).foreach(q => explain(s"from docs\n${q}") shouldNotContain "NearestIndex")
      explain("from docs\napply nearest(v, [0.0, 1.0], 2, effort = 0.5)") shouldContain "effort=0.5"
      intercept[WvletLangException](e.query("from docs\napply nearest(v, [0.0, 1.0, 0.0], 2)"))
        .getMessage shouldContain "same dimensions"
      call(e, "call drop_vector_index('docs')")
      explain(s"from docs\n${search}") shouldNotContain "NearestIndex"
    }
  }

  test("should keep several indexes, and drop one of them") {
    withDocs { e =>
      def uses(metric: String): Boolean =
        val out = java.io.ByteArrayOutputStream()
        Console.withOut(out)(
          e.query(s"explain from docs\napply nearest(v, [0.0, 1.0], 2, metric = '${metric}')")
        )
        out.toString("UTF-8").contains("NearestIndex")
      call(e, "call create_vector_index('docs', column: 'v')")
      call(e, "call create_vector_index('docs', column: 'v', metric: 'euclidean')")
      Seq("cosine", "euclidean", "inner_product").filter(uses) shouldBe Seq("cosine", "euclidean")
      call(e, "call build_vector_index('docs')") shouldContain "\"indexes\":["
      val drop = "call drop_vector_index('docs', column: 'v', metric:"
      call(e, s"${drop} 'inner_product')") shouldContain "\"dropped\":false"
      call(e, s"${drop} 'cosine')") shouldContain "\"dropped\":true"
      Seq("cosine", "euclidean").filter(uses) shouldBe Seq("euclidean")
      call(e, "call drop_vector_index('docs')") shouldContain "\"dropped\":true"
      uses("euclidean") shouldBe false
    }
  }

  test("should scan files with vectors of another length") {
    withDocs { e =>
      e.query("from [[3, [0.0, 1.0, 0.0], 'new']] as t(id, v, title)\nappend to docs")
      call(e, "call create_vector_index('docs', column: 'v')")
      e.query("from docs\nwhere title = 'new'\napply nearest(v, [0.0, 1.0, 0.0], 2)\nselect id")
        .rows shouldBe Seq(Seq(3L))
      e.query("from docs\nwhere id < 3\napply nearest(v, [0.0, 1.0], 1)\nselect id").rows shouldBe
        Seq(Seq(2L))
      intercept[WvletLangException](e.query("from docs\napply nearest(v, [0.0, 1.0], 1)"))
        .getMessage shouldContain "same dimensions"
    }
  }

  test("should explain wrong calls") {
    withDocs { e =>
      Seq(
        "call build_vector_index('docs')"                             -> "has no vector index",
        "call create_vector_index('docs')"                            -> "needs column",
        "call create_vector_index('docs', column: 'id')"              -> "lists of numbers",
        "call create_vector_index('docs', column: 'v', metric: 'l3')" -> "euclidean",
        "call drop_vector_index('docs', metric: 'l3')"                -> "euclidean",
        "call drop_vector_index('docs', column: 'nope')"              -> "no column nope",
        "call drop_text_index('docs', column: 'v')"                   -> "no argument column",
        "call create_vector_index('nope', column: 'v')"               -> "nope"
      ).foreach { (q, message) =>
        intercept[WvletLangException](e.query(q)).getMessage shouldContain message
      }
    }
  }

end VectorIndexCallTest
