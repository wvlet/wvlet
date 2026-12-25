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
      call(e, "call drop_vector_index('docs')") shouldContain "\"dropped\":true"
      call(e, "call build_text_index('docs')") shouldContain "\"files_built\":0"
    }
  }

  test("should explain wrong calls") {
    withDocs { e =>
      Seq(
        "call build_vector_index('docs')"                             -> "has no vector index",
        "call create_vector_index('docs')"                            -> "needs column",
        "call create_vector_index('docs', column: 'id')"              -> "lists of numbers",
        "call create_vector_index('docs', column: 'v', metric: 'l3')" -> "euclidean",
        "call create_vector_index('nope', column: 'v')"               -> "nope"
      ).foreach { (q, message) =>
        intercept[WvletLangException](e.query(q)).getMessage shouldContain message
      }
    }
  }

end VectorIndexCallTest
