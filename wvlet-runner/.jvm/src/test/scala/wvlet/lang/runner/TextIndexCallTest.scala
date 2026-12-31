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
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

/**
  * `call create_text_index()`, `build_text_index()`, and `drop_text_index()` on L-Store databases
  */
class TextIndexCallTest extends UniTest:
  private def withArticles[A](body: (WvletEmbed, String) => A): A =
    val root = s"target/engine-warehouse/${System.nanoTime()}-${scala.util.Random.nextInt(1000000)}"
    val e    = WvletEmbed.open(".")
    try
      e.query(s"create database '${root}' as prod")
      e.query("use prod")
      e.query("from [[1, 'hello world', 'a']] as t(id, title, body)\nsave to articles")
      body(e, root)
    finally
      e.close()

  private def call(e: WvletEmbed, q: String): String =
    val rows = e.query(s"${q}\nselect status, content").rows
    rows.map(_.head) shouldBe Seq("ok")
    rows.head(1).toString

  private def segments(root: String): Int =
    val folder = IOPath.parse(s"${root}/indexes")
    if FileSystem.exists(folder) then
      FileSystem.list(folder).map(FileSystem.list(_).size).sum
    else
      0

  private def append(e: WvletEmbed, id: Int): Unit = e.query(
    s"from [[${id}, 'hello again', 'b']] as t(id, title, body)\nappend to articles"
  )

  test("should declare an index, and build it for the files that writes add") {
    withArticles { (e, root) =>
      append(e, 2)
      segments(root) shouldBe 0
      val created = call(e, "call create_text_index('articles', columns: 'title, body')")
      created shouldContain "\"columns\":[\"title\",\"body\"]"
      created shouldContain "\"tokenizer\":\"words\""
      created shouldContain "\"files\":2"
      created shouldContain "\"files_built\":2"
      append(e, 3)
      segments(root) shouldBe 3
      e.query(
        "transaction {\n  append to articles { from [[4, 'again', 'c']] as t(id, title, body) }\n}"
      )
      segments(root) shouldBe 4
      call(e, "call build_text_index('articles')") shouldContain "\"files_built\":0"
      call(e, "call build_text_index('articles', rebuild: true)") shouldContain "\"files_built\":4"
      call(e, "call prod.check()") shouldContain "\"ok\":true"
      e.query("from articles\napply search('again', title)\nselect id\norder by id").rows shouldBe
        Seq(Seq(2L), Seq(3L), Seq(4L))
    }
  }

  test("should build the index for the files that rewrite_files merges") {
    withArticles { (e, root) =>
      def missing(table: String): String = call(e, s"call build_text_index('${table}')")
      e.query("create schema prod.notes")
      e.query("from [[1, 'hello world']] as t(id, title)\nsave to prod.notes.memos")
      call(e, "call create_text_index('articles', columns: 'title, body')")
      call(e, "call create_text_index('notes.memos', columns: 'title')")
      append(e, 2)
      call(e, "call rewrite_files('articles')") shouldContain "\"files_after\":1"
      missing("articles") shouldContain "\"files\":1,\"files_built\":0"
      append(e, 3)
      e.query("from [[2, 'hello']] as t(id, title)\nappend to prod.notes.memos")
      call(e, "call rewrite_files()") shouldContain "\"files_merged\":2"
      missing("articles") shouldContain "\"files\":1,\"files_built\":0"
      missing("notes.memos") shouldContain "\"files\":1,\"files_built\":0"
    }
  }

  test("should search through the index, and explain it") {
    withArticles { (e, root) =>
      val query = "from articles\napply search('hello', title)\norder by score desc, id\nlimit 2"
      def explain(q: String): String =
        val out = java.io.ByteArrayOutputStream()
        Console.withOut(out)(e.query(s"explain ${q}"))
        out.toString("UTF-8")
      explain(query) shouldNotContain "index files"
      append(e, 2)
      append(e, 3)
      call(e, "call create_text_index('articles', columns: 'title, body')")
      explain(query) shouldContain "index files=3, scanned files=0, top=2"
      val found = e.query(query).rows
      found.map(_.take(3)) shouldBe Seq(Seq(1L, "hello world", "a"), Seq(2L, "hello again", "b"))
      // A filter before the search changes the scores, so the rows are read
      explain("from articles\nwhere id > 1\napply search('hello', title)") shouldNotContain
        "index files"
      // An older version, from before the index was declared
      e.query("from articles at version 1\napply search('hello', title)\nselect id").rows shouldBe
        Seq(Seq(1L))
      call(e, "call drop_text_index('articles')")
      explain(query) shouldNotContain "index files"
      e.query(query).rows shouldBe found
    }
  }

  test("should drop an index, and explain wrong calls") {
    withArticles { (e, root) =>
      call(e, "call create_text_index('articles', columns: 'title')")
      call(e, "call drop_text_index('articles')") shouldContain "\"dropped\":true"
      append(e, 2)
      segments(root) shouldBe 1
      Seq(
        "call build_text_index('articles')"                 -> "has no text index",
        "call create_text_index('articles')"                -> "needs columns",
        "call create_text_index('articles', columns: 'id')" -> "string columns",
        "call create_text_index('articles', columns: 'title', tokenizer: 'x')" ->
          "Unknown text analyzer 'x'",
        "call create_text_index('nope', columns: 'title')" -> "nope"
      ).foreach { (q, message) =>
        intercept[WvletLangException](e.query(q)).getMessage shouldContain message
      }
      intercept[WvletLangException](
        e.query("transaction {\n  call create_text_index('articles', columns: 'title')\n}")
      ).getMessage shouldContain "can't run inside a transaction block"
    }
  }

end TextIndexCallTest
