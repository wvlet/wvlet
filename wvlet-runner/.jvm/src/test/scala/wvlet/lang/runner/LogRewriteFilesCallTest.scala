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

/** `call rewrite_files()` on L-Store databases: data compaction of small files */
class LogRewriteFilesCallTest extends UniTest:
  private def newWarehouse(): String =
    s"target/engine-warehouse/${System.nanoTime()}-${scala.util.Random.nextInt(1000000)}"

  // events gets one data file per append
  private def withEvents[A](body: WvletEmbed => A): A =
    val e = WvletEmbed.open(".")
    try
      e.query(s"create database '${newWarehouse()}' as prod")
      e.query("from [[3, 'c']] as t(id, name)\nsave to prod.main.events")
      e.query("from [[1, 'a']] as t(id, name)\nappend to prod.main.events")
      e.query("from [[2, 'b']] as t(id, name)\nappend to prod.main.events")
      body(e)
    finally
      e.close()

  private def call(e: WvletEmbed, q: String): Seq[Any] =
    val rows = e.query(s"${q}\nselect connector, tool, status, content").rows
    rows.size shouldBe 1
    rows.head

  private def files(e: WvletEmbed): Long = e
    .query("from prod.system.partitions\nagg _.count")
    .rows
    .head
    .head
    .asInstanceOf[Long]

  test("rewrite a table's small files into one sorted file, keeping every version's rows") {
    withEvents { e =>
      files(e) shouldBe 3
      val Seq(db, tool, status, content: String) =
        call(e, "call prod.rewrite_files('events', sort_by: 'id')"): @unchecked
      (db, tool, status) shouldBe ("prod", "rewrite_files", "ok")
      content shouldContain "\"table\":\"events\""
      content shouldContain "\"version\":4"
      content shouldContain "\"files_before\":3"
      content shouldContain "\"files_after\":1"
      content shouldContain "\"files_merged\":3"
      files(e) shouldBe 1
      e.query("from prod.main.events\nselect id").rows.map(_.head) shouldBe Seq(1L, 2L, 3L)
      e.query("from prod.main.events at version 3\nselect id\norder by id")
        .rows
        .map(_.head) shouldBe Seq(1L, 2L, 3L)
      e.query("from prod.main.events at version 2\nselect id\norder by id")
        .rows
        .map(_.head) shouldBe Seq(1L, 3L)
      e.query("show versions in prod.main.events\nwhere version = 4\nselect change").rows shouldBe
        Seq(Seq("rewrite"))
    }
  }

  test("rewrite every table of the current database with no table") {
    withEvents { e =>
      e.query("use prod")
      val content = call(e, "call rewrite_files()")(3).toString
      content shouldContain "\"tables\":[{\"table\":\"events\""
      files(e) shouldBe 1
    }
  }

  test("reject an unknown argument, a bad size, and a call inside a transaction block") {
    withEvents { e =>
      intercept[WvletLangException](e.query("call prod.rewrite_files('events', level: 3)"))
        .getMessage shouldContain "has no argument level"
      intercept[WvletLangException](e.query("call prod.rewrite_files('events', small_bytes: 'x')"))
        .getMessage shouldContain "positive number of bytes"
      intercept[WvletLangException](e.query("transaction {\n  call prod.rewrite_files()\n}"))
        .getMessage shouldContain "transaction block"
    }
  }

end LogRewriteFilesCallTest
