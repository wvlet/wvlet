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
  * `call compact_catalog()` and `call <database>.compact_catalog()` on L-Store databases (and the
  * deprecated alias `compact`), and `system.roots`
  */
class LogCompactCallTest extends UniTest:
  private def newWarehouse(): String =
    s"target/engine-warehouse/${System.nanoTime()}-${scala.util.Random.nextInt(1000000)}"

  private def withProd[A](body: WvletEmbed => A): A =
    val e = WvletEmbed.open(".")
    try
      e.query(s"create database '${newWarehouse()}' as prod")
      e.query("from [[1, 'a']] as t(id, name)\nsave to prod.main.orders")
      e.query("from [[1]] as t(id)\nsave to prod.main.users")
      body(e)
    finally
      e.close()

  private def call(e: WvletEmbed, q: String): Seq[Any] =
    val rows = e.query(s"${q}\nselect connector, tool, status, content").rows
    rows.size shouldBe 1
    rows.head

  test("compact an imported database and report the root and the tables it rewrote") {
    withProd { e =>
      val Seq(db, tool, status, content: String) =
        call(e, "call prod.compact_catalog()"): @unchecked
      (db, tool, status) shouldBe ("prod", "compact_catalog", "ok")
      content shouldMatch {
        case s if s.startsWith("{\"root\":") =>
      }
      content shouldContain "\"tables\":[\"orders\",\"users\"]"
      // No new writes: the same root, nothing rewritten
      val again = call(e, "call prod.compact_catalog()")(3).toString
      again shouldContain "\"tables\":[]"
      again.takeWhile(_ != ',') shouldBe content.takeWhile(_ != ',')
    }
  }

  test("list the latest root's partition sets in system.roots") {
    withProd { e =>
      e.query("from prod.system.roots").rows shouldBe Nil
      call(e, "call prod.compact_catalog()")
      val rows =
        e.query("from prod.system.roots\nselect name, state, files, `rows`\norder by name").rows
      rows shouldBe Seq(Seq("orders", "live", 1L, 1L), Seq("users", "live", 1L, 1L))
      // The root changes no other relation
      e.query("from prod.system.partitions\nagg _.count").rows shouldBe Seq(Seq(2L))
    }
  }

  test("check an imported database, and report a missing data file") {
    val root = newWarehouse()
    val e    = WvletEmbed.open(".")
    try
      e.query(s"create database '${root}' as prod")
      e.query("from [[1, 'a']] as t(id, name)\nsave to prod.main.orders")
      val Seq(db, tool, status, content: String) = call(e, "call prod.check()"): @unchecked
      (db, tool, status) shouldBe ("prod", "check", "ok")
      content shouldContain "\"ok\":true"
      content shouldContain "\"data_files\":1"
      val file = e.query("from prod.system.partitions\nselect path").rows.head.head.toString
      wvlet.uni.io.FileSystem.delete(wvlet.uni.io.IOPath.parse(s"${root}/${file}"))
      val failed = call(e, "call prod.check()")
      failed(2) shouldBe "failed"
      failed(3).toString shouldContain s"${file}\",\"detail\":\"is missing"
    finally
      e.close()
  }

  test("leave no table of a call's result in the session") {
    withProd { e =>
      call(e, "call prod.compact_catalog()")(0) shouldBe "prod"
      Seq(true, false).foreach { stream =>
        val cursor = e.openQuery("call prod.compact_catalog()\nselect tool", stream = stream)
        try cursor.toList.size shouldBe 1
        finally cursor.close()
      }
      intercept[WvletLangException](
        e.query("call prod.compact_catalog()\nselect cast(tool as int) as t")
      )
      e.query("show tables").rows shouldBe Nil
    }
  }

  test("compact the current database with no qualifier") {
    withProd { e =>
      e.query("use prod")
      call(e, "call compact_catalog()")(0) shouldBe "prod"
      e.query("from system.roots\nagg _.count").rows shouldBe Seq(Seq(2L))
    }
  }

  test("compact the current branch") {
    withProd { e =>
      e.query("use prod")
      e.query("create branch exp")
      e.query("use branch exp")
      e.query("from [[2]] as t(id)\nsave to only_exp")
      call(e, "call compact_catalog()")(3).toString shouldContain "only_exp"
      e.query("from system.roots\nselect name\norder by name").rows.map(_.head) shouldBe
        Seq("only_exp", "orders", "users")
      e.query("use branch main")
      e.query("from system.roots").rows shouldBe Nil
    }
  }

  test("reject compact where no L-Store database is current") {
    val e = WvletEmbed.open(".")
    try
      val err = intercept[WvletLangException](e.query("call compact_catalog()"))
      err.getMessage shouldContain "not supported by catalog"
    finally
      e.close()
  }

  test("reject an unknown procedure, arguments, and a call inside a transaction block") {
    withProd { e =>
      intercept[WvletLangException](e.query("call prod.vacuum()")).getMessage shouldContain
        "available: compact_catalog, rewrite_files"
      intercept[WvletLangException](e.query("call prod.compact_catalog(table: 'orders')"))
        .getMessage shouldContain "takes no arguments"
      intercept[WvletLangException](e.query("transaction {\n  call prod.compact_catalog()\n}"))
        .getMessage shouldContain "transaction block"
    }
  }

end LogCompactCallTest
