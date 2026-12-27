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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.embedded.WvletEmbed
import wvlet.uni.test.UniTest

/** `restore table`, `system.dropped_tables`, and `call set_retention(dropped_days: N)` */
class LogRestoreTableTest extends UniTest:
  private def withProd[A](body: WvletEmbed => A): A =
    val e    = WvletEmbed.open(".")
    val root = s"target/engine-warehouse/${System.nanoTime()}-${scala.util.Random.nextInt(1000000)}"
    try
      e.query(s"create database '${root}' as prod")
      e.query("from [[1], [2]] as t(id)\nsave to prod.main.orders")
      body(e)
    finally
      e.close()

  test("should restore a dropped table with its versions") {
    withProd { e =>
      e.query("call prod.set_retention(days: 0)")
      e.query("drop table prod.main.orders")
      e.query("call prod.expire()")
      e.query("from prod.system.dropped_tables\nselect name, row_count").rows shouldBe
        Seq(Seq("orders", 2L))
      e.query("restore table prod.orders")
      e.query("from prod.orders\norder by id").rows shouldBe Seq(Seq(1L), Seq(2L))
      e.query("from prod.system.dropped_tables").rows shouldBe Nil
      e.query("use prod")
      e.query("show versions in orders\nselect change").rows shouldBe
        Seq(Seq("restore"), Seq("create"))
    }
  }

  test("should restore under another name and roll back a live table") {
    withProd { e =>
      e.query("drop table prod.main.orders")
      e.query("from [[3]] as t(id)\nsave to prod.main.orders")
      intercept[WvletLangException](e.query("restore table prod.orders")).statusCode shouldBe
        StatusCode.TABLE_ALREADY_EXISTS
      e.query("restore table prod.orders as prod.orders_old")
      e.query("from prod.orders_old\norder by id").rows shouldBe Seq(Seq(1L), Seq(2L))
      // Version 4 has the new orders with one row; roll it back after an append
      e.query("from [[4]] as t(id)\nappend to prod.main.orders")
      e.query("restore table prod.orders at version 4")
      e.query("from prod.orders").rows shouldBe Seq(Seq(3L))
      // Restoring a live table under another name frees its current name
      e.query("restore table prod.orders at version 4 as prod.orders_v4")
      e.query("from prod.orders_v4").rows shouldBe Seq(Seq(3L))
      intercept[WvletLangException](e.query("from prod.orders").rows)
    }
  }

  test("should set dropped_days and keep tables named restore usable") {
    withProd { e =>
      e.query("call prod.set_retention(days: 0, dropped_days: 0)").rows.head(3) shouldBe
        """{"days":0.0,"versions":1,"dropped_days":0.0}"""
      e.query("drop table prod.main.orders")
      e.query("call prod.expire()")
      intercept[WvletLangException](e.query("restore table prod.orders")).statusCode shouldBe
        StatusCode.VERSION_EXPIRED
      e.query("from [[1]] as t(restore)\nsave to prod.main.restore")
      e.query("from prod.restore\nselect restore").rows shouldBe Seq(Seq(1L))
      e.query("drop table prod.main.restore")
      e.query("call prod.set_retention(dropped_days: 7)")
      intercept[WvletLangException](
        e.query("call prod.set_retention(table: 'orders', dropped_days: 1)")
      ).getMessage shouldContain "policy of the database"
    }
  }

end LogRestoreTableTest
