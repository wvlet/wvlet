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

import wvlet.lang.embedded.WvletEmbed
import wvlet.uni.test.UniTest

/** `system.changesets`: one row per committed transaction */
class LogChangesetsSystemTableTest extends UniTest:
  private def withProd[A](body: WvletEmbed => A): A =
    val e    = WvletEmbed.open(".")
    val root = s"target/engine-warehouse/${System.nanoTime()}-${scala.util.Random.nextInt(1000000)}"
    try
      e.query(s"create database '${root}' as prod")
      body(e)
    finally
      e.close()

  test("should list each transaction with the relations it changed, newest first") {
    withProd { e =>
      e.query("from [[1], [2]] as t(id)\nsave to prod.main.orders")
      e.query("from [[3]] as t(id)\nappend to prod.main.orders")
      e.query("drop table prod.main.orders")
      val rows =
        e.query(
            "from prod.system.changesets\nselect version, tx_ordinal, message, merge_from, relations"
          )
          .rows
      rows.map(_.take(4)) shouldBe
        Seq(Seq(3L, 0L, null, null), Seq(2L, 0L, null, null), Seq(1L, 0L, null, null))
      rows.map(_(4).asInstanceOf[Seq[Seq[String]]].map(_.drop(1))) shouldBe
        Seq(
          Seq(Seq("orders", "table", "drop")),
          Seq(Seq("orders", "table", "append")),
          Seq(Seq("orders", "table", "create,append"))
        )
    }
  }

end LogChangesetsSystemTableTest
