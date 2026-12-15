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

/** `changes(t, from: a)`: a table's row changes between versions, one transaction at a time */
class LogChangesTest extends UniTest:
  private def withOrders[A](body: WvletEmbed => A): A =
    val e    = WvletEmbed.open(".")
    val root = s"target/engine-warehouse/${System.nanoTime()}-${scala.util.Random.nextInt(1000000)}"
    try
      e.query(s"create database '${root}' as prod")
      // Version 1: two rows; 2: an append; 3: a copy-on-write delete; 4: a replace of every row
      e.query("from [[1, 'a'], [2, 'b']] as t(id, v)\nsave to prod.main.orders")
      e.query("from [[3, 'c']] as t(id, v)\nappend to prod.main.orders")
      e.query("from prod.main.orders\nwhere id = 2\ndelete")
      e.query("from [[1, 'z'], [3, 'c']] as t(id, v)\nsave to prod.main.orders")
      body(e)
    finally
      e.close()

  private def errorOf(e: WvletEmbed, q: String): WvletLangException = intercept[WvletLangException](
    e.query(q).rows
  )

  test("should list each transaction's inserts and deletes in commit order") {
    withOrders { e =>
      e.query(
          "from changes(prod.main.orders, from: 1)\n" +
            "select id, v, _change, _version, _tx_ordinal"
        )
        .rows shouldBe
        Seq(
          Seq(3L, "c", "insert", 2L, 0L),
          // The delete's rewritten file keeps row 1, which cancels
          Seq(2L, "b", "delete", 3L, 0L),
          Seq(1L, "a", "delete", 4L, 0L),
          Seq(1L, "z", "insert", 4L, 0L)
        )
    }
  }

  test("should stop at to and carry each transaction's id, author, and time") {
    withOrders { e =>
      val rows =
        e.query("from changes(prod.main.orders, from: 0, to: 2)\nselect id, _change, _tx_id, _time")
          .rows
      rows.map(_.take(2)) shouldBe Seq(Seq(1L, "insert"), Seq(2L, "insert"), Seq(3L, "insert"))
      rows.forall(r => r(2) != null && r(3) != null) shouldBe true
    }
  }

  test("should pair a deleted and an inserted row of one key as an update") {
    withOrders { e =>
      e.query("from changes(prod.main.orders, from: 3, key: id)\nselect id, v, _change, _version")
        .rows shouldBe Seq(Seq(1L, "a", "update_before", 4L), Seq(1L, "z", "update_after", 4L))
    }
  }

  test("should sum the range with net: true") {
    withOrders { e =>
      e.query(
          "from changes(prod.main.orders, from: 1, net: true, key: [id])\n" +
            "select id, v, _change, _version"
        )
        .rows shouldBe
        Seq(
          Seq(1L, "a", "update_before", null),
          Seq(2L, "b", "delete", null),
          Seq(1L, "z", "update_after", null),
          Seq(3L, "c", "insert", null)
        )
    }
  }

  test("should compose with filters and aggregations") {
    withOrders { e =>
      e.query(
          "from changes(prod.main.orders, from: 1)\nwhere _change = 'delete'\n" +
            "group by _version\nagg _.count as n\norder by _version"
        )
        .rows shouldBe Seq(Seq(3L, 1L), Seq(4L, 1L))
    }
  }

  test("should reject versions out of range, unknown key columns, and other arguments") {
    withOrders { e =>
      errorOf(e, "from changes(prod.main.orders, from: 9)").statusCode shouldBe
        StatusCode.INVALID_ARGUMENT
      errorOf(e, "from changes(prod.main.orders, from: 2, to: 1)").statusCode shouldBe
        StatusCode.INVALID_ARGUMENT
      errorOf(e, "from changes(prod.main.orders, from: 1, key: x)").statusCode shouldBe
        StatusCode.INVALID_ARGUMENT
      errorOf(e, "from changes(prod.main.orders, from: 1, by: x)").statusCode shouldBe
        StatusCode.SYNTAX_ERROR
    }
  }

  test("should cancel rows a transaction appends and then deletes") {
    withOrders { e =>
      e.query(
        "transaction {\n  from [[5, 'e']] as t(id, v)\n  append to prod.main.orders\n" +
          "  from prod.main.orders\n  where id = 5\n  delete\n}"
      )
      e.query("from changes(prod.main.orders, from: 4)\nselect id, _change").rows shouldBe Nil
    }
  }

  test("should follow a table renamed after from") {
    withOrders { e =>
      e.query("rename table prod.main.orders to prod.main.orders2")
      e.query("from changes(prod.main.orders2, from: 2)\nselect id, _change, _version")
        .rows shouldBe Seq(Seq(2L, "delete", 3L), Seq(1L, "delete", 4L), Seq(1L, "insert", 4L))
    }
  }

  test("should need an L-Store table") {
    val e = WvletEmbed.open(".")
    try
      e.query("from [[1]] as t(id)\nsave to mem_orders")
      val err = errorOf(e, "from changes(mem_orders, from: 0)")
      err.statusCode shouldBe StatusCode.NOT_IMPLEMENTED
      err.getMessage shouldContain "changes(mem_orders, from: 0) needs an L-Store database"
    finally
      e.close()
  }

  test("should refuse to follow a schema change") {
    withOrders { e =>
      e.query("reshape prod.main.orders { add w: int }")
      errorOf(e, "from changes(prod.main.orders, from: 1)").statusCode shouldBe
        StatusCode.NOT_IMPLEMENTED
    }
  }

end LogChangesTest
