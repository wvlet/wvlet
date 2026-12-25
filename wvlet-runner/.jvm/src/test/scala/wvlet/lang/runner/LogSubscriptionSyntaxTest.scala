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

/**
  * Subscriptions in Wvlet: `create`, `advance`, and `drop subscription`, `show subscriptions`, and
  * `changes(t, since: subscription 's')`
  */
class LogSubscriptionSyntaxTest extends UniTest:
  private def withOrders[A](body: WvletEmbed => A): A =
    val e    = WvletEmbed.open(".")
    val root = s"target/engine-warehouse/${System.nanoTime()}-${scala.util.Random.nextInt(1000000)}"
    try
      e.query(s"create database '${root}' as prod")
      e.query("use prod")
      e.query("from [[1, 'a'], [2, 'b']] as t(id, v)\nsave to orders")
      e.query("from [[1, 'x']] as t(id, v)\nsave to customers")
      body(e)
    finally
      e.close()

  private def codeOf(e: WvletEmbed, q: String): StatusCode =
    intercept[WvletLangException](e.query(q).rows).statusCode

  test("should read changes since a subscription's cursor until it advances") {
    withOrders { e =>
      e.query("create subscription etl on orders with max_lag: '3 days'")
      e.query("from changes(orders, since: subscription 'etl')").rows shouldBe Nil
      e.query("from [[3, 'c']] as t(id, v)\nappend to orders")
      val v =
        e.query("from changes(orders, since: subscription 'etl')\nselect id, _change, _version")
          .rows
      v.map(_.take(2)) shouldBe Seq(Seq(3L, "insert"))
      // Reading doesn't move the cursor; advancing does
      e.query("from changes(orders, since: subscription 'etl')").rows.size shouldBe 1
      e.query(s"advance subscription etl to version ${v.head(2)}")
      e.query("from changes(orders, since: subscription 'etl')").rows shouldBe Nil
      e.query("show subscriptions\nselect name, tables, version, state, max_lag_millis")
        .rows shouldBe Seq(Seq("etl", "orders", v.head(2), "live", 3L * 24 * 3600 * 1000))
      e.query("from prod.system.subscriptions\nselect name, lag_millis").rows shouldBe
        Seq(Seq("etl", 0L))
      // A cursor past `to` reads nothing
      e.query("from changes(orders, since: subscription 'etl', to: 1)").rows shouldBe Nil
    }
  }

  test("should fail a read of a table the subscription doesn't follow, or of a dropped one") {
    withOrders { e =>
      e.query("create subscription etl on orders")
      codeOf(e, "from changes(customers, since: subscription 'etl')") shouldBe
        StatusCode.INVALID_ARGUMENT
      codeOf(e, "create subscription etl") shouldBe StatusCode.SUBSCRIPTION_ALREADY_EXISTS
      codeOf(e, "from changes(orders, since: subscription 'a:b')") shouldBe
        StatusCode.INVALID_ARGUMENT
      codeOf(e, "advance subscription etl to version 100") shouldBe StatusCode.INVALID_ARGUMENT
      e.query("drop subscription etl")
      codeOf(e, "from changes(orders, since: subscription 'etl')") shouldBe
        StatusCode.SUBSCRIPTION_NOT_FOUND
      codeOf(e, "create subscription all_tables with lag: '1 day'") shouldBe
        StatusCode.INVALID_ARGUMENT
      // Every table without on
      e.query("create subscription all_tables")
      e.query("from changes(customers, since: subscription 'all_tables')").rows shouldBe Nil
      e.query("show subscriptions\nselect name, tables").rows shouldBe Seq(Seq("all_tables", "*"))
    }
  }

end LogSubscriptionSyntaxTest
