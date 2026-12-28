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
package wvlet.lang.runner.bench

/**
  * An analytic query of [[HtapBench]], in Wvlet and in SQL. Its last column is the time in the one
  * row of `heartbeat`, which the query reads at the same version as its other tables, so the column
  * tells how old the query's snapshot is.
  *
  * @param scanned
  *   the tables the query reads in full
  * @param check
  *   what must hold for the rows (without the heartbeat) at any one version of the store, however
  *   many transactions run; false means that the query mixed two versions or lost rows
  */
case class HtapQuery(
    name: String,
    scanned: Seq[String],
    wvlet: (String => String) => String,
    sql: String,
    check: Seq[IndexedSeq[Long]] => Boolean = _.nonEmpty
)

object HtapQueries:
  /** The table that a writer updates all the time, next to those of `O1Workload` */
  val heartbeatDdl: String = "create table heartbeat (id bigint primary key, beat bigint);\n"

  /**
    * Scans of whole tables in the style of CH-benCHmark, over the tables that NewOrder and Payment
    * write. Every result has at most 15 rows, all numbers, in a fixed order
    */
  val all: Seq[HtapQuery] = Seq(
    HtapQuery(
      "lines",
      Seq("order_line"),
      t => s"""from ${t("order_line")}
              |group by ol_number
              |agg ol_quantity.sum as quantity, ol_amount.sum as amount, _.count as lines
              |cross join { from ${t("heartbeat")} } as h
              |select ol_number, quantity, amount, lines, h.beat
              |order by ol_number""".stripMargin,
      """select ol_number, quantity, amount, lines, beat
        |from (
        |  select ol_number, sum(ol_quantity) as quantity, sum(ol_amount) as amount, count(*) as lines
        |  from order_line group by ol_number
        |) l cross join heartbeat
        |order by ol_number""".stripMargin,
      // Every order has lines 1 to 5, and no line without the one before it
      rows =>
        val lines = rows.map(_(3))
        rows.map(_(0)) ==
          (1L to 15L) && lines.take(5).distinct.size == 1 && lines == lines.sorted.reverse
    ),
    HtapQuery(
      "small-lines",
      Seq("order_line"),
      t => s"""from ${t("order_line")}
              |where ol_quantity <= 2
              |agg ol_amount.sum as amount, _.count as lines
              |cross join { from ${t("heartbeat")} } as h
              |select amount, lines, h.beat""".stripMargin,
      """select amount, lines, beat
        |from (
        |  select sum(ol_amount) as amount, count(*) as lines from order_line where ol_quantity <= 2
        |) l cross join heartbeat""".stripMargin
    ),
    HtapQuery(
      "top-items",
      Seq("order_line"),
      t => s"""from ${t("order_line")}
              |group by ol_i_id
              |agg ol_amount.sum as amount
              |order by amount desc, ol_i_id
              |limit 10
              |cross join { from ${t("heartbeat")} } as h
              |select ol_i_id, amount, h.beat
              |order by amount desc, ol_i_id""".stripMargin,
      """select ol_i_id, amount, beat
        |from (
        |  select ol_i_id, sum(ol_amount) as amount from order_line
        |  group by ol_i_id order by amount desc, ol_i_id limit 10
        |) l cross join heartbeat
        |order by amount desc, ol_i_id""".stripMargin
    ),
    HtapQuery(
      "order-sizes",
      Seq("orders", "order_line"),
      t => s"""from ${t("orders")} as o
              |join ${t("order_line")} as l
              |  on o.o_w_id = l.ol_w_id and o.o_d_id = l.ol_d_id and o.o_id = l.ol_o_id
              |group by o.o_ol_cnt
              |agg _.count as lines, l.ol_amount.sum as amount
              |cross join { from ${t("heartbeat")} } as h
              |select o_ol_cnt, lines, amount, h.beat
              |order by o_ol_cnt""".stripMargin,
      """select o_ol_cnt, lines, amount, beat
        |from (
        |  select o_ol_cnt, count(*) as lines, sum(ol_amount) as amount
        |  from orders join order_line on o_w_id = ol_w_id and o_d_id = ol_d_id and o_id = ol_o_id
        |  group by o_ol_cnt
        |) l cross join heartbeat
        |order by o_ol_cnt""".stripMargin,
      // An order and its lines commit together
      rows => rows.map(_(0)) == (5L to 15L) && rows.forall(r => r(1) % r(0) == 0)
    ),
    HtapQuery(
      "low-stock",
      Seq("stock"),
      t => s"""from ${t("stock")}
              |where s_quantity < 20
              |agg _.count as items, s_ytd.sum as ytd, s_order_cnt.sum as orders
              |cross join { from ${t("heartbeat")} } as h
              |select items, ytd, orders, h.beat""".stripMargin,
      """select items, ytd, orders, beat
        |from (
        |  select count(*) as items, sum(s_ytd) as ytd, sum(s_order_cnt) as orders
        |  from stock where s_quantity < 20
        |) s cross join heartbeat""".stripMargin
    ),
    HtapQuery(
      "balances",
      Seq("customer"),
      t => s"""from ${t("customer")}
              |group by c_d_id
              |agg c_balance.sum as balance, c_ytd_payment.sum as paid, _.count as customers
              |cross join { from ${t("heartbeat")} } as h
              |select c_d_id, balance, paid, customers, h.beat
              |order by c_d_id""".stripMargin,
      """select c_d_id, balance, paid, customers, beat
        |from (
        |  select c_d_id, sum(c_balance) as balance, sum(c_ytd_payment) as paid,
        |    count(*) as customers
        |  from customer group by c_d_id
        |) c cross join heartbeat
        |order by c_d_id""".stripMargin,
      // Each payment moves as much from the balance as it adds to the paid amount
      rows => rows.map(_(0)) == (1L to 10L) && rows.forall(r => r(1) + r(2) == 0)
    )
  )

end HtapQueries
