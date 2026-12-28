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

import wvlet.lang.oltp.bench.O1Widths
import wvlet.lang.oltp.bench.O1Workload

import java.util.Random

/**
  * A query of [[HtapBench]] that reads a few rows by key or by index, as one statement
  *
  * @param statement
  *   its text for a random key, with numbers of a fixed width, so that all of them have one shape
  *   for the plan cache
  * @param rows
  *   whether it may return this many rows
  */
case class HtapLookup(name: String, statement: Random => String, rows: Int => Boolean)

object HtapLookups:
  /** The indexes that the lookups `index` and `index-orders` read by */
  val indexDdl: String =
    """create index item_price on item (i_price);
      |create index orders_customer on orders (o_c_id);
      |""".stripMargin

  /**
    * A row by its whole key, the lines of one order by a key prefix, about 10 items by index (of
    * 100,000), which no transaction writes, and by the other index the number of orders of one
    * customer id in all districts: about 10 per warehouse, to which transactions add
    */
  def of(o: HtapBench.Options): Seq[HtapLookup] =
    val w: O1Widths                                     = o.workload.widths
    def upTo(rnd: Random, max: Int, width: Int): String = String.format(
      s"%0${width}d",
      rnd.nextInt(max) + 1
    )
    def warehouse(rnd: Random) = upTo(rnd, o.warehouses, w.warehouse)
    def district(rnd: Random)  = upTo(rnd, O1Workload.districts, w.district)
    Seq(
      HtapLookup(
        "key",
        rnd =>
          s"from o1.customer where c_w_id = ${warehouse(rnd)} and c_d_id = ${district(rnd)} " +
            s"and c_id = ${upTo(rnd, o.customersPerDistrict, w.customer)} select c_balance",
        _ == 1
      ),
      HtapLookup(
        "key-prefix",
        rnd =>
          s"from o1.order_line where ol_w_id = ${warehouse(rnd)} and ol_d_id = ${district(rnd)} " +
            s"and ol_o_id = ${upTo(rnd, o.orders, O1Workload.digits(o.orders))} select ol_amount",
        n => n >= 5 && n <= 15
      ),
      HtapLookup(
        "index",
        rnd => s"from o1.item where i_price = ${rnd.nextLong(1000, 10000)} select i_id",
        _ => true
      ),
      HtapLookup(
        "index-orders",
        rnd =>
          s"from o1.orders where o_c_id = ${upTo(rnd, o.customersPerDistrict, w.customer)} " +
            "agg _.count as n",
        _ == 1
      )
    )

  end of

end HtapLookups
