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
package wvlet.lang.oltp.bench

import wvlet.lang.oltp.Bytes

import java.util.concurrent.ThreadLocalRandom
import java.util.concurrent.atomic.AtomicLong

/**
  * TPC-C NewOrder and Payment (45:43, the spec's ratio of the two) over keys, scaled by
  * `warehouses`, `customersPerDistrict`, and `items`. Rows are fixed-width longs plus padding to
  * approach TPC-C row sizes. Simplified: customers are picked by id (no last-name lookups),
  * NewOrder never rolls back, and every line is supplied by the home warehouse. Each client stays
  * in its home warehouse, or, without `homeWarehouse`, picks one per transaction, so that a few
  * clients reach all the data.
  *
  * Keys: W|w, D|w|d, C|w|d|c, I|i, S|w|i, O|w|d|o, N|w|d|o, L|w|d|o|n, H|w|d|c|o.
  */
class TpccLite(
    warehouses: Int,
    customersPerDistrict: Int = 3000,
    items: Int = 100000,
    homeWarehouse: Boolean = true
) extends Workload:
  override def name: String = "tpcc"
  private val districts     = 10

  private val firstOrderId = 3001L

  // The NewOrders committed since the load
  private val newOrders = AtomicLong(0)

  private def key(tag: Char, parts: Long*): Bytes =
    parts.foldLeft(Bytes(tag.toString))((k, p) => k ++ Bytes.ofLong(p))

  private def row(padding: Int, fields: Long*): Bytes =
    fields.foldLeft(Bytes.empty)((r, f) => r ++ Bytes.ofLong(f)) ++ Bytes(new Array[Byte](padding))

  private def field(r: Bytes, i: Int): Long = Bytes.readLong(r, i * 8)

  // Field layouts (amounts in cents):
  //   W: ytd, tax; D: next order id, ytd, tax; C: balance, ytd payment, payment count;
  //   I: price; S: quantity, ytd, order count; O: customer, line count; L: item, quantity, amount
  override def load(target: KvTarget): Unit =
    val rnd                            = ThreadLocalRandom.current()
    def rows: Iterator[(Bytes, Bytes)] =
      Iterator.range(1, items + 1).map(i => key('I', i) -> row(60, rnd.nextLong(100, 10000))) ++
        Iterator
          .range(1, warehouses + 1)
          .flatMap { w =>
            Iterator(key('W', w) -> row(70, 30000000L, rnd.nextLong(0, 2000))) ++
              Iterator
                .range(1, items + 1)
                .map(i => key('S', w, i) -> row(280, rnd.nextLong(10, 101), 0, 0)) ++
              Iterator
                .range(1, districts + 1)
                .flatMap { d =>
                  Iterator(
                    key('D', w, d) -> row(70, firstOrderId, 3000000L, rnd.nextLong(0, 2000))
                  ) ++
                    Iterator
                      .range(1, customersPerDistrict + 1)
                      .map(c => key('C', w, d, c) -> row(630, -1000L, 1000L, 1L))
                }
          }
    Workload.loadBatches(target, rows)

  override def runOne(target: KvTarget, client: Int, rnd: ThreadLocalRandom): String =
    val w =
      if homeWarehouse then
        client % warehouses + 1
      else
        rnd.nextInt(1, warehouses + 1)
    if rnd.nextInt(88) < 45 then
      newOrder(target, w, rnd)
      "new-order"
    else
      payment(target, w, rnd)
      "payment"

  private def newOrder(target: KvTarget, w: Int, rnd: ThreadLocalRandom): Unit =
    val d     = rnd.nextInt(1, districts + 1)
    val c     = rnd.nextInt(1, customersPerDistrict + 1)
    val lines = IndexedSeq.fill(rnd.nextInt(5, 16))(rnd.nextInt(1, items + 1) -> rnd.nextInt(1, 11))
    target.transact { t =>
      val wRow = t.get(key('W', w)).get
      val dKey = key('D', w, d)
      val dRow = t.get(dKey).get
      val oId  = field(dRow, 0)
      t.put(dKey, row(70, oId + 1, field(dRow, 1), field(dRow, 2)))
      t.get(key('C', w, d, c)).get
      t.put(key('O', w, d, oId), row(16, c, lines.size))
      t.put(key('N', w, d, oId), Bytes.empty)
      lines
        .zipWithIndex
        .foreach { case ((i, qty), n) =>
          val price = field(t.get(key('I', i)).get, 0)
          val sKey  = key('S', w, i)
          val sRow  = t.get(sKey).get
          val q     = field(sRow, 0)
          val newQ  =
            if q - qty >= 10 then
              q - qty
            else
              q - qty + 91
          t.put(sKey, row(280, newQ, field(sRow, 1) + qty, field(sRow, 2) + 1))
          val amount = qty * price * (10000 + field(wRow, 1) + field(dRow, 2)) / 10000
          t.put(key('L', w, d, oId, n + 1), row(40, i, qty, amount))
        }
    }
    newOrders.incrementAndGet()

  end newOrder

  private def payment(target: KvTarget, w: Int, rnd: ThreadLocalRandom): Unit =
    val d      = rnd.nextInt(1, districts + 1)
    val c      = rnd.nextInt(1, customersPerDistrict + 1)
    val amount = rnd.nextLong(100, 500001)
    val hId    = rnd.nextLong(Long.MaxValue)
    target.transact { t =>
      val wKey = key('W', w)
      val wRow = t.get(wKey).get
      t.put(wKey, row(70, field(wRow, 0) + amount, field(wRow, 1)))
      val dKey = key('D', w, d)
      val dRow = t.get(dKey).get
      t.put(dKey, row(70, field(dRow, 0), field(dRow, 1) + amount, field(dRow, 2)))
      val cKey = key('C', w, d, c)
      val cRow = t.get(cKey).get
      t.put(cKey, row(630, field(cRow, 0) - amount, field(cRow, 1) + amount, field(cRow, 2) + 1))
      t.put(key('H', w, d, c, hId), row(40, amount))
    }

  /**
    * Whether the rows that this workload loaded and ran on are consistent, once its clients
    * stopped: each warehouse's YTD is the sum of its districts' (TPC-C consistency condition 1),
    * and the districts gave out one order id per committed NewOrder. Two NewOrders that took the
    * same id leave one order row and one step of the id, so only the count of commits shows it
    */
  def checkConsistency(target: KvTarget): Boolean = target.transact { t =>
    val rows = (1 to warehouses).map(w =>
      t.get(key('W', w)).get -> (1 to districts).map(d => t.get(key('D', w, d)).get)
    )
    rows.forall((w, ds) => field(w, 0) == ds.map(field(_, 1)).sum) &&
    rows.flatMap(_._2).map(field(_, 0) - firstOrderId).sum == newOrders.get()
  }

end TpccLite
