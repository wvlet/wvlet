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

import java.util.Random
import java.util.concurrent.ThreadLocalRandom
import java.util.concurrent.atomic.AtomicReference
import scala.collection.mutable

/**
  * One transaction of an O1 workload, run the same way by every O1 target (Wvlet and the
  * keyed-table API)
  */
enum O1Txn:
  /** YCSB: read the value of one record */
  case Read(key: Long)

  /** YCSB: replace the value of one record */
  case Update(key: Long, value: String)

  /** TPC-C NewOrder with distinct items, as (item, quantity) per line */
  case NewOrder(w: Long, d: Long, c: Long, lines: IndexedSeq[(Long, Long)])

  /** TPC-C Payment by customer id */
  case Payment(w: Long, d: Long, c: Long, amount: Long, historyId: Long)

  /** The kind latencies are reported under */
  def kind: String =
    this match
      case _: Read =>
        "read"
      case _: Update =>
        "update"
      case _: NewOrder =>
        "new-order"
      case _: Payment =>
        "payment"

end O1Txn

/**
  * The O1 workloads over typed tables, the same schema on the OLTP store and on PostgreSQL:
  *   - YCSB-A and YCSB-B: `usertable(ycsb_key, field0)` with 1,000-character values and zipfian
  *     keys (theta 0.99, scrambled), as the key-value YCSB of `OltpBench`.
  *   - TPC-C NewOrder and Payment (45:43), scaled by warehouses, customers per district, and items,
  *     with the simplifications of `TpccLite`: customers by id, no rollbacks, home-warehouse
  *     supply. Unlike `TpccLite`, the items of one order are distinct, so a set-oriented statement
  *     can update each stock row once.
  *
  * Amounts are in cents and taxes in hundredths of a percent, so every column is a `bigint` or
  * `text`.
  *
  * @param initialOrders
  *   the orders of each district before the first transaction, each with 5 to 15 lines, at most
  *   3,000 (TPC-C's number). None by default, since NewOrder and Payment don't read them
  * @param seed
  *   makes [[initialRows]] return the same rows each time
  */
class O1Workload(
    val name: String,
    records: Int = 1000000,
    val warehouses: Int = 4,
    customersPerDistrict: Int = 3000,
    items: Int = 100000,
    initialOrders: Int = 0,
    seed: Option[Long] = None
):
  import O1Workload.*

  require(
    initialOrders >= 0 && initialOrders < firstOrderId,
    s"initialOrders must be less than ${firstOrderId}: ${initialOrders}"
  )

  require(Seq("ycsb-a", "ycsb-b", "tpcc").contains(name), s"Unknown workload: ${name}")

  val isTpcc: Boolean              = name == "tpcc"
  private val readFraction: Double =
    if name == "ycsb-a" then
      0.5
    else
      0.95

  private lazy val zipf: ZipfianGenerator = ZipfianGenerator(records)

  /** The number of decimal digits of each literal kind, for fixed-width statement text */
  val widths: O1Widths = O1Widths(
    key = digits(records),
    warehouse = digits(warehouses),
    district = digits(districts),
    customer = digits(customersPerDistrict),
    item = digits(items)
  )

  /** The next transaction of client `client` */
  def next(client: Int, rnd: ThreadLocalRandom): O1Txn =
    if isTpcc then
      val w = (client % warehouses + 1).toLong
      val d = rnd.nextLong(1, districts + 1)
      val c = rnd.nextLong(1, customersPerDistrict + 1)
      if rnd.nextInt(88) < 45 then
        val n     = rnd.nextInt(5, 16)
        val lines =
          Iterator
            .continually(rnd.nextLong(1, items + 1))
            .distinct
            .take(n)
            .map(i => i -> rnd.nextLong(1, 11))
            .toIndexedSeq
        O1Txn.NewOrder(w, d, c, lines)
      else
        O1Txn.Payment(w, d, c, rnd.nextLong(100, 500001), rnd.nextLong(O1Widths.historyIds))
    else
      val k = zipf.nextScrambled(rnd)
      if rnd.nextDouble() < readFraction then
        O1Txn.Read(k)
      else
        O1Txn.Update(k, value(rnd))

  /** `n` transactions of each kind for client `client`, the kinds mixed at random */
  def ofEachKind(client: Int, rnd: ThreadLocalRandom, n: Int): Iterator[O1Txn] =
    val left = mutable.HashMap.empty[String, Int].withDefaultValue(n)
    Iterator
      .continually(next(client, rnd))
      .filter { txn =>
        val l = left(txn.kind)
        left(txn.kind) = l - 1
        l > 0
      }
      .take(n * kindsPerWorkload)

  /** The initial rows of each table, in batches of at most `batch` rows of one table */
  def initialRows(batch: Int = 1000): Iterator[(String, Seq[Array[Any]])] =
    val rnd = seed.fold[Random](ThreadLocalRandom.current())(Random(_))
    def rows: Iterator[(String, Array[Any])] =
      if !isTpcc then
        Iterator.range(0, records).map(k => "usertable" -> Array[Any](k.toLong, value(rnd)))
      else
        Iterator
          .range(1, items + 1)
          .map(i => "item" -> Array[Any](i.toLong, rnd.nextLong(100, 10000), pad(50))) ++
          Iterator
            .range(1, warehouses + 1)
            .flatMap { w =>
              Iterator(
                "warehouse" -> Array[Any](w.toLong, 30000000L, rnd.nextLong(0, 2000), pad(70))
              ) ++
                Iterator
                  .range(1, items + 1)
                  .map(i =>
                    "stock" ->
                      Array[Any](w.toLong, i.toLong, rnd.nextLong(10, 101), 0L, 0L, pad(250))
                  ) ++
                Iterator
                  .range(1, districts + 1)
                  .flatMap { d =>
                    Iterator(
                      "district" ->
                        Array[Any](
                          w.toLong,
                          d.toLong,
                          firstOrderId,
                          3000000L,
                          rnd.nextLong(0, 2000),
                          pad(70)
                        )
                    ) ++
                      Iterator
                        .range(1, customersPerDistrict + 1)
                        .map(c =>
                          "customer" ->
                            Array[Any](w.toLong, d.toLong, c.toLong, -1000L, 1000L, 1L, pad(600))
                        ) ++ orders(w, d, rnd)
                  }
            }
    // Rows of one table in a batch, for tables whose rows come in turns too (orders and their lines)
    val it = byTable(rows, batch * 20).buffered
    Iterator
      .continually {
        if !it.hasNext then
          None
        else
          val table = it.head._1
          val b     = Seq.newBuilder[Array[Any]]
          var n     = 0
          while n < batch && it.hasNext && it.head._1 == table do
            b += it.next()._2
            n += 1
          Some(table -> b.result())
      }
      .takeWhile(_.isDefined)
      .flatten

  end initialRows

  private def orders(w: Int, d: Int, rnd: Random): Iterator[(String, Array[Any])] = Iterator
    .range(1, initialOrders + 1)
    .flatMap { o =>
      val lines = rnd.nextInt(5, 16)
      val c     = rnd.nextLong(1, customersPerDistrict + 1)
      Iterator(
        "orders"    -> Array[Any](w.toLong, d.toLong, o.toLong, c, lines.toLong),
        "new_order" -> Array[Any](w.toLong, d.toLong, o.toLong)
      ) ++
        Iterator
          .range(1, lines + 1)
          .map { n =>
            val item     = rnd.nextLong(1, items + 1)
            val quantity = rnd.nextLong(1, 11)
            val price    = rnd.nextLong(100, 10000)
            "order_line" ->
              Array[Any](
                w.toLong,
                d.toLong,
                o.toLong,
                n.toLong,
                item,
                quantity,
                quantity * price * 10000
              )
          }
    }

  /** Each `window` rows ordered by table, so that a batch of one table's rows gets full */
  private def byTable(
      rows: Iterator[(String, Array[Any])],
      window: Int
  ): Iterator[(String, Array[Any])] =
    if initialOrders == 0 then
      rows
    else
      rows.grouped(window).flatMap(_.sortBy(_._1))

end O1Workload

/** Digits of each literal kind of the workload's statements */
case class O1Widths(key: Int, warehouse: Int, district: Int, customer: Int, item: Int):
  val quantity: Int  = 2
  val amount: Int    = 6
  val history: Int   = 18
  val lineCount: Int = 2

object O1Widths:
  // 18 digits: the plan cache's probe changes each digit of a shape's first statement (8 to 9), and
  // a 19-digit id past Long.MaxValue would make the Payment shape uncacheable for that client
  val historyIds: Long = 1000000000000000000L

object O1Workload:
  /**
    * Runs `write` on each batch with `threads` threads. The batches are in no order, so they must
    * not write the same row
    */
  def loadInParallel(batches: Iterator[(String, Seq[Array[Any]])], threads: Int)(
      write: (String, Seq[Array[Any]]) => Unit
  ): Unit =
    val error   = AtomicReference[Throwable]()
    val workers = (0 until threads).map { i =>
      val body: Runnable =
        () =>
          try
            var next = nextOf(batches)
            while error.get() == null && next.isDefined do
              next.foreach((table, rows) => write(table, rows))
              next = nextOf(batches)
          catch
            case e: Throwable =>
              error.compareAndSet(null, e)
      Thread(body, s"o1-load-${i}")
    }
    workers.foreach(_.start())
    workers.foreach(_.join())
    Option(error.get()).foreach(e => throw e)

  private def nextOf[A](it: Iterator[A]): Option[A] = it.synchronized(it.nextOption())

  /** Read and Update, or NewOrder and Payment */
  private val kindsPerWorkload = 2

  val districts: Int = 10

  /** The first order id that a NewOrder of each district takes */
  val firstOrderId: Long = 3001L

  val valueBytes: Int  = 1000
  private val alphabet = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789"

  /** The digits of the largest value in [0, n] */
  def digits(n: Long): Int = n.toString.length

  /** A YCSB value: letters and digits, so every value has the same statement shape in Wvlet */
  def value(rnd: Random): String =
    val a = new Array[Char](valueBytes)
    var i = 0
    while i < a.length do
      a(i) = alphabet.charAt(rnd.nextInt(alphabet.length))
      i += 1
    String(a)

  private def pad(n: Int): String = "x" * n

  /**
    * The tables of both workloads, for the OLTP connector's schema and for PostgreSQL. Every key is
    * the table's primary key, of one or several columns
    */
  val ddl: String =
    """create table usertable (ycsb_key bigint primary key, field0 text);
      |create table warehouse (w_id bigint primary key, w_ytd bigint, w_tax bigint, w_data text);
      |create table district (d_w_id bigint, d_id bigint, d_next_o_id bigint, d_ytd bigint,
      |  d_tax bigint, d_data text, primary key (d_w_id, d_id));
      |create table customer (c_w_id bigint, c_d_id bigint, c_id bigint, c_balance bigint,
      |  c_ytd_payment bigint, c_payment_cnt bigint, c_data text, primary key (c_w_id, c_d_id, c_id));
      |create table item (i_id bigint primary key, i_price bigint, i_data text);
      |create table stock (s_w_id bigint, s_i_id bigint, s_quantity bigint, s_ytd bigint,
      |  s_order_cnt bigint, s_data text, primary key (s_w_id, s_i_id));
      |create table orders (o_w_id bigint, o_d_id bigint, o_id bigint, o_c_id bigint,
      |  o_ol_cnt bigint, primary key (o_w_id, o_d_id, o_id));
      |create table new_order (no_w_id bigint, no_d_id bigint, no_o_id bigint,
      |  primary key (no_w_id, no_d_id, no_o_id));
      |create table order_line (ol_w_id bigint, ol_d_id bigint, ol_o_id bigint, ol_number bigint,
      |  ol_i_id bigint, ol_quantity bigint, ol_amount bigint,
      |  primary key (ol_w_id, ol_d_id, ol_o_id, ol_number));
      |create table history (h_w_id bigint, h_d_id bigint, h_c_id bigint, h_id bigint,
      |  h_amount bigint, primary key (h_w_id, h_d_id, h_c_id, h_id));
      |""".stripMargin

  /** Table names in `ddl` order */
  val tables: Seq[String] = Seq(
    "usertable",
    "warehouse",
    "district",
    "customer",
    "item",
    "stock",
    "orders",
    "new_order",
    "order_line",
    "history"
  )

end O1Workload
