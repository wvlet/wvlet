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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.connector.Connector
import wvlet.lang.connector.ConnectorFactory
import wvlet.lang.connector.KeyedTableStore
import wvlet.lang.connector.KeyedTransaction
import wvlet.lang.runner.QueryExecutor
import wvlet.lang.runner.ThreadManager
import wvlet.lang.runner.WvletScriptRunner
import wvlet.lang.runner.WvletScriptRunnerConfig
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.lang.oltp.bench.O1Txn
import wvlet.lang.oltp.bench.O1Widths

/** One try of a transaction: whether it committed, and whether it ran a cached Wvlet plan */
case class O1Attempt(committed: Boolean, cachedPlan: Option[Boolean] = None)

/** A client session of one benchmark thread. Not thread-safe: each thread has its own */
trait O1Client extends AutoCloseable:
  /** Runs `txn` once; a conflict or serialization failure returns `committed = false` */
  def attempt(txn: O1Txn): O1Attempt

  override def close(): Unit = ()

object O1Client:
  /** Whether `e` or one of its causes is an OLTP conflict that the client should retry */
  def isConflict(e: Throwable): Boolean = Iterator
    .iterate(e)(_.getCause)
    .takeWhile(_ != null)
    .take(16)
    .exists {
      case w: WvletLangException =>
        w.statusCode == StatusCode.COMMIT_CONFLICT || w.statusCode == StatusCode.VERSION_EXPIRED
      case _ =>
        false
    }

/**
  * Wvlet statement text of each transaction: one statement for a YCSB read or update, one
  * `transaction { … }` block for NewOrder and Payment. With `fixedWidth`, numbers are zero-padded
  * to the workload's widths, so that every statement of a kind (and line count) has one shape for
  * the plan cache; without it, a value of another number of digits is another shape
  */
class O1Statements(connector: String, widths: O1Widths, fixedWidth: Boolean):
  private def n(v: Long, width: Int): String =
    if fixedWidth then
      String.format(s"%0${width}d", v)
    else
      v.toString

  private def t(table: String) = s"${connector}.${table}"

  def of(txn: O1Txn): String =
    txn match
      case O1Txn.Read(k) =>
        s"from ${t("usertable")} where ycsb_key = ${n(k, widths.key)} select field0"
      case O1Txn.Update(k, v) =>
        s"from ${t("usertable")} where ycsb_key = ${n(k, widths.key)} update field0 = '${v}'"
      case O1Txn.NewOrder(w0, d0, c0, lines) =>
        val w        = n(w0, widths.warehouse)
        val d        = n(d0, widths.district)
        val c        = n(c0, widths.customer)
        val district = s"from ${t("district")} where d_w_id = ${w} and d_id = ${d}"
        val stock    = lines.map { (i0, q0) =>
          val i = n(i0, widths.item)
          val q = n(q0, widths.quantity)
          s"""  from ${t("stock")} where s_w_id = ${w} and s_i_id = ${i}
             |  update s_quantity = if s_quantity - ${q} >= 10 then s_quantity - ${q} else s_quantity - ${q} + 91,
             |    s_ytd = s_ytd + ${q}, s_order_cnt = s_order_cnt + 1
             |""".stripMargin
        }
        val lineRows = lines
          .zipWithIndex
          .map { case ((i, q), k) =>
            s"[${n(k + 1, widths.lineCount)}, ${n(i, widths.item)}, ${n(q, widths.quantity)}]"
          }
          .mkString(", ")
        val itemIds = lines.map((i, _) => n(i, widths.item)).mkString(", ")
        s"""transaction {
           |  ${district}
           |  update d_next_o_id = d_next_o_id + 1
           |  from ${t("customer")} where c_w_id = ${w} and c_d_id = ${d} and c_id = ${c}
           |  select c_balance, c_data
           |  ${district}
           |  select d_w_id as o_w_id, d_id as o_d_id, d_next_o_id - 1 as o_id, ${c} as o_c_id,
           |    ${n(lines.size, widths.lineCount)} as o_ol_cnt
           |  append to ${t("orders")}
           |  ${district}
           |  select d_w_id as no_w_id, d_id as no_d_id, d_next_o_id - 1 as no_o_id
           |  append to ${t("new_order")}
           |${stock.mkString}  from [${lineRows}] as l(ol_number, ol_i_id, ol_quantity)
           |  join { from ${t("item")} where i_id in (${itemIds}) } as i on i.i_id = l.ol_i_id
           |  cross join { ${district} } as d
           |  cross join { from ${t("warehouse")} where w_id = ${w} } as w
           |  select d.d_w_id as ol_w_id, d.d_id as ol_d_id, d.d_next_o_id - 1 as ol_o_id,
           |    l.ol_number, l.ol_i_id, l.ol_quantity,
           |    l.ol_quantity * i.i_price * (10000 + w.w_tax + d.d_tax) as ol_amount
           |  append to ${t("order_line")}
           |}""".stripMargin
      case O1Txn.Payment(w0, d0, c0, a0, h0) =>
        val w = n(w0, widths.warehouse)
        val d = n(d0, widths.district)
        val c = n(c0, widths.customer)
        val a = n(a0, widths.amount)
        s"""transaction {
           |  from ${t("warehouse")} where w_id = ${w}
           |  update w_ytd = w_ytd + ${a}
           |  from ${t("district")} where d_w_id = ${w} and d_id = ${d}
           |  update d_ytd = d_ytd + ${a}
           |  from ${t("customer")} where c_w_id = ${w} and c_d_id = ${d} and c_id = ${c}
           |  update c_balance = c_balance - ${a}, c_ytd_payment = c_ytd_payment + ${a},
           |    c_payment_cnt = c_payment_cnt + 1
           |  append to ${t("history")} {
           |    from [[${w}, ${d}, ${c}, ${n(h0, widths.history)}, ${a}]]
           |    as h(h_w_id, h_d_id, h_c_id, h_id, h_amount)
           |  }
           |}""".stripMargin

end O1Statements

/**
  * Runs each transaction as Wvlet statement text through a [[WvletScriptRunner]], the path of the
  * CLI, REPL, and server, with its plan cache. Each client has its own runner, query executor, and
  * engine session (a session runs one `transaction { … }` block at a time), all on one shared OLTP
  * connector
  */
class WvletO1Client(
    workEnv: WorkEnv,
    oltp: ConnectorConfig,
    shared: Connector,
    statements: O1Statements,
    planCache: Boolean
) extends O1Client:
  private val profile  = Profile("o1", Seq(ConnectorConfig(name = "wvlet", `type` = "wvlet"), oltp))
  private val provider = ConnectorProvider(
    workEnv,
    ConnectorProvider.defaultFactories.filterNot(_.connectorType == "oltp") :+
      WvletO1Client.SharedFactory(shared)
  )

  private val threads = ThreadManager()
  val runner          = WvletScriptRunner(
    workEnv,
    WvletScriptRunnerConfig(
      interactive = false,
      profile = profile,
      catalog = None,
      schema = None,
      precompileSourcePaths = false
    ).withPlanCache(planCache),
    QueryExecutor(provider, profile, workEnv),
    threads
  )

  /** Runs one statement and returns its result, throwing its error */
  def run(query: String): wvlet.lang.runner.QueryResult =
    val r =
      runner.runStatement(QueryRequest(query = query, isDebugRun = false))(using
        QueryProgressMonitor.noOp
      )
    r.getError.foreach(e => throw e)
    r

  override def attempt(txn: O1Txn): O1Attempt =
    val hits      = runner.cachedPlanHits
    val committed =
      try
        run(statements.of(txn))
        true
      catch
        case e: Throwable if O1Client.isConflict(e) =>
          false
    O1Attempt(committed, Some(runner.cachedPlanHits > hits))

  override def close(): Unit =
    try
      runner.close()
    finally
      threads.close()
      provider.close()

end WvletO1Client

object WvletO1Client:
  /** Hands every client's provider the one OLTP connector, which only its owner closes */
  class SharedFactory(shared: Connector) extends ConnectorFactory:
    override def connectorType: String                                        = "oltp"
    override def isEngine: Boolean                                            = false
    override def create(config: ConnectorConfig, workEnv: WorkEnv): Connector =
      new Connector:
        override def name          = shared.name
        override def connectorType = shared.connectorType
        override def catalog       = shared.catalog
        override def keyedTables   = shared.keyedTables
        override def close(): Unit = ()

/**
  * Runs the same transactions through the keyed-table transaction API of the OLTP connector, with
  * the reads and writes the Wvlet statements make: what Wvlet costs over calling the store directly
  */
class ApiO1Client(store: KeyedTableStore) extends O1Client:
  private def get(t: KeyedTransaction, table: String, key: Any*): Array[Any] = t
    .get(table, key)
    .getOrElse(throw IllegalStateException(s"No ${table} row ${key.mkString(",")}"))

  private def long(row: Array[Any], i: Int): Long = row(i).asInstanceOf[Long]

  override def attempt(txn: O1Txn): O1Attempt =
    val t = store.begin()
    try
      txn match
        case O1Txn.Read(k) =>
          get(t, "usertable", k)
        case O1Txn.Update(k, v) =>
          val r = get(t, "usertable", k)
          r(1) = v
          t.put("usertable", r)
        case O1Txn.NewOrder(w, d, c, lines) =>
          val dRow = get(t, "district", w, d)
          val oId  = long(dRow, 2)
          dRow(2) = oId + 1
          t.put("district", dRow)
          get(t, "customer", w, d, c)
          // `append` without `on` checks that each new key is free, as the Wvlet statement does
          t.get("orders", Seq(w, d, oId))
          t.put("orders", Array[Any](w, d, oId, c, lines.size.toLong))
          t.get("new_order", Seq(w, d, oId))
          t.put("new_order", Array[Any](w, d, oId))
          val wTax = long(get(t, "warehouse", w), 2)
          lines
            .zipWithIndex
            .foreach { case ((i, q), k) =>
              val s = get(t, "stock", w, i)
              val r = long(s, 2) - q
              s(2) =
                if r >= 10 then
                  r
                else
                  r + 91
              s(3) = long(s, 3) + q
              s(4) = long(s, 4) + 1
              t.put("stock", s)
              val price = long(get(t, "item", i), 1)
              t.get("order_line", Seq(w, d, oId, k + 1L))
              t.put(
                "order_line",
                Array[Any](w, d, oId, k + 1L, i, q, q * price * (10000 + wTax + long(dRow, 4)))
              )
            }
        case O1Txn.Payment(w, d, c, a, h) =>
          val wRow = get(t, "warehouse", w)
          wRow(1) = long(wRow, 1) + a
          t.put("warehouse", wRow)
          val dRow = get(t, "district", w, d)
          dRow(3) = long(dRow, 3) + a
          t.put("district", dRow)
          val cRow = get(t, "customer", w, d, c)
          cRow(3) = long(cRow, 3) - a
          cRow(4) = long(cRow, 4) + a
          cRow(5) = long(cRow, 5) + 1
          t.put("customer", cRow)
          t.get("history", Seq(w, d, c, h))
          t.put("history", Array[Any](w, d, c, h, a))
      end match
      t.commit()
      O1Attempt(true)
    catch
      case e: Throwable if O1Client.isConflict(e) =>
        O1Attempt(false)
    finally
      t.rollback()
    end try

  end attempt

end ApiO1Client
