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

import wvlet.lang.oltp.bench.O1Txn
import wvlet.lang.oltp.bench.O1Workload

import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.ResultSet
import scala.collection.mutable

/**
  * TPC-C NewOrder and Payment as SQL over JDBC against PostgreSQL. The statements are the ones the
  * O1 results were measured with: point selects, inserts, and updates by the full primary key, with
  * no CASE or RETURNING, so NewOrder reads each district and stock row and then writes it, as the
  * usual TPC-C implementations do.
  */
class PgTpcc(c: Connection):
  private val prepared = mutable.HashMap.empty[String, PreparedStatement]

  private def ps(sql: String, args: Long*): PreparedStatement =
    val p = prepared.getOrElseUpdate(sql, c.prepareStatement(sql))
    args.zipWithIndex.foreach((v, i) => p.setLong(i + 1, v))
    p

  private def one(sql: String, args: Long*): ResultSet =
    val rs = ps(sql, args*).executeQuery()
    if !rs.next() then
      throw IllegalStateException(s"No row: ${sql} ${args.mkString(",")}")
    rs

  private def update(sql: String, args: Long*): Unit = ps(sql, args*).executeUpdate()

  /** Runs one transaction and commits it; a serialization failure propagates */
  def run(txn: O1Txn): Unit =
    txn match
      case O1Txn.NewOrder(w, d, cId, lines) =>
        val dRs = one("select d_next_o_id, d_tax from district where d_w_id = ? and d_id = ?", w, d)
        val oId = dRs.getLong(1)
        val dTax = dRs.getLong(2)
        dRs.close()
        update("update district set d_next_o_id = ? where d_w_id = ? and d_id = ?", oId + 1, w, d)
        val wRs  = one("select w_tax from warehouse where w_id = ?", w)
        val wTax = wRs.getLong(1)
        wRs.close()
        one(
          "select c_balance, c_data from customer where c_w_id = ? and c_d_id = ? and c_id = ?",
          w,
          d,
          cId
        ).close()
        update(
          "insert into orders (o_w_id, o_d_id, o_id, o_c_id, o_ol_cnt) values (?, ?, ?, ?, ?)",
          w,
          d,
          oId,
          cId,
          lines.size.toLong
        )
        update("insert into new_order (no_w_id, no_d_id, no_o_id) values (?, ?, ?)", w, d, oId)
        lines
          .zipWithIndex
          .foreach { case ((i, q), k) =>
            val iRs   = one("select i_price from item where i_id = ?", i)
            val price = iRs.getLong(1)
            iRs.close()
            val sRs = one(
              "select s_quantity, s_ytd, s_order_cnt from stock where s_w_id = ? and s_i_id = ?",
              w,
              i
            )
            val r          = sRs.getLong(1) - q
            val (ytd, cnt) = (sRs.getLong(2), sRs.getLong(3))
            sRs.close()
            update(
              "update stock set s_quantity = ?, s_ytd = ?, s_order_cnt = ? " +
                "where s_w_id = ? and s_i_id = ?",
              if r >= 10 then
                r
              else
                r + 91
              ,
              ytd + q,
              cnt + 1,
              w,
              i
            )
            update(
              "insert into order_line (ol_w_id, ol_d_id, ol_o_id, ol_number, ol_i_id, " +
                "ol_quantity, ol_amount) values (?, ?, ?, ?, ?, ?, ?)",
              w,
              d,
              oId,
              k + 1L,
              i,
              q,
              q * price * (10000 + wTax + dTax)
            )
          }
      case O1Txn.Payment(w, d, cId, a, h) =>
        update("update warehouse set w_ytd = w_ytd + ? where w_id = ?", a, w)
        update("update district set d_ytd = d_ytd + ? where d_w_id = ? and d_id = ?", a, w, d)
        update(
          "update customer set c_balance = c_balance - ?, c_ytd_payment = c_ytd_payment + ?, " +
            "c_payment_cnt = c_payment_cnt + 1 where c_w_id = ? and c_d_id = ? and c_id = ?",
          a,
          a,
          w,
          d,
          cId
        )
        update(
          "insert into history (h_w_id, h_d_id, h_c_id, h_id, h_amount) values (?, ?, ?, ?, ?)",
          w,
          d,
          cId,
          h,
          a
        )
      case other =>
        throw IllegalArgumentException(s"Not a TPC-C transaction: ${other}")
    end match
    c.commit()

  end run

end PgTpcc

object PgTpcc:
  /** Loads the workload's initial rows in batches, committing each */
  def load(c: Connection, workload: O1Workload): Unit =
    c.setAutoCommit(false)
    workload.initialRows().foreach((table, rows) => insert(c, table, rows))

  /** Inserts and commits one batch of rows; `c` is not in autocommit */
  def insert(c: Connection, table: String, rows: Seq[Array[Any]]): Unit =
    val p = c.prepareStatement(
      s"insert into ${table} values (${Seq.fill(rows.head.length)("?").mkString(", ")})"
    )
    rows.foreach { r =>
      r.zipWithIndex
        .foreach {
          case (v: Long, i) =>
            p.setLong(i + 1, v)
          case (v, i) =>
            p.setString(i + 1, v.toString)
        }
      p.addBatch()
    }
    p.executeBatch()
    p.close()
    c.commit()

  /** TPC-C consistency condition 1: each warehouse's YTD is the sum of its districts' YTDs */
  def consistent(c: Connection, warehouses: Int): Boolean =
    val t = PgTpcc(c)
    (1L to warehouses).forall { w =>
      val ytd = t.one("select w_ytd from warehouse where w_id = ?", w).getLong(1)
      val ds  = (1L to O1Workload.districts).map(d =>
        t.one("select d_ytd from district where d_w_id = ? and d_id = ?", w, d).getLong(1)
      )
      c.commit()
      ytd == ds.sum
    }

end PgTpcc
