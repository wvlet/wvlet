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
package wvlet.lang.oltp.pg

import wvlet.lang.oltp.Bytes
import wvlet.lang.oltp.Transaction

/** The rows and command tag of a statement */
private[pg] case class PgResult(fields: Seq[PgField], rows: Seq[Array[Any]], tag: String)

/** Runs table statements in an OLTP transaction */
private[pg] object PgExecutor:
  /** The columns a statement returns, or None when it returns no rows */
  def fields(stmt: PgStatement): Option[Seq[PgField]] =
    stmt match
      case s: PgStatement.Select =>
        Some(s.items.map((name, tpe, _) => PgField(name, tpe)))
      case _ =>
        None

  /** Runs `stmt`; `t` opens the session's transaction on first use */
  def run(stmt: PgStatement, t: => Transaction, params: IndexedSeq[Any]): PgResult =
    val needed = stmt.paramCount
    if needed > params.size then
      throw PgError(SqlState.UndefinedParameter, s"there is no parameter $$${params.size + 1}")
    stmt match
      case s: PgStatement.Select =>
        select(s, t, params)
      case PgStatement.Insert(table, rows) =>
        val tx = t
        rows.foreach { exprs =>
          val values =
            Array.tabulate[Any](exprs.length) { i =>
              table.columns(i).tpe.coerce(exprs(i).eval(null, params))
            }
          val key = values(table.keyIndex)
          if key == null then
            throw PgError(
              SqlState.NotNullViolation,
              s"null value in column \"${table.primaryKey}\" of relation \"${table
                  .name}\" violates not-null constraint"
            )
          val pk = table.encodeKey(key)
          if table.table.get(tx, pk).isDefined then
            throw PgError(
              SqlState.UniqueViolation,
              s"duplicate key value violates unique constraint \"${table.name}_pkey\""
            )
          table.table.upsert(tx, pk, table.encodeRow(values))
        }
        PgResult(Nil, Nil, s"INSERT 0 ${rows.size}")
      case PgStatement.Update(table, sets, keyExpr) =>
        val tx = t
        val n  =
          keyOf(table, keyExpr, params) match
            case None =>
              0
            case Some(pk) =>
              table.table.get(tx, pk) match
                case None =>
                  0
                case Some(row) =>
                  val old     = table.decodeRow(pk, row)
                  val updated = old.clone()
                  sets.foreach { (i, e) =>
                    updated(i) = table.columns(i).tpe.coerce(e.eval(old, params))
                  }
                  table.table.upsert(tx, pk, table.encodeRow(updated))
                  1
        PgResult(Nil, Nil, s"UPDATE ${n}")
      case PgStatement.Delete(table, keyExpr) =>
        val tx = t
        val n  =
          keyOf(table, keyExpr, params) match
            case Some(pk) if table.table.get(tx, pk).isDefined =>
              table.table.delete(tx, pk)
              1
            case _ =>
              0
        PgResult(Nil, Nil, s"DELETE ${n}")
      case other =>
        throw PgError(SqlState.InternalError, s"Not a table statement: ${other}")
    end match

  end run

  /** The encoded primary key that `e` names, or None for NULL, which matches no row */
  private def keyOf(table: PgTable, e: PgExpr, params: IndexedSeq[Any]): Option[Bytes] = Option(
    table.columns(table.keyIndex).tpe.coerce(e.eval(null, params))
  ).map(table.encodeKey)

  private def select(s: PgStatement.Select, t: => Transaction, params: IndexedSeq[Any]): PgResult =
    val fields = s.items.map((name, tpe, _) => PgField(name, tpe))
    val limit  = s.limit.map(_.max(0L).min(Int.MaxValue.toLong).toInt).getOrElse(Int.MaxValue)
    val source: Seq[Array[Any]] =
      s.table match
        case None =>
          Seq(Array.empty[Any])
        case Some(table) =>
          val tx     = t
          val prefix = table.table.prefix
          s.where match
            case PgWhere.All =>
              if limit == 0 then
                Nil
              else
                tx.scanPrefix(prefix, limit)
                  .map((k, v) => table.decodeRow(k.slice(prefix.length, k.length), v))
            case PgWhere.Key(e) =>
              keyOf(table, e, params)
                .flatMap(pk => table.table.get(tx, pk).map(table.decodeRow(pk, _)))
                .toSeq
            case PgWhere.Index(col, e) =>
              val tpe = table.columns(col).tpe
              Option(tpe.coerce(e.eval(null, params)))
                .toSeq
                .flatMap { v =>
                  table
                    .indexOf(col)
                    .lookup(tx, PgCodec.indexValue(tpe, v))
                    .flatMap(pk => table.table.get(tx, pk).map(table.decodeRow(pk, _)))
                }
    val rows = source
      .take(limit)
      .map { row =>
        Array.tabulate[Any](s.items.size) { i =>
          val (_, tpe, e) = s.items(i)
          tpe.coerce(e.eval(row, params))
        }
      }
    PgResult(fields, rows, s"SELECT ${rows.size}")

  end select

end PgExecutor
