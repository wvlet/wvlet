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
package wvlet.lang.cli

import wvlet.lang.api.StatusCode
import wvlet.lang.engine.vector.ValueOps
import wvlet.uni.weaver.Weaver

import scala.collection.immutable.ListMap

/**
  * The output formats of `wvlet store changes`: flat JSON lines (`jsonl`), one object per changed
  * row with the row's columns and the change columns, or Debezium-style envelopes (`debezium`)
  */
enum WvletChangeFormat:
  case Jsonl
  case Debezium

object WvletChangeFormat:
  /** The change columns `changes()` adds after the table's columns */
  val changeColumns: Seq[String] = Seq(
    "_change",
    "_version",
    "_tx_ordinal",
    "_tx_id",
    "_author",
    "_time"
  )

  /** The format named `name` (`jsonl` or `debezium`) */
  def of(name: String): WvletChangeFormat =
    name.toLowerCase match
      case "jsonl" =>
        Jsonl
      case "debezium" =>
        Debezium
      case other =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"wvlet store changes writes --format jsonl or debezium, not ${other}")

  private val codec = summon[Weaver[ListMap[String, Any]]]

  /**
    * The rows of `changes()`, split into its transactions: runs of one `_version` and `_tx_ordinal`
    */
  def transactions(rows: Seq[ListMap[String, Any]]): Seq[Seq[ListMap[String, Any]]] =
    def txOf(r: ListMap[String, Any]) = (r.get("_version"), r.get("_tx_ordinal"))
    rows.foldLeft(Vector.empty[Vector[ListMap[String, Any]]]) { (txs, r) =>
      txs.lastOption match
        case Some(last) if txOf(last.head) == txOf(r) =>
          txs.init :+ (last :+ r)
        case _ =>
          txs :+ Vector(r)
    }

  /** The lines of `rows`, the rows of `changes()` on `table` of `database`, in format `format` */
  def lines(
      format: WvletChangeFormat,
      database: String,
      table: String,
      rows: Seq[ListMap[String, Any]]
  ): Seq[String] =
    format match
      case Jsonl =>
        rows.map(codec.toJson(_))
      case Debezium =>
        debezium(database, table, rows).map(codec.toJson(_))

  /**
    * Debezium-style envelopes of the rows of `changes()`: `op` is `c` for an insert, `d` for a
    * delete, and `u` for an `update_before` row and the `update_after` row right after it; `before`
    * and `after` hold the row's columns, null on the side that has none; `source` names the
    * database, the table, and the transaction; `ts_ms` is the commit time, so a replay writes the
    * same envelopes
    */
  def debezium(
      database: String,
      table: String,
      rows: Seq[ListMap[String, Any]]
  ): Seq[ListMap[String, Any]] =
    def columns(r: ListMap[String, Any]): ListMap[String, Any] = r.filterNot((k, _) =>
      changeColumns.contains(k)
    )
    def envelope(op: String, r: ListMap[String, Any], before: Any, after: Any) =
      val millis = timeMillis(r.getOrElse("_time", null))
      ListMap[String, Any](
        "before" -> before,
        "after"  -> after,
        "op"     -> op,
        "source" ->
          ListMap[String, Any](
            "db"         -> database,
            "table"      -> table,
            "version"    -> r.getOrElse("_version", null),
            "tx_ordinal" -> r.getOrElse("_tx_ordinal", null),
            "tx_id"      -> r.getOrElse("_tx_id", null),
            "author"     -> r.getOrElse("_author", null),
            "ts_ms"      -> millis
          ),
        "ts_ms" -> millis
      )
    // The after row of the same transaction right after a before row
    def pairs(before: ListMap[String, Any], after: ListMap[String, Any]): Boolean =
      after.getOrElse("_change", null) == "update_after" &&
        Seq("_version", "_tx_ordinal").forall(k => before.get(k) == after.get(k))
    val out = Seq.newBuilder[ListMap[String, Any]]
    var i   = 0
    while i < rows.size do
      val r = rows(i)
      r.getOrElse("_change", null) match
        case "update_before" if i + 1 < rows.size && pairs(r, rows(i + 1)) =>
          out += envelope("u", r, columns(r), columns(rows(i + 1)))
          i += 2
        case "delete" | "update_before" =>
          out += envelope("d", r, columns(r), null)
          i += 1
        case "insert" | "update_after" =>
          out += envelope("c", r, null, columns(r))
          i += 1
        case other =>
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(
              s"--format debezium writes the row changes of a table, not a change ${other}"
            )
    out.result()

  end debezium

  // A commit time as `changes()` returns it (a timestamp string, or microseconds) in milliseconds
  private def timeMillis(t: Any): Any =
    t match
      case s: String =>
        ValueOps.parseTimestampTz(s) / 1000L
      case n: Long =>
        n / 1000L
      case _ =>
        null

end WvletChangeFormat
