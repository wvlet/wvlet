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
package wvlet.lang.connector

import wvlet.lang.model.DataType
import wvlet.uni.json.JSON

/**
  * A table of a [[KeyedTableStore]]: rows keyed by the `key` columns, in key order, with a
  * secondary index on each column of `indexes`
  */
case class KeyedTable(
    name: String,
    columns: Seq[(String, DataType)],
    key: Seq[String],
    indexes: Seq[String] = Nil
):
  def withName(n: String): KeyedTable                     = copy(name = n)
  def withColumns(c: Seq[(String, DataType)]): KeyedTable = copy(columns = c)
  def withKey(k: Seq[String]): KeyedTable                 = copy(key = k)
  def withIndexes(i: Seq[String]): KeyedTable             = copy(indexes = i)
  def noIndexes(): KeyedTable                             = copy(indexes = Nil)

  /** A row of this table, its values in column order, as a JSON object string */
  def rowJson(row: Array[Any]): String = KeyedTable.rowJson(columns.map(_._1), row)

object KeyedTable:
  /** A row of a keyed table as a JSON object string of `columns` */
  def rowJson(columns: Seq[String], row: Array[Any]): String =
    JSON.JSONObject(columns.zip(row).map((c, v) => c -> jsonOf(v))).toJSON

  private def jsonOf(v: Any): JSON.JSONValue =
    v match
      case null =>
        JSON.JSONNull()
      case l: Long =>
        JSON.JSONLong(l)
      case i: Int =>
        JSON.JSONLong(i.toLong)
      case d: Double =>
        JSON.JSONDouble(d)
      case b: Boolean =>
        JSON.JSONBoolean(b)
      case other =>
        JSON.JSONString(other.toString)

/** One end of a key range: a value of the key column after the fixed prefix */
case class KeyBound(value: Any, inclusive: Boolean)

/**
  * The rows of a scan by key: those whose leading key columns equal `prefix`, and whose next key
  * column is within `lower` and `upper` when given. Values are Scala values of the column types
  * (Long, Int, Double, Boolean, String). The default scans the whole table
  */
case class KeyBounds(
    prefix: Seq[Any] = Nil,
    lower: Option[KeyBound] = None,
    upper: Option[KeyBound] = None
):
  def withPrefix(p: Seq[Any]): KeyBounds = copy(prefix = p)
  def withLower(b: KeyBound): KeyBounds  = copy(lower = Some(b))
  def noLower(): KeyBounds               = copy(lower = None)
  def withUpper(b: KeyBound): KeyBounds  = copy(upper = Some(b))
  def noUpper(): KeyBounds               = copy(upper = None)
  def isAll: Boolean                     = prefix.isEmpty && lower.isEmpty && upper.isEmpty

object KeyBounds:
  val all: KeyBounds = KeyBounds()

/**
  * Keyed tables a connector stores transactionally (an OLTP store). Queries reach them through
  * transactions that read one version; the runner uses only this interface, so main code never
  * depends on the store's module
  */
trait KeyedTableStore:
  def tables: Seq[KeyedTable]

  def table(name: String): Option[KeyedTable] = tables.find(_.name.equalsIgnoreCase(name))

  /** A transaction reading the store's latest version */
  def begin(): KeyedTransaction

/**
  * A transaction of a [[KeyedTableStore]]. Rows are arrays in column order. Reads see the
  * transaction's own writes. Not thread-safe
  */
trait KeyedTransaction extends AutoCloseable:
  /** The version the transaction reads */
  def readVersion: Long

  /** The rows within `bounds`, in key order */
  def scan(table: String, bounds: KeyBounds = KeyBounds.all): Iterator[Array[Any]]

  /** The row with key `key`, given in key order, if any. Records a read of that key only */
  def get(table: String, key: Seq[Any]): Option[Array[Any]]

  /**
    * `key` as the table stores it: values that differ may be one key, such as 1.2 and 1.4 of an
    * integer column
    */
  def storedKey(table: String, key: Seq[Any]): Seq[Any]

  /** Whether the transaction has written anything yet */
  def hasWrites: Boolean

  /** Whether the transaction has written or deleted the row with key `key`, given in key order */
  def hasWritten(table: String, key: Seq[Any]): Boolean

  /** The rows whose indexed `column` equals `value` */
  def lookup(table: String, column: String, value: Any): Iterator[Array[Any]]

  /** Insert or replace a row */
  def put(table: String, row: Array[Any]): Unit

  /** Delete the row with key `key`, given in key order, if any */
  def delete(table: String, key: Seq[Any]): Unit

  /**
    * Commit the writes and return the commit's version. A conflict with a concurrent commit, or a
    * read version the store no longer keeps, fails with `COMMIT_CONFLICT` or `VERSION_EXPIRED`
    */
  def commit(): Long

  /** Discard the writes */
  def rollback(): Unit

  override def close(): Unit = rollback()

end KeyedTransaction
