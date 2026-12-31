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
package wvlet.lang.embedded

import wvlet.lang.runner.TableRows
import wvlet.uni.weaver.Weaver

import scala.collection.immutable.ListMap
import scala.jdk.CollectionConverters.*

/**
  * A result column
  *
  * @param typeName
  *   the Wvlet type name, e.g. `long`, `double`, `string`, `decimal(15,2)`, `date`
  */
case class WvletEmbedColumn(name: String, typeName: String)

/**
  * Rows of a query run by [[WvletEmbed]]. Values are `java.lang.Long` for integers,
  * `java.lang.Double` for floating-point numbers, `java.lang.Boolean`, and `String` for strings;
  * decimals, dates, and timestamps are strings, so no precision is lost; arrays are `Seq`s and maps
  * `Map`s; NULL is `null`.
  */
case class WvletEmbedResult(columns: IndexedSeq[WvletEmbedColumn], rows: IndexedSeq[WvletEmbedRow]):
  /** The rows as a Java list */
  def rowList: java.util.List[WvletEmbedRow] = rows.asJava

  /** The number of rows */
  def rowCount: Int = rows.size

  /** The number of columns */
  def columnCount: Int = columns.size

  /** The name of the column at `index` (0-based) */
  def columnName(index: Int): String = columns(index).name

  /** The Wvlet type name of the column at `index` (0-based) */
  def columnType(index: Int): String = columns(index).typeName

  /** The value at (`row`, `column`), both 0-based; `null` for NULL */
  def get(row: Int, column: Int): Any = rows(row)(column)

  /** A cursor over the rows, as [[WvletEmbed.openQuery]] returns; closing it releases nothing */
  def cursor: WvletEmbedCursor = WvletEmbedCursor(columns, rows.iterator, () => ())

  /**
    * The result as JSON: `{"columns":[{"name":..,"type":..},...],"rows":[[v1,v2,...],...]}`, with
    * values as described in [[WvletEmbedResult]]. JSON has no NaN and infinity: they are the
    * strings `"NaN"`, `"Infinity"`, and `"-Infinity"`. The C and SDK bindings return this document
    */
  def toJson: String = WvletEmbedResult
    .jsonCodec
    .toJson(
      ListMap(
        "columns" -> columns.map(c => ListMap("name" -> c.name, "type" -> c.typeName)),
        "rows"    -> rows.map(_.values.map(WvletEmbedResult.jsonValue))
      )
    )

end WvletEmbedResult

object WvletEmbedResult:
  private val jsonCodec = summon[Weaver[ListMap[String, Any]]]

  /** The value with NaN and infinities as text, for which the JSON codec would write null */
  private[lang] def jsonValue(v: Any): Any =
    v match
      case d: Double if d.isNaN || d.isInfinite =>
        d.toString
      case f: Float if f.isNaN || f.isInfinite =>
        f.toString
      case xs: Seq[?] =>
        xs.map(jsonValue)
      case m: Map[?, ?] =>
        // Keeps the class of the map: a ListMap of many keys is slow to build
        m.map((k, x) => jsonValue(k) -> jsonValue(x))
      case other =>
        other

  /** A result with no columns and no rows */
  val empty: WvletEmbedResult = WvletEmbedResult(IndexedSeq.empty, IndexedSeq.empty)

  /** A result of `rows`, whose values are in the order of `columns` */
  def of(
      columns: IndexedSeq[WvletEmbedColumn],
      rows: IndexedSeq[IndexedSeq[Any]]
  ): WvletEmbedResult =
    lazy val positions = ColumnPositions(columns)
    WvletEmbedResult(
      columns,
      rows.map {
        case r: WvletEmbedRow =>
          r
        case values =>
          WvletEmbedRow(positions, values)
      }
    )

  private[embedded] def fromTableRows(t: TableRows): WvletEmbedResult = of(
    WvletEmbed.columnsOf(t.schema),
    t.valueRows.toIndexedSeq
  )

end WvletEmbedResult
