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

import wvlet.lang.api.StatusCode

import java.time.LocalDate
import scala.util.control.NonFatal

/** The positions and types of result columns by name, shared by the rows of a result */
private[lang] class ColumnPositions(columns: IndexedSeq[WvletEmbedColumn]) extends Serializable:
  private val byName: Map[String, Int] =
    columns.zipWithIndex.reverseIterator.map((c, i) => c.name -> i).toMap

  // Without parameters: decimal[10,2] is a decimal
  private val baseTypes: Array[String] = columns.map(_.typeName.takeWhile(_.isLetter)).toArray

  def apply(name: String): Int = byName.getOrElse(
    name,
    throw StatusCode
      .COLUMN_NOT_FOUND
      .newException(
        s"The result has no column '${name}'. Its columns: ${columns.map(_.name).mkString(", ")}"
      )
  )

  def baseType(index: Int): String = baseTypes(index)

  def describe(index: Int): String = s"Column '${columns(index).name}' (${columns(index).typeName})"

/**
  * A result row: its values by position, as [[WvletEmbedResult]] describes, and by column name.
  * When columns share a name, the name reads the first of them.
  *
  * A typed getter such as [[getLong]] fails with `INVALID_ARGUMENT` for a column of another type or
  * a value out of its range, instead of changing the value. Getters of objects return `null` for
  * NULL, and getters of primitives fail, so check [[isNull]] first
  */
class WvletEmbedRow private[lang] (
    positions: ColumnPositions,
    private[embedded] val values: IndexedSeq[Any]
) extends IndexedSeq[Any]
    with WvletEmbedRowCompat
    with Serializable:
  import WvletEmbedRow.*

  override def length: Int             = values.length
  override def apply(i: Int): Any      = values(i)
  override def iterator: Iterator[Any] = values.iterator

  /** The value at `index` (0-based), or `null` for NULL */
  def get(index: Int): Any = values(index)

  /** The value of `column`, or `null` for NULL */
  def get(column: String): Any = values(positions(column))

  def isNull(column: String): Boolean = get(column) == null

  /** The value as text; arrays and maps have none */
  def getString(column: String): String =
    get(column) match
      case null =>
        null
      case _: (Iterable[?] | Array[?]) =>
        throw unreadable(positions(column), "a string")
      case v =>
        v.toString

  /** The value of an integer column, or a whole number of a decimal column */
  def getLong(column: String): Long = primitive(column, "a long", ExactNumbers)(toLong)

  /** The value of an integer column, or a whole number of a decimal column */
  def getInt(column: String): Int =
    primitive(column, "an int", ExactNumbers)(v => Math.toIntExact(toLong(v)))

  /** The double nearest to the value of a floating-point, integer, or decimal column */
  def getDouble(column: String): Double =
    primitive(column, "a double", Numbers)(v => v.toString.toDouble)

  def getBoolean(column: String): Boolean =
    primitive(column, "a boolean", Booleans)(v => v.toString.toBoolean)

  /** The exact value of a decimal or integer column */
  def getBigDecimal(column: String): java.math.BigDecimal =
    read(column, "a decimal", ExactNumbers)(toDecimal)

  def getDate(column: String): LocalDate = read(column, "a date", Dates)(v => dateOf(v.toString))

  /** The value of `column`, whose type is one of `types`, by `convert`, or null for NULL */
  private[embedded] def read[A](column: String, target: String, types: Set[String])(
      convert: Any => A
  ): A =
    val index = positions(column)
    val v     = values(index)
    if v == null then
      null.asInstanceOf[A]
    else if !types.contains(positions.baseType(index)) then
      throw unreadable(index, target)
    else
      try
        convert(v)
      catch
        case NonFatal(e) =>
          throw unreadable(index, target, e)

  private def primitive[A](column: String, target: String, types: Set[String])(
      convert: Any => A
  ): A =
    if isNull(column) then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"${positions.describe(positions(column))} is NULL in this row, not ${target}: " +
            "check isNull first"
        )
    read(column, target, types)(convert)

  private def unreadable(index: Int, target: String, cause: Throwable = null) = StatusCode
    .INVALID_ARGUMENT
    .newException(s"${positions.describe(index)} can't be read as ${target}", cause)

end WvletEmbedRow

private[embedded] object WvletEmbedRow:
  private val ExactNumbers = Set("byte", "short", "int", "long", "decimal")
  private val Numbers      = ExactNumbers ++ Set("float", "real", "double")
  private val Booleans     = Set("boolean")
  private val Dates        = Set("date")

  // Some connectors return numbers as text
  private def toDecimal(v: Any): java.math.BigDecimal = java.math.BigDecimal(v.toString)

  private def toLong(v: Any): Long =
    v match
      case l: Long =>
        l
      case _ =>
        toDecimal(v).longValueExact

  /** The date of its text, whose year can have more than 4 digits */
  def dateOf(s: String): LocalDate =
    // ISO text of such a year needs a sign
    if s.indexOf('-', 1) > 4 && s.head.isDigit then
      LocalDate.parse(s"+${s}")
    else
      LocalDate.parse(s)

end WvletEmbedRow
