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
package wvlet.lang.model.expr

import wvlet.lang.compiler.DBType

import scala.util.Try

/**
  * The text of a duration as amounts of units, such as `1 month 2 days`
  */
case class DurationText(parts: List[DurationText.Part]):

  override def toString: String = parts.mkString(" ")

  /** The INTERVAL of a database that doesn't read the text as it is, or None */
  def toSql(dbType: DBType): Option[String] =
    dbType match
      case DBType.Trino | DBType.Hive =>
        toSingleUnitSql
      case DBType.Snowflake =>
        Some(s"interval '${parts.mkString(", ")}'")
      case _ =>
        None

  /**
    * This duration as SQL's `interval '90' day`, or None if no single unit holds it, as with a
    * month and a day
    */
  def toSingleUnitSql: Option[String] = DurationText
    .standardUnits
    .find(units => parts.forall(p => DurationText.sizeIn(units, p.unit).isDefined))
    .flatMap { units =>
      val sizes    = parts.flatMap(p => DurationText.sizeIn(units, p.unit))
      val total    = parts.zip(sizes).map((p, size) => p.amount * size).sum
      val smallest = sizes.min
      units
        .collectFirst {
          case (unit, size) if size <= smallest && (total % size).signum == 0 =>
            DurationText.plain(total / size) -> unit
        }
        .orElse(
          // Only seconds take a fraction
          Option.when(units.last._1 == IntervalField.Second)(
            DurationText.plain(total) -> IntervalField.Second
          )
        )
    }
    .map((amount, unit) => s"interval '${amount}' ${unit}")

end DurationText

object DurationText:
  import IntervalField.*

  case class Part(amount: BigDecimal, unit: IntervalField):
    override def toString: String =
      val plural =
        if amount.abs == BigDecimal(1) then
          ""
        else
          "s"
      s"${plain(amount)} ${unit}${plural}"

  private val yearMonth: List[(IntervalField, Int)] = List(Year -> 12, Month -> 1)
  private val dayTime: List[(IntervalField, Int)]   = List(
    Day    -> 86400,
    Hour   -> 3600,
    Minute -> 60,
    Second -> 1
  )

  /** The units of standard SQL from the largest, with their sizes in the last one */
  private val standardUnits = List(yearMonth, dayTime)

  private def sizeIn(units: List[(IntervalField, Int)], unit: IntervalField): Option[Int] =
    unit match
      case Quarter =>
        sizeIn(units, Month).map(_ * 3)
      case Week =>
        sizeIn(units, Day).map(_ * 7)
      case _ =>
        units.collectFirst { case (`unit`, size) =>
          size
        }

  private def isUnit(f: IntervalField): Boolean = standardUnits.exists(sizeIn(_, f).isDefined)

  private def plain(n: BigDecimal): String = n.bigDecimal.stripTrailingZeros.toPlainString

  private def number(s: String): Option[BigDecimal] = Try(BigDecimal(s.replace("_", ""))).toOption

  /** The duration of a SQL literal: `interval '90' day` or `interval '1-2' year to month` */
  def of(i: IntervalLiteral): Option[DurationText] =
    val text     = i.value.trim
    val body     = text.stripPrefix("-").stripPrefix("+")
    val negative = text.startsWith("-") != (i.sign == Sign.Negative)
    val fields   =
      i.end match
        case None =>
          Option.when(isUnit(i.startField))(List(i.startField -> body))
        case Some(end) =>
          rangeOf(i.startField, end, body)
    fields
      .map(_.map((unit, s) => number(s).filter(_.signum >= 0).map(unit -> _)))
      .filter(_.forall(_.isDefined))
      .map { fs =>
        DurationText(
          fs.flatten
            .map { (unit, n) =>
              // As in DuckDB, `interval '1.5' day` is 1 day, though the text '1.5 days' is 36 hours
              val amount =
                if unit == Second then
                  n
                else
                  n.setScale(0, BigDecimal.RoundingMode.DOWN)
              Part(
                if negative then
                  -amount
                else
                  amount
                ,
                unit
              )
            }
        )
      }

  end of

  private def rangeOf(
      start: IntervalField,
      end: IntervalField,
      body: String
  ): Option[List[(IntervalField, String)]] =
    val (units, separator) =
      if start == Year then
        (yearMonth.map(_._1), "-")
      else
        (dayTime.map(_._1), "[ :]+")
    val from   = units.indexOf(start)
    val to     = units.indexOf(end)
    val values = body.split(separator).toList
    Option.when(from >= 0 && from < to && values.size <= to - from + 1)(
      units.drop(from).zip(values)
    )

  private val partPattern = """([+-]?[0-9]+(?:\.[0-9]+)?)\s*([A-Za-z]+)""".r

  /** Read a text such as `1 month 2 days`, or None if it has anything else, such as `03:00:00` */
  def parse(text: String): Option[DurationText] =
    val parts =
      partPattern
        .findAllMatchIn(text)
        .map(m => number(m.group(1)).zip(IntervalField.ofUnit(m.group(2)).filter(isUnit)))
        .toList
    Option.when(
      parts.nonEmpty && parts.forall(_.isDefined) && partPattern.replaceAllIn(text, "").trim.isEmpty
    )(DurationText(parts.flatten.map((n, unit) => Part(n, unit))))

end DurationText
