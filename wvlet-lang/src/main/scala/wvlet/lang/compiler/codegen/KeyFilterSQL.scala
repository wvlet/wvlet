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
package wvlet.lang.compiler.codegen

import wvlet.lang.compiler.DBType

/**
  * The SQL condition a remote part of a federated statement adds for the build keys of a hash join
  * on the wvlet engine (`remote_key_filters`): `<column> in (<keys>)`, or `<column> between <min>
  * and <max>` when only the keys' range is known or the keys are consecutive. Keys are integers, or
  * dates as epoch days. String keys (`remote_string_key_filters`) become `<column> in ('...')`,
  * escaped by the dialect's rules ([[stringCondition]])
  */
object KeyFilterSQL:

  /** The type of a key column */
  enum KeyType:
    case Integer,
      Date

  /** Dialects whose generation tests cover this condition */
  val dialects: Set[DBType] = Set(DBType.DuckDB, DBType.Trino, DBType.Snowflake)

  /**
    * The condition over `column` (an unquoted name) accepting the keys (ascending and distinct)
    * when given, else every value in [min, max]. None for a dialect without generation tests
    */
  def condition(
      column: String,
      keyType: KeyType,
      min: Long,
      max: Long,
      keys: Option[Seq[Long]],
      dbType: DBType
  ): Option[String] =
    Option.when(dialects.contains(dbType)) {
      val c = quoted(column)
      keys match
        case Some(ks) if ks.nonEmpty && ks.last - ks.head + 1 != ks.size =>
          s"${c} in (${ks.map(literal(_, keyType)).mkString(", ")})"
        case Some(ks) if ks.nonEmpty =>
          s"${c} between ${literal(ks.head, keyType)} and ${literal(ks.last, keyType)}"
        case _ =>
          s"${c} between ${literal(min, keyType)} and ${literal(max, keyType)}"
    }

  /**
    * The condition over `column` (an unquoted name) accepting the string keys. None for a dialect
    * without generation tests, for no keys, or when a key holds a character the query text can't
    * carry exactly (NUL, or a lone UTF-16 surrogate)
    */
  def stringCondition(column: String, keys: Seq[String], dbType: DBType): Option[String] =
    Option.when(dialects.contains(dbType) && keys.nonEmpty && keys.forall(sendable)) {
      s"${quoted(column)} in (${keys.map(stringLiteral(_, dbType)).mkString(", ")})"
    }

  /**
    * A single-quoted string literal of `v`. Every dialect doubles single quotes; Snowflake also
    * reads backslash escapes in single-quoted strings, so backslashes are doubled there
    */
  private[codegen] def stringLiteral(v: String, dbType: DBType): String =
    val b = StringBuilder(v.length + 2)
    b += '\''
    var i = 0
    while i < v.length do
      v.charAt(i) match
        case '\'' =>
          b ++= "''"
        case '\\' if dbType == DBType.Snowflake =>
          b ++= "\\\\"
        case c =>
          b += c
      i += 1
    b += '\''
    b.result()

  private def sendable(v: String): Boolean =
    var i  = 0
    var ok = true
    while ok && i < v.length do
      val c = v.charAt(i)
      if c == '\u0000' || Character.isLowSurrogate(c) then
        ok = false
      else if Character.isHighSurrogate(c) then
        ok = i + 1 < v.length && Character.isLowSurrogate(v.charAt(i + 1))
        i += 1
      i += 1
    ok

  /** A double-quoted identifier, as part SQL selects columns by their names in every dialect */
  def quoted(identifier: String): String = s"\"${identifier.replace("\"", "\"\"")}\""

  private def literal(v: Long, keyType: KeyType): String =
    keyType match
      case KeyType.Date =>
        s"date '${isoDate(v)}'"
      case KeyType.Integer if v == Long.MinValue =>
        // The literal 9223372036854775808 overflows before it is negated
        s"(${Long.MinValue + 1} - 1)"
      case KeyType.Integer =>
        v.toString

  /** yyyy-MM-dd of a day counted from 1970-01-01 (proleptic Gregorian), without java.time */
  private[codegen] def isoDate(epochDay: Long): String =
    // Howard Hinnant's civil_from_days
    val z   = epochDay + 719468
    val era = Math.floorDiv(z, 146097L)
    val doe = z - era * 146097
    val yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365
    val doy = doe - (365 * yoe + yoe / 4 - yoe / 100)
    val mp  = (5 * doy + 2) / 153
    val d   = doy - (153 * mp + 2) / 5 + 1
    val m   =
      if mp < 10 then
        mp + 3
      else
        mp - 9
    val y =
      if m <= 2 then
        yoe + era * 400 + 1
      else
        yoe + era * 400
    val year =
      if y < 0 then
        f"-${-y}%04d"
      else
        f"${y}%04d"
    f"${year}-${m}%02d-${d}%02d"

end KeyFilterSQL
