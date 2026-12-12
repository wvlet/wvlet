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
package wvlet.lang.jdbc

import java.sql.Types

/**
  * JDBC types of Wvlet type names (`long`, `decimal[15,2]`, `array[int]`), the names results and
  * information_schema report
  */
private[jdbc] object JdbcTypes:

  /** The base name of a type name: `decimal` for `decimal[15,2]` */
  def baseName(typeName: String): String =
    typeName.takeWhile(c => c != '[' && c != '(').trim.toLowerCase

  /** The java.sql.Types code of a Wvlet type name */
  def sqlType(typeName: String): Int =
    baseName(typeName) match
      case "boolean" =>
        Types.BOOLEAN
      case "byte" =>
        Types.TINYINT
      case "short" =>
        Types.SMALLINT
      case "int" | "integer" =>
        Types.INTEGER
      case "long" | "bigint" =>
        Types.BIGINT
      case "float" | "real" =>
        Types.REAL
      case "double" =>
        Types.DOUBLE
      case "decimal" =>
        Types.DECIMAL
      case "string" | "varchar" | "char" | "json" | "uuid" =>
        Types.VARCHAR
      case "date" =>
        Types.DATE
      case "time" =>
        Types.TIME
      case t if t.startsWith("timestamp") =>
        if typeName.toLowerCase.contains("zone") || typeName.toLowerCase.contains("tz") then
          Types.TIMESTAMP_WITH_TIMEZONE
        else
          Types.TIMESTAMP
      case "binary" | "varbinary" | "blob" =>
        Types.VARBINARY
      case "array" =>
        Types.ARRAY
      case "null" =>
        Types.NULL
      case _ =>
        Types.JAVA_OBJECT

  /** The SQL type name shown to tools, e.g. `BIGINT` for `long` */
  def sqlTypeName(typeName: String): String =
    sqlType(typeName) match
      case Types.DECIMAL =>
        precisionAndScale(typeName) match
          case Some((p, s)) =>
            s"DECIMAL(${p},${s})"
          case None =>
            "DECIMAL"
      case Types.JAVA_OBJECT =>
        typeName.toUpperCase
      case other =>
        typeNames(other)

  private val typeNames = Map(
    Types.BOOLEAN                 -> "BOOLEAN",
    Types.TINYINT                 -> "TINYINT",
    Types.SMALLINT                -> "SMALLINT",
    Types.INTEGER                 -> "INTEGER",
    Types.BIGINT                  -> "BIGINT",
    Types.REAL                    -> "REAL",
    Types.DOUBLE                  -> "DOUBLE",
    Types.VARCHAR                 -> "VARCHAR",
    Types.DATE                    -> "DATE",
    Types.TIME                    -> "TIME",
    Types.TIMESTAMP               -> "TIMESTAMP",
    Types.TIMESTAMP_WITH_TIMEZONE -> "TIMESTAMP WITH TIME ZONE",
    Types.VARBINARY               -> "VARBINARY",
    Types.ARRAY                   -> "ARRAY",
    Types.NULL                    -> "NULL"
  )

  /** Precision and scale of `decimal[p,s]` or `decimal(p,s)` */
  def precisionAndScale(typeName: String): Option[(Int, Int)] =
    val args = typeName
      .dropWhile(c => c != '[' && c != '(')
      .drop(1)
      .takeWhile(c => c != ']' && c != ')')
    args.split(",").map(_.trim.toIntOption) match
      case Array(Some(p), Some(s)) =>
        Some((p, s))
      case Array(Some(p)) =>
        Some((p, 0))
      case _ =>
        None

  /** The column size JDBC reports: digits for numbers, characters for strings and dates */
  def precision(typeName: String): Int =
    sqlType(typeName) match
      case Types.BOOLEAN =>
        1
      case Types.TINYINT =>
        3
      case Types.SMALLINT =>
        5
      case Types.INTEGER =>
        10
      case Types.BIGINT =>
        19
      case Types.REAL =>
        7
      case Types.DOUBLE =>
        15
      case Types.DECIMAL =>
        precisionAndScale(typeName).map(_._1).getOrElse(38)
      case Types.DATE =>
        10
      case Types.TIME =>
        15
      case Types.TIMESTAMP =>
        26
      case Types.TIMESTAMP_WITH_TIMEZONE =>
        32
      case _ =>
        Int.MaxValue

  def scale(typeName: String): Int =
    sqlType(typeName) match
      case Types.DECIMAL =>
        precisionAndScale(typeName).map(_._2).getOrElse(0)
      case Types.TIMESTAMP | Types.TIMESTAMP_WITH_TIMEZONE =>
        6
      case _ =>
        0

  def isSigned(typeName: String): Boolean =
    sqlType(typeName) match
      case Types.TINYINT | Types.SMALLINT | Types.INTEGER | Types.BIGINT | Types.REAL | Types
            .DOUBLE | Types.DECIMAL =>
        true
      case _ =>
        false

  /** The Java class `getObject` returns for a column of this type */
  def className(typeName: String): String =
    sqlType(typeName) match
      case Types.BOOLEAN =>
        classOf[java.lang.Boolean].getName
      case Types.TINYINT =>
        classOf[java.lang.Byte].getName
      case Types.SMALLINT =>
        classOf[java.lang.Short].getName
      case Types.INTEGER =>
        classOf[java.lang.Integer].getName
      case Types.BIGINT =>
        classOf[java.lang.Long].getName
      case Types.REAL =>
        classOf[java.lang.Float].getName
      case Types.DOUBLE =>
        classOf[java.lang.Double].getName
      case Types.DECIMAL =>
        classOf[java.math.BigDecimal].getName
      case Types.VARCHAR =>
        classOf[String].getName
      case Types.DATE =>
        classOf[java.sql.Date].getName
      case Types.TIME =>
        classOf[java.sql.Time].getName
      case Types.TIMESTAMP =>
        classOf[java.sql.Timestamp].getName
      case Types.TIMESTAMP_WITH_TIMEZONE =>
        classOf[java.time.OffsetDateTime].getName
      case Types.VARBINARY =>
        classOf[Array[Byte]].getName
      case _ =>
        classOf[Object].getName

end JdbcTypes
