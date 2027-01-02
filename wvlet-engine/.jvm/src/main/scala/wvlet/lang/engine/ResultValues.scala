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
package wvlet.lang.engine

import wvlet.lang.engine.vector.*

import java.math.BigDecimal as JBigDecimal
import java.math.BigInteger

/**
  * Result values of DuckDB's JDBC driver and of the engine, normalized to compare with each other.
  * The engine's conformance tests and the `engine-bench` contents check share them, so a contents
  * match in a benchmark means what it means in the tests.
  */
object ResultValues:
  /** One JDBC value, normalized to compare with [[normalizeEngine]]'s */
  def readJdbc(rs: java.sql.ResultSet, i: Int): Any =
    // java.sql.Timestamp renders in the JVM's zone, which shifts wall-clock times inside
    // its DST gaps: read plain timestamps as LocalDateTime
    if rs.getMetaData.getColumnType(i) == java.sql.Types.TIMESTAMP then
      normalizeJdbc(rs.getObject(i, classOf[java.time.LocalDateTime]))
    // Intervals compare by DuckDB's text, which the engine's intervals print alike
    else if rs.getMetaData.getColumnTypeName(i) == "INTERVAL" then
      Option(rs.getString(i)).map(Tagged("interval", _)).orNull
    // The engine has no JSON type: its JSON values are text
    else if rs.getMetaData.getColumnTypeName(i) == "JSON" then
      rs.getString(i)
    // The driver gives these as text, in the session's zone
    else if rs.getMetaData.getColumnTypeName(i) == "TIMESTAMPTZ_NS" then
      Option(rs.getString(i))
        .map(s =>
          Tagged("timestamptz", ValueOps.toStr(ValueOps.parseTimestampTz(s), PType.TimestampTz))
        )
        .orNull
    // Binary values compare by their bytes
    else if rs.getMetaData.getColumnTypeName(i) == "BLOB" then
      Option(rs.getBytes(i)).map(b => Tagged("blob", Blob.hex(Blob.wrap(b), upper = true))).orNull
    else
      normalizeJdbc(rs.getObject(i))

  private def normalizeJdbc(v: Any): Any =
    v match
      case null =>
        null
      case i: java.lang.Integer =>
        i.longValue()
      case s: java.lang.Short =>
        s.longValue()
      case b: java.lang.Byte =>
        b.longValue()
      case l: java.lang.Long =>
        l.longValue()
      case b: BigInteger =>
        b
      case f: java.lang.Float =>
        f.doubleValue()
      case d: java.lang.Double =>
        d.doubleValue()
      case b: JBigDecimal =>
        b
      case d: java.sql.Date =>
        Tagged("date", d.toString)
      // LocalDate adds a '+' to years past 9999, which DuckDB and the engine don't print
      case d: java.time.LocalDate =>
        Tagged("date", d.toString.stripPrefix("+"))
      case t: java.sql.Timestamp =>
        Tagged("timestamp", t.toString.stripSuffix(".0"))
      case t: java.time.LocalDateTime =>
        Tagged(
          "timestamp",
          ValueOps.toStr(
            ValueOps.instantToMicros(t.toInstant(java.time.ZoneOffset.UTC)),
            PType.Timestamp
          )
        )
      case t: java.time.OffsetDateTime =>
        // JDBC shows TIMESTAMPTZ in the JVM's zone: render the instant in UTC, as the engine does
        Tagged(
          "timestamptz",
          ValueOps.toStr(ValueOps.instantToMicros(t.toInstant), PType.TimestampTz)
        )
      case t: java.time.LocalTime =>
        Tagged("time", ValueOps.formatTime(t.toNanoOfDay / 1000L))
      case b: java.lang.Boolean =>
        b.booleanValue()
      case s: String =>
        s
      case _: java.sql.Array | _: java.sql.Struct | _: java.util.Map[?, ?] =>
        Tagged("nested", nested(v))
      case other =>
        Tagged(other.getClass.getSimpleName, other.toString)

  /** A value compared by its class and text */
  case class Tagged(cls: String, text: String):
    override def toString: String = text

  /**
    * A canonical text of a list, map, or struct (a map of field names, as the engine keeps it) of
    * DuckDB or the engine, with the class of each element: equal texts mean equal classes, also in
    * the width of integers
    */
  private def nested(v: Any): String =
    import scala.jdk.CollectionConverters.*
    def entries(kvs: Iterable[(Any, Any)]): String = kvs
      .toSeq
      .map((k, x) => (nested(k), nested(x)))
      .sorted
      .map((k, x) => s"${k}=${x}")
      .mkString("{", ", ", "}")
    v match
      case null =>
        "NULL"
      case a: java.sql.Array =>
        nested(a.getArray.asInstanceOf[Array[AnyRef]].toSeq)
      // DuckDB's structs give their field names only through DuckDBStruct.getMap, and the engine
      // doesn't depend on DuckDB's driver
      case s: java.sql.Struct =>
        entries(s.getClass.getMethod("getMap").invoke(s).asInstanceOf[java.util.Map[?, ?]].asScala)
      case m: java.util.Map[?, ?] =>
        entries(m.asScala)
      case s: Seq[?] =>
        s.map(nested).mkString("[", ", ", "]")
      case m: scala.collection.Map[?, ?] =>
        entries(m)
      case i: (Int | Short | Byte) =>
        i.toString
      case l: Long =>
        s"${l}L"
      case d: Double =>
        s"${ValueOps.formatDouble(d)}:double"
      case f: Float =>
        s"${ValueOps.formatDouble(f.toDouble)}:double"
      case b: JBigDecimal =>
        s"${b.stripTrailingZeros().toPlainString}:decimal"
      case b: BigInteger =>
        s"${b}:hugeint"
      case b: Boolean =>
        b.toString
      case s: String =>
        s"'${s.replace("'", "''")}'"
      case other =>
        s"${normalizeJdbc(other)}:${other.getClass.getSimpleName}"
    end match

  end nested

  def normalizeEngine(v: Any, t: PType): Any =
    if v == null then
      null
    else
      t match
        case PType.Int32 =>
          v.asInstanceOf[Int].toLong
        case PType.Date =>
          Tagged("date", ValueOps.formatDate(v.asInstanceOf[Int]))
        case PType.Timestamp =>
          Tagged("timestamp", ValueOps.toStr(v, PType.Timestamp))
        case PType.TimestampTz =>
          Tagged("timestamptz", ValueOps.toStr(v, PType.TimestampTz))
        case PType.TimeT =>
          Tagged("time", ValueOps.formatTime(v.asInstanceOf[Long]))
        case PType.IntervalT =>
          Tagged("interval", v.toString)
        case PType.BinaryT =>
          Tagged("blob", Blob.hex(v.asInstanceOf[Blob], upper = true))
        case l @ (_: PType.ListT | _: PType.StructT | _: PType.MapT) =>
          // Dates and timestamps in typed lists, structs, and maps as DuckDB's driver gives them
          def element(x: Any, e: PType): Any =
            (e, x) match
              case (PType.Date, d: Int) =>
                java.time.LocalDate.ofEpochDay(d.toLong)
              case (PType.Timestamp, t: Long) =>
                java
                  .sql
                  .Timestamp
                  .valueOf(
                    java
                      .time
                      .LocalDateTime
                      .ofEpochSecond(
                        Math.floorDiv(t, 1000000L),
                        (Math.floorMod(t, 1000000L) * 1000).toInt,
                        java.time.ZoneOffset.UTC
                      )
                  )
              case (PType.TimestampTz, t: Long) =>
                java
                  .time
                  .OffsetDateTime
                  .ofInstant(
                    java
                      .time
                      .Instant
                      .ofEpochSecond(Math.floorDiv(t, 1000000L), Math.floorMod(t, 1000000L) * 1000),
                    java.time.ZoneOffset.UTC
                  )
              case (PType.TimeT, t: Long) =>
                java.time.LocalTime.ofNanoOfDay(t * 1000L)
              case (PType.ListT(inner), xs: Seq[?]) =>
                xs.map(element(_, inner))
              case (PType.StructT(fields), m: scala.collection.Map[?, ?]) =>
                val src = m.asInstanceOf[scala.collection.Map[Any, Any]]
                fields.map((n, ft) => n -> element(src.getOrElse(n, null), ft)).toMap
              case (PType.MapT(kt, vt), m: scala.collection.Map[?, ?]) =>
                m.map((k, x) => element(k, kt) -> element(x, vt)).toMap
              case _ =>
                x
          Tagged("nested", nested(element(v, l)))
        case PType.AnyT =>
          v match
            // Dynamically typed values (e.g., unnested list elements)
            case i: Int =>
              i.toLong
            case l: Long =>
              l
            case d: Double =>
              d
            case b: JBigDecimal =>
              b
            case b: Boolean =>
              b
            case s: String =>
              s
            case _: Seq[?] | _: scala.collection.Map[?, ?] =>
              Tagged("nested", nested(v))
            case other =>
              Tagged(other.getClass.getSimpleName, other.toString)
        case _ =>
          v

end ResultValues
