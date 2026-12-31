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

import wvlet.lang.embedded.BoundQuery

import java.io.InputStream
import java.io.Reader
import java.sql.Blob
import java.sql.Clob
import java.sql.NClob
import java.sql.ParameterMetaData
import java.sql.PreparedStatement
import java.sql.Ref
import java.sql.ResultSet
import java.sql.ResultSetMetaData
import java.sql.RowId
import java.sql.SQLException
import java.sql.SQLXML
import java.util.Calendar
import scala.collection.mutable

/**
  * A statement with `?` parameters. Parameter values become literals in the text before it
  * compiles, so each execution compiles the text again.
  */
class WvletPreparedStatement(connection: WvletConnection, sql: String)
    extends WvletStatement(connection)
    with PreparedStatement:
  private val parameterCount = SqlParameters.count(sql, connection.language)
  private val values         = mutable.Map.empty[Int, Any]
  private val batched        = mutable.ArrayBuffer.empty[BoundQuery]

  private def set(index: Int, v: Any): Unit =
    checkOpen()
    if index < 1 || index > parameterCount then
      throw SQLException(s"Parameter index out of range: ${index}", "07009")
    values(index) = v

  // The local time of `x` in the zone of `cal`, which defaults to the JVM's
  private def inZone(x: java.util.Date, cal: Calendar)(f: java.time.LocalDateTime => Any): Any =
    if x == null || cal == null then
      x
    else
      f(Values.localTimeIn(cal, x))

  private def bound: BoundQuery = SqlParameters.bind(sql, values.toMap, connection.language)

  override def executeQuery(): ResultSet =
    execute()
    resultSet

  override def executeUpdate(): Int =
    execute()
    0

  override def execute(): Boolean = run(bound)

  override def addBatch(): Unit =
    checkOpen()
    batched += bound

  override def clearBatch(): Unit =
    batched.clear()
    super.clearBatch()

  override def executeBatch(): Array[Int] =
    checkOpen()
    try
      batched
        .map { q =>
          run(q)
          0
        }
        .toArray
    finally batched.clear()

  override def clearParameters(): Unit = values.clear()

  // Tools read result columns after executing; null is allowed before that
  override def getMetaData: ResultSetMetaData = null

  override def getParameterMetaData: ParameterMetaData = WvletParameterMetaData(parameterCount)

  override def setNull(parameterIndex: Int, sqlType: Int): Unit = set(parameterIndex, null)
  override def setNull(parameterIndex: Int, sqlType: Int, typeName: String): Unit = set(
    parameterIndex,
    null
  )

  override def setBoolean(parameterIndex: Int, x: Boolean): Unit = set(
    parameterIndex,
    java.lang.Boolean.valueOf(x)
  )

  override def setByte(parameterIndex: Int, x: Byte): Unit = set(
    parameterIndex,
    java.lang.Byte.valueOf(x)
  )

  override def setShort(parameterIndex: Int, x: Short): Unit = set(
    parameterIndex,
    java.lang.Short.valueOf(x)
  )

  override def setInt(parameterIndex: Int, x: Int): Unit = set(
    parameterIndex,
    java.lang.Integer.valueOf(x)
  )

  override def setLong(parameterIndex: Int, x: Long): Unit = set(
    parameterIndex,
    java.lang.Long.valueOf(x)
  )

  override def setFloat(parameterIndex: Int, x: Float): Unit = set(
    parameterIndex,
    java.lang.Float.valueOf(x)
  )

  override def setDouble(parameterIndex: Int, x: Double): Unit = set(
    parameterIndex,
    java.lang.Double.valueOf(x)
  )

  override def setBigDecimal(parameterIndex: Int, x: java.math.BigDecimal): Unit = set(
    parameterIndex,
    x
  )

  override def setString(parameterIndex: Int, x: String): Unit      = set(parameterIndex, x)
  override def setNString(parameterIndex: Int, x: String): Unit     = set(parameterIndex, x)
  override def setDate(parameterIndex: Int, x: java.sql.Date): Unit = set(parameterIndex, x)
  override def setDate(parameterIndex: Int, x: java.sql.Date, cal: Calendar): Unit = set(
    parameterIndex,
    inZone(x, cal)(_.toLocalDate)
  )

  override def setTime(parameterIndex: Int, x: java.sql.Time): Unit = set(parameterIndex, x)
  override def setTime(parameterIndex: Int, x: java.sql.Time, cal: Calendar): Unit = set(
    parameterIndex,
    inZone(x, cal)(_.toLocalTime)
  )

  override def setTimestamp(parameterIndex: Int, x: java.sql.Timestamp): Unit = set(
    parameterIndex,
    x
  )

  override def setTimestamp(parameterIndex: Int, x: java.sql.Timestamp, cal: Calendar): Unit = set(
    parameterIndex,
    inZone(x, cal)(identity)
  )

  override def setObject(parameterIndex: Int, x: Any): Unit = set(parameterIndex, x)
  override def setObject(parameterIndex: Int, x: Any, targetSqlType: Int): Unit = set(
    parameterIndex,
    x
  )

  override def setObject(
      parameterIndex: Int,
      x: Any,
      targetSqlType: Int,
      scaleOrLength: Int
  ): Unit = set(parameterIndex, x)

  override def setBytes(parameterIndex: Int, x: Array[Byte]): Unit = unsupported(
    "Binary parameters"
  )

  override def setAsciiStream(parameterIndex: Int, x: InputStream, length: Int): Unit = unsupported(
    "Stream parameters"
  )

  override def setAsciiStream(parameterIndex: Int, x: InputStream, length: Long): Unit =
    unsupported("Stream parameters")

  override def setAsciiStream(parameterIndex: Int, x: InputStream): Unit = unsupported(
    "Stream parameters"
  )

  override def setUnicodeStream(parameterIndex: Int, x: InputStream, length: Int): Unit =
    unsupported("Stream parameters")

  override def setBinaryStream(parameterIndex: Int, x: InputStream, length: Int): Unit =
    unsupported("Stream parameters")

  override def setBinaryStream(parameterIndex: Int, x: InputStream, length: Long): Unit =
    unsupported("Stream parameters")

  override def setBinaryStream(parameterIndex: Int, x: InputStream): Unit = unsupported(
    "Stream parameters"
  )

  override def setCharacterStream(parameterIndex: Int, reader: Reader, length: Int): Unit =
    unsupported("Stream parameters")

  override def setCharacterStream(parameterIndex: Int, reader: Reader, length: Long): Unit =
    unsupported("Stream parameters")

  override def setCharacterStream(parameterIndex: Int, reader: Reader): Unit = unsupported(
    "Stream parameters"
  )

  override def setNCharacterStream(parameterIndex: Int, value: Reader, length: Long): Unit =
    unsupported("Stream parameters")

  override def setNCharacterStream(parameterIndex: Int, value: Reader): Unit = unsupported(
    "Stream parameters"
  )

  override def setRef(parameterIndex: Int, x: Ref): Unit   = unsupported("Ref parameters")
  override def setBlob(parameterIndex: Int, x: Blob): Unit = unsupported("Blob parameters")
  override def setBlob(parameterIndex: Int, inputStream: InputStream, length: Long): Unit =
    unsupported("Blob parameters")

  override def setBlob(parameterIndex: Int, inputStream: InputStream): Unit = unsupported(
    "Blob parameters"
  )

  override def setClob(parameterIndex: Int, x: Clob): Unit = unsupported("Clob parameters")
  override def setClob(parameterIndex: Int, reader: Reader, length: Long): Unit = unsupported(
    "Clob parameters"
  )

  override def setClob(parameterIndex: Int, reader: Reader): Unit = unsupported("Clob parameters")

  override def setNClob(parameterIndex: Int, value: NClob): Unit = unsupported("NClob parameters")
  override def setNClob(parameterIndex: Int, reader: Reader, length: Long): Unit = unsupported(
    "NClob parameters"
  )

  override def setNClob(parameterIndex: Int, reader: Reader): Unit = unsupported("NClob parameters")

  override def setArray(parameterIndex: Int, x: java.sql.Array): Unit = unsupported(
    "Array parameters"
  )

  override def setURL(parameterIndex: Int, x: java.net.URL): Unit = set(parameterIndex, x.toString)
  override def setRowId(parameterIndex: Int, x: RowId): Unit      = unsupported("RowId parameters")
  override def setSQLXML(parameterIndex: Int, xmlObject: SQLXML): Unit = unsupported(
    "SQLXML parameters"
  )

end WvletPreparedStatement

/** Parameter types are unknown before the text compiles; each parameter is reported as VARCHAR */
private[jdbc] class WvletParameterMetaData(count: Int) extends ParameterMetaData with Unsupported:
  override def getParameterCount: Int                   = count
  override def isNullable(param: Int): Int              = ParameterMetaData.parameterNullableUnknown
  override def isSigned(param: Int): Boolean            = false
  override def getPrecision(param: Int): Int            = 0
  override def getScale(param: Int): Int                = 0
  override def getParameterType(param: Int): Int        = java.sql.Types.VARCHAR
  override def getParameterTypeName(param: Int): String = "VARCHAR"
  override def getParameterClassName(param: Int): String = classOf[String].getName
  override def getParameterMode(param: Int): Int         = ParameterMetaData.parameterModeIn
