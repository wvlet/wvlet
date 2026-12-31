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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.embedded.WvletEmbedColumn
import wvlet.lang.embedded.WvletEmbedCursor
import wvlet.lang.embedded.WvletEmbedResult

import java.io.InputStream
import java.io.Reader
import java.sql.Blob
import java.sql.Clob
import java.sql.NClob
import java.sql.Ref
import java.sql.ResultSet
import java.sql.ResultSetMetaData
import java.sql.RowId
import java.sql.SQLException
import java.sql.SQLWarning
import java.sql.SQLXML
import java.sql.Statement
import java.util.Calendar
import scala.util.control.NonFatal

/**
  * A forward-only, read-only cursor over rows a query returned, read from a [[WvletEmbedCursor]]:
  * large results come from a temporary file, which [[close]] deletes.
  */
class WvletResultSet(rows: WvletEmbedCursor, statement: Statement | Null = null, maxRows: Int = 0)
    extends ResultSet
    with Unsupported:
  private val columns: IndexedSeq[WvletEmbedColumn] = rows.columns

  private var rowNumber                       = 0
  private var current: IndexedSeq[Any] | Null = null
  private var pastLast                        = false
  private var closed                          = false
  private var lastWasNull                     = false
  private var fetchSizeHint                   = 0

  private def reading[A](body: => A): A =
    try
      body
    catch
      // A streamed read's error, mapped as the statement's
      case e: SQLException =>
        throw e
      // A streamed query cancelled between reads
      case e: WvletLangException if e.statusCode == StatusCode.QUERY_CANCELLED =>
        throw WvletConnection.toSQLException(e)
      // E.g., the result is closed
      case e: WvletLangException if e.statusCode == StatusCode.INVALID_ARGUMENT =>
        throw SQLException(e.getMessage, "24000", e)
      case NonFatal(e) =>
        throw SQLException(Option(e.getMessage).getOrElse(e.toString), "HY000", e)

  /** Stop a streamed query between reads ([[WvletEmbedCursor.cancel]]) */
  private[jdbc] def cancelQuery(): Unit = rows.cancel()

  private def hasMore: Boolean =
    !closed && !pastLast && (maxRows <= 0 || rowNumber < maxRows) && reading(rows.hasNext)

  private lazy val labelIndex: Map[String, Int] =
    columns.zipWithIndex.reverse.map((c, i) => c.name.toLowerCase -> (i + 1)).toMap

  private def checkOpen(): Unit =
    if closed then
      throw SQLException("The result set is closed", "24000")

  private def value(columnIndex: Int): Any =
    checkOpen()
    val row = current
    if row == null then
      throw SQLException("The cursor is not on a row", "24000")
    if columnIndex < 1 || columnIndex > columns.size then
      throw SQLException(s"Column index out of range: ${columnIndex}", "07009")
    val v = row(columnIndex - 1)
    lastWasNull = v == null
    v

  private def typeName(columnIndex: Int): String = columns(columnIndex - 1).typeName

  private def orNull[A](v: Any, f: Any => A): A | Null =
    if v == null then
      null
    else
      f(v)

  // Cursor

  override def next(): Boolean =
    checkOpen()
    if hasMore then
      current = reading(rows.next())
      rowNumber += 1
      true
    else
      if !pastLast && rowNumber > 0 then
        rowNumber += 1
      current = null
      pastLast = true
      false

  override def close(): Unit =
    closed = true
    current = null
    rows.close()

  override def isClosed: Boolean              = closed
  override def wasNull(): Boolean             = lastWasNull
  override def getMetaData: ResultSetMetaData = WvletResultSetMetaData(columns)
  override def getStatement: Statement        = statement.asInstanceOf[Statement]

  override def findColumn(columnLabel: String): Int = labelIndex.getOrElse(
    columnLabel.toLowerCase,
    throw SQLException(s"Column not found: ${columnLabel}", "42S22")
  )

  override def getRow: Int =
    if current != null then
      rowNumber
    else
      0

  override def isBeforeFirst: Boolean = rowNumber == 0 && hasMore
  override def isAfterLast: Boolean   = pastLast && rowNumber > 0
  override def isFirst: Boolean       = rowNumber == 1 && current != null
  override def isLast: Boolean        = current != null && !hasMore
  override def getType: Int           = ResultSet.TYPE_FORWARD_ONLY
  override def getConcurrency: Int    = ResultSet.CONCUR_READ_ONLY
  override def getHoldability: Int    = ResultSet.CLOSE_CURSORS_AT_COMMIT
  override def getFetchDirection: Int = ResultSet.FETCH_FORWARD

  override def setFetchDirection(direction: Int): Unit =
    if direction != ResultSet.FETCH_FORWARD then
      unsupported("setFetchDirection")

  override def getFetchSize: Int                    = fetchSizeHint
  override def setFetchSize(rows: Int): Unit        = fetchSizeHint = rows
  override def getWarnings: SQLWarning              = null
  override def clearWarnings(): Unit                = ()
  override def getCursorName: String                = unsupported("getCursorName")
  override def beforeFirst(): Unit                  = unsupported("beforeFirst")
  override def afterLast(): Unit                    = unsupported("afterLast")
  override def first(): Boolean                     = unsupported("first")
  override def last(): Boolean                      = unsupported("last")
  override def absolute(row: Int): Boolean          = unsupported("absolute")
  override def relative(rows: Int): Boolean         = unsupported("relative")
  override def previous(): Boolean                  = unsupported("previous")
  override def rowUpdated(): Boolean                = false
  override def rowInserted(): Boolean               = false
  override def rowDeleted(): Boolean                = false
  override def getRowId(columnIndex: Int): RowId    = unsupported("getRowId")
  override def getRowId(columnLabel: String): RowId = unsupported("getRowId")

  // Getters by index

  override def getObject(columnIndex: Int): AnyRef = Values.toObject(
    value(columnIndex),
    typeName(columnIndex)
  )

  override def getObject[T](columnIndex: Int, tpe: Class[T]): T = Values.as(
    value(columnIndex),
    typeName(columnIndex),
    tpe
  )

  override def getObject(columnIndex: Int, map: java.util.Map[String, Class[?]]): AnyRef =
    getObject(columnIndex)

  override def getString(columnIndex: Int): String  = Values.toStringValue(value(columnIndex))
  override def getNString(columnIndex: Int): String = getString(columnIndex)

  override def getBoolean(columnIndex: Int): Boolean =
    val v = value(columnIndex)
    v != null && Values.toBoolean(v)

  // NULL reads as 0
  private def number(columnIndex: Int): Any = Option(value(columnIndex)).getOrElse(
    java.lang.Long.valueOf(0)
  )

  override def getByte(columnIndex: Int): Byte   = Values.toByte(number(columnIndex))
  override def getShort(columnIndex: Int): Short = Values.toShort(number(columnIndex))
  override def getInt(columnIndex: Int): Int     = Values.toInt(number(columnIndex))
  override def getLong(columnIndex: Int): Long   = Values.toLong(number(columnIndex))

  override def getDouble(columnIndex: Int): Double =
    val v = value(columnIndex)
    if v == null then
      0.0
    else
      Values.toDouble(v)

  override def getFloat(columnIndex: Int): Float = getDouble(columnIndex).toFloat

  override def getBigDecimal(columnIndex: Int): java.math.BigDecimal = orNull(
    value(columnIndex),
    Values.toBigDecimal
  ).asInstanceOf[java.math.BigDecimal]

  override def getBigDecimal(columnIndex: Int, scale: Int): java.math.BigDecimal =
    val d = getBigDecimal(columnIndex)
    if d == null then
      null
    else
      d.setScale(scale, java.math.RoundingMode.HALF_UP)

  override def getBytes(columnIndex: Int): Array[Byte] = orNull(
    value(columnIndex),
    Values.toBytes(_, typeName(columnIndex))
  ).asInstanceOf[Array[Byte]]

  override def getDate(columnIndex: Int): java.sql.Date = orNull(value(columnIndex), Values.toDate)
    .asInstanceOf[java.sql.Date]

  override def getDate(columnIndex: Int, cal: Calendar): java.sql.Date = orNull(
    value(columnIndex),
    Values.toDate(_, cal)
  ).asInstanceOf[java.sql.Date]

  override def getTime(columnIndex: Int): java.sql.Time = orNull(value(columnIndex), Values.toTime)
    .asInstanceOf[java.sql.Time]

  override def getTime(columnIndex: Int, cal: Calendar): java.sql.Time = orNull(
    value(columnIndex),
    Values.toTime(_, cal)
  ).asInstanceOf[java.sql.Time]

  override def getTimestamp(columnIndex: Int): java.sql.Timestamp = orNull(
    value(columnIndex),
    Values.toTimestamp
  ).asInstanceOf[java.sql.Timestamp]

  override def getTimestamp(columnIndex: Int, cal: Calendar): java.sql.Timestamp = orNull(
    value(columnIndex),
    Values.toTimestamp(_, cal)
  ).asInstanceOf[java.sql.Timestamp]

  override def getCharacterStream(columnIndex: Int): Reader =
    val s = getString(columnIndex)
    if s == null then
      null
    else
      java.io.StringReader(s)

  override def getNCharacterStream(columnIndex: Int): Reader = getCharacterStream(columnIndex)

  override def getAsciiStream(columnIndex: Int): InputStream   = bytesStream(getBytes(columnIndex))
  override def getUnicodeStream(columnIndex: Int): InputStream = bytesStream(getBytes(columnIndex))
  override def getBinaryStream(columnIndex: Int): InputStream  = bytesStream(getBytes(columnIndex))

  private def bytesStream(b: Array[Byte]): InputStream =
    if b == null then
      null
    else
      java.io.ByteArrayInputStream(b)

  override def getArray(columnIndex: Int): java.sql.Array = unsupported("getArray")
  override def getBlob(columnIndex: Int): Blob            = unsupported("getBlob")
  override def getClob(columnIndex: Int): Clob            = unsupported("getClob")
  override def getNClob(columnIndex: Int): NClob          = unsupported("getNClob")
  override def getRef(columnIndex: Int): Ref              = unsupported("getRef")
  override def getSQLXML(columnIndex: Int): SQLXML        = unsupported("getSQLXML")
  override def getURL(columnIndex: Int): java.net.URL     = unsupported("getURL")

  // Getters by label

  override def getObject(columnLabel: String): AnyRef = getObject(findColumn(columnLabel))
  override def getObject[T](columnLabel: String, tpe: Class[T]): T = getObject(
    findColumn(columnLabel),
    tpe
  )

  override def getObject(columnLabel: String, map: java.util.Map[String, Class[?]]): AnyRef =
    getObject(findColumn(columnLabel))

  override def getString(columnLabel: String): String   = getString(findColumn(columnLabel))
  override def getNString(columnLabel: String): String  = getString(findColumn(columnLabel))
  override def getBoolean(columnLabel: String): Boolean = getBoolean(findColumn(columnLabel))
  override def getByte(columnLabel: String): Byte       = getByte(findColumn(columnLabel))
  override def getShort(columnLabel: String): Short     = getShort(findColumn(columnLabel))
  override def getInt(columnLabel: String): Int         = getInt(findColumn(columnLabel))
  override def getLong(columnLabel: String): Long       = getLong(findColumn(columnLabel))
  override def getFloat(columnLabel: String): Float     = getFloat(findColumn(columnLabel))
  override def getDouble(columnLabel: String): Double   = getDouble(findColumn(columnLabel))

  override def getBigDecimal(columnLabel: String): java.math.BigDecimal = getBigDecimal(
    findColumn(columnLabel)
  )

  override def getBigDecimal(columnLabel: String, scale: Int): java.math.BigDecimal = getBigDecimal(
    findColumn(columnLabel),
    scale
  )

  override def getBytes(columnLabel: String): Array[Byte]  = getBytes(findColumn(columnLabel))
  override def getDate(columnLabel: String): java.sql.Date = getDate(findColumn(columnLabel))
  override def getDate(columnLabel: String, cal: Calendar): java.sql.Date = getDate(
    findColumn(columnLabel),
    cal
  )

  override def getTime(columnLabel: String): java.sql.Time = getTime(findColumn(columnLabel))
  override def getTime(columnLabel: String, cal: Calendar): java.sql.Time = getTime(
    findColumn(columnLabel),
    cal
  )

  override def getTimestamp(columnLabel: String): java.sql.Timestamp = getTimestamp(
    findColumn(columnLabel)
  )

  override def getTimestamp(columnLabel: String, cal: Calendar): java.sql.Timestamp = getTimestamp(
    findColumn(columnLabel),
    cal
  )

  override def getCharacterStream(columnLabel: String): Reader = getCharacterStream(
    findColumn(columnLabel)
  )

  override def getNCharacterStream(columnLabel: String): Reader = getCharacterStream(
    findColumn(columnLabel)
  )

  override def getAsciiStream(columnLabel: String): InputStream = getAsciiStream(
    findColumn(columnLabel)
  )

  override def getUnicodeStream(columnLabel: String): InputStream = getUnicodeStream(
    findColumn(columnLabel)
  )

  override def getBinaryStream(columnLabel: String): InputStream = getBinaryStream(
    findColumn(columnLabel)
  )

  override def getArray(columnLabel: String): java.sql.Array = unsupported("getArray")
  override def getBlob(columnLabel: String): Blob            = unsupported("getBlob")
  override def getClob(columnLabel: String): Clob            = unsupported("getClob")
  override def getNClob(columnLabel: String): NClob          = unsupported("getNClob")
  override def getRef(columnLabel: String): Ref              = unsupported("getRef")
  override def getSQLXML(columnLabel: String): SQLXML        = unsupported("getSQLXML")
  override def getURL(columnLabel: String): java.net.URL     = unsupported("getURL")

  // Updates: the result set is read-only

  override def insertRow(): Unit                                                      = readOnly()
  override def updateRow(): Unit                                                      = readOnly()
  override def deleteRow(): Unit                                                      = readOnly()
  override def refreshRow(): Unit                                                     = readOnly()
  override def cancelRowUpdates(): Unit                                               = readOnly()
  override def moveToInsertRow(): Unit                                                = readOnly()
  override def moveToCurrentRow(): Unit                                               = readOnly()
  override def updateNull(columnIndex: Int): Unit                                     = readOnly()
  override def updateNull(columnLabel: String): Unit                                  = readOnly()
  override def updateBoolean(columnIndex: Int, x: Boolean): Unit                      = readOnly()
  override def updateBoolean(columnLabel: String, x: Boolean): Unit                   = readOnly()
  override def updateByte(columnIndex: Int, x: Byte): Unit                            = readOnly()
  override def updateByte(columnLabel: String, x: Byte): Unit                         = readOnly()
  override def updateShort(columnIndex: Int, x: Short): Unit                          = readOnly()
  override def updateShort(columnLabel: String, x: Short): Unit                       = readOnly()
  override def updateInt(columnIndex: Int, x: Int): Unit                              = readOnly()
  override def updateInt(columnLabel: String, x: Int): Unit                           = readOnly()
  override def updateLong(columnIndex: Int, x: Long): Unit                            = readOnly()
  override def updateLong(columnLabel: String, x: Long): Unit                         = readOnly()
  override def updateFloat(columnIndex: Int, x: Float): Unit                          = readOnly()
  override def updateFloat(columnLabel: String, x: Float): Unit                       = readOnly()
  override def updateDouble(columnIndex: Int, x: Double): Unit                        = readOnly()
  override def updateDouble(columnLabel: String, x: Double): Unit                     = readOnly()
  override def updateBigDecimal(columnIndex: Int, x: java.math.BigDecimal): Unit      = readOnly()
  override def updateBigDecimal(columnLabel: String, x: java.math.BigDecimal): Unit   = readOnly()
  override def updateString(columnIndex: Int, x: String): Unit                        = readOnly()
  override def updateString(columnLabel: String, x: String): Unit                     = readOnly()
  override def updateNString(columnIndex: Int, x: String): Unit                       = readOnly()
  override def updateNString(columnLabel: String, x: String): Unit                    = readOnly()
  override def updateBytes(columnIndex: Int, x: Array[Byte]): Unit                    = readOnly()
  override def updateBytes(columnLabel: String, x: Array[Byte]): Unit                 = readOnly()
  override def updateDate(columnIndex: Int, x: java.sql.Date): Unit                   = readOnly()
  override def updateDate(columnLabel: String, x: java.sql.Date): Unit                = readOnly()
  override def updateTime(columnIndex: Int, x: java.sql.Time): Unit                   = readOnly()
  override def updateTime(columnLabel: String, x: java.sql.Time): Unit                = readOnly()
  override def updateTimestamp(columnIndex: Int, x: java.sql.Timestamp): Unit         = readOnly()
  override def updateTimestamp(columnLabel: String, x: java.sql.Timestamp): Unit      = readOnly()
  override def updateAsciiStream(columnIndex: Int, x: InputStream, length: Int): Unit = readOnly()
  override def updateAsciiStream(columnLabel: String, x: InputStream, length: Int): Unit =
    readOnly()

  override def updateAsciiStream(columnIndex: Int, x: InputStream, length: Long): Unit = readOnly()
  override def updateAsciiStream(columnLabel: String, x: InputStream, length: Long): Unit =
    readOnly()

  override def updateAsciiStream(columnIndex: Int, x: InputStream): Unit               = readOnly()
  override def updateAsciiStream(columnLabel: String, x: InputStream): Unit            = readOnly()
  override def updateBinaryStream(columnIndex: Int, x: InputStream, length: Int): Unit = readOnly()
  override def updateBinaryStream(columnLabel: String, x: InputStream, length: Int): Unit =
    readOnly()

  override def updateBinaryStream(columnIndex: Int, x: InputStream, length: Long): Unit = readOnly()
  override def updateBinaryStream(columnLabel: String, x: InputStream, length: Long): Unit =
    readOnly()

  override def updateBinaryStream(columnIndex: Int, x: InputStream): Unit               = readOnly()
  override def updateBinaryStream(columnLabel: String, x: InputStream): Unit            = readOnly()
  override def updateCharacterStream(columnIndex: Int, x: Reader, length: Int): Unit    = readOnly()
  override def updateCharacterStream(columnLabel: String, x: Reader, length: Int): Unit = readOnly()
  override def updateCharacterStream(columnIndex: Int, x: Reader, length: Long): Unit   = readOnly()
  override def updateCharacterStream(columnLabel: String, x: Reader, length: Long): Unit =
    readOnly()

  override def updateCharacterStream(columnIndex: Int, x: Reader): Unit                = readOnly()
  override def updateCharacterStream(columnLabel: String, x: Reader): Unit             = readOnly()
  override def updateNCharacterStream(columnIndex: Int, x: Reader, length: Long): Unit = readOnly()
  override def updateNCharacterStream(columnLabel: String, x: Reader, length: Long): Unit =
    readOnly()

  override def updateNCharacterStream(columnIndex: Int, x: Reader): Unit           = readOnly()
  override def updateNCharacterStream(columnLabel: String, x: Reader): Unit        = readOnly()
  override def updateObject(columnIndex: Int, x: Any, scaleOrLength: Int): Unit    = readOnly()
  override def updateObject(columnLabel: String, x: Any, scaleOrLength: Int): Unit = readOnly()
  override def updateObject(columnIndex: Int, x: Any): Unit                        = readOnly()
  override def updateObject(columnLabel: String, x: Any): Unit                     = readOnly()
  override def updateRef(columnIndex: Int, x: Ref): Unit                           = readOnly()
  override def updateRef(columnLabel: String, x: Ref): Unit                        = readOnly()
  override def updateBlob(columnIndex: Int, x: Blob): Unit                         = readOnly()
  override def updateBlob(columnLabel: String, x: Blob): Unit                      = readOnly()
  override def updateBlob(columnIndex: Int, x: InputStream, length: Long): Unit    = readOnly()
  override def updateBlob(columnLabel: String, x: InputStream, length: Long): Unit = readOnly()
  override def updateBlob(columnIndex: Int, x: InputStream): Unit                  = readOnly()
  override def updateBlob(columnLabel: String, x: InputStream): Unit               = readOnly()
  override def updateClob(columnIndex: Int, x: Clob): Unit                         = readOnly()
  override def updateClob(columnLabel: String, x: Clob): Unit                      = readOnly()
  override def updateClob(columnIndex: Int, x: Reader, length: Long): Unit         = readOnly()
  override def updateClob(columnLabel: String, x: Reader, length: Long): Unit      = readOnly()
  override def updateClob(columnIndex: Int, x: Reader): Unit                       = readOnly()
  override def updateClob(columnLabel: String, x: Reader): Unit                    = readOnly()
  override def updateNClob(columnIndex: Int, x: NClob): Unit                       = readOnly()
  override def updateNClob(columnLabel: String, x: NClob): Unit                    = readOnly()
  override def updateNClob(columnIndex: Int, x: Reader, length: Long): Unit        = readOnly()
  override def updateNClob(columnLabel: String, x: Reader, length: Long): Unit     = readOnly()
  override def updateNClob(columnIndex: Int, x: Reader): Unit                      = readOnly()
  override def updateNClob(columnLabel: String, x: Reader): Unit                   = readOnly()
  override def updateArray(columnIndex: Int, x: java.sql.Array): Unit              = readOnly()
  override def updateArray(columnLabel: String, x: java.sql.Array): Unit           = readOnly()
  override def updateRowId(columnIndex: Int, x: RowId): Unit                       = readOnly()
  override def updateRowId(columnLabel: String, x: RowId): Unit                    = readOnly()
  override def updateSQLXML(columnIndex: Int, x: SQLXML): Unit                     = readOnly()
  override def updateSQLXML(columnLabel: String, x: SQLXML): Unit                  = readOnly()

  private def readOnly(): Nothing = unsupported("Updating a result set")

end WvletResultSet

object WvletResultSet:
  /** A result set of rows in memory */
  def apply(result: WvletEmbedResult, statement: Statement | Null): WvletResultSet =
    new WvletResultSet(result.cursor, statement)

  /** A result set of `columns` (name, Wvlet type name) and `rows`, for metadata calls */
  def of(columns: Seq[(String, String)], rows: Seq[Seq[Any]]): WvletResultSet = WvletResultSet(
    WvletEmbedResult.of(
      columns.map((n, t) => WvletEmbedColumn(n, t)).toIndexedSeq,
      rows.map(_.toIndexedSeq).toIndexedSeq
    ),
    null
  )
