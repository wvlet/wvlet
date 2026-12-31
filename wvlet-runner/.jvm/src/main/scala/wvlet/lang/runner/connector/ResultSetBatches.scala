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
package wvlet.lang.runner.connector

import wvlet.lang.connector.codec.DuckDBValueText
import wvlet.lang.engine.catalog.StringRows
import wvlet.lang.engine.vector.Batch
import wvlet.lang.engine.vector.Blob
import wvlet.lang.engine.vector.PType
import wvlet.lang.engine.vector.Schema
import wvlet.lang.model.DataType

import java.sql.ResultSet
import java.sql.ResultSetMetaData
import java.sql.Types
import scala.util.Try

/**
  * Reads a JDBC result set as engine batches: each value is read as text and parsed into the
  * column's engine type ([[StringRows]]), so decimals stay exact. Binary values are read as bytes
  */
object ResultSetBatches:

  /** Rows per batch read from a result set */
  val batchSize = 4096

  /** The engine schema of the result set's columns, with types from JDBC metadata */
  def schemaOf(rs: ResultSet): Schema = schemaOf(rs.getMetaData)

  /** The engine schema of the columns described by `md`, with types from JDBC metadata */
  def schemaOf(md: ResultSetMetaData): Schema = StringRows.schemaOf(
    (1 to md.getColumnCount).map { i =>
      md.getColumnName(i) -> jdbcTypeOf(md, i)
    }
  )

  /**
    * The wvlet type of column `i`: scalar types by their JDBC type code (vendor type names such as
    * Snowflake's NUMBER don't parse as wvlet types), other types by their type name, and text when
    * the name doesn't parse
    */
  def jdbcTypeOf(md: ResultSetMetaData, i: Int): DataType =
    md.getColumnType(i) match
      case Types.TINYINT | Types.SMALLINT | Types.INTEGER =>
        DataType.IntType
      case Types.BIGINT =>
        DataType.LongType
      case Types.REAL | Types.FLOAT | Types.DOUBLE =>
        DataType.DoubleType
      case Types.DECIMAL | Types.NUMERIC if md.getPrecision(i) > 0 =>
        DataType.DecimalType(
          DataType.IntConstant(md.getPrecision(i)),
          DataType.IntConstant(md.getScale(i).max(0))
        )
      case Types.BOOLEAN | Types.BIT =>
        DataType.BooleanType
      case Types.DATE =>
        DataType.DateType
      case Types.CHAR | Types.VARCHAR | Types.LONGVARCHAR | Types.NCHAR | Types.NVARCHAR =>
        DataType.StringType
      case Types.BLOB | Types.BINARY | Types.VARBINARY | Types.LONGVARBINARY =>
        DataType.BinaryType
      case _ =>
        Try(DataType.parse(md.getColumnTypeName(i))).getOrElse(DataType.AnyType)

  /**
    * The remaining rows of `rs` as batches laid out as `schema`, whose columns are the result set's
    * columns in order. Reads `batchSize` rows per batch as the iterator advances
    */
  def batchesOf(rs: ResultSet, schema: Schema): Iterator[Batch] =
    // Those that java.sql.Timestamp may move to another hour
    val timestamps =
      if DuckDBValueText.reads(rs) then
        val md = rs.getMetaData
        (1 to schema.size).filter(md.getColumnType(_) == Types.TIMESTAMP).toSet
      else
        Set.empty[Int]
    def textAt(i: Int): String =
      if timestamps(i) then
        DuckDBValueText.timestampAt(rs, i)
      else
        rs.getString(i)
    val isBinary = schema.types.map(_ == PType.BinaryT)
    val columns  = 1 to schema.size
    Iterator
      .continually {
        val rows = IndexedSeq.newBuilder[Seq[Option[String | Blob]]]
        var k    = 0
        while k < batchSize && rs.next() do
          rows +=
            columns.map(i =>
              if isBinary(i - 1) then
                bytesOf(rs, i)
              else
                Option(textAt(i))
            )
          k += 1
        rows.result()
      }
      .takeWhile(_.nonEmpty)
      .map(rows => StringRows.toBatch(schema, rows))

  end batchesOf

  private def bytesOf(rs: ResultSet, i: Int): Option[Blob] =
    rs.getObject(i) match
      case null =>
        None
      case b: Array[Byte] =>
        // Hive's driver has no getBytes
        Some(Blob.wrap(b))
      case _ =>
        Option(rs.getBytes(i)).map(Blob.wrap)

end ResultSetBatches
