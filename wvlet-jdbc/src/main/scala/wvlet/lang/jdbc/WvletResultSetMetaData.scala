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

import wvlet.lang.embedded.WvletEmbedColumn

import java.sql.ResultSetMetaData
import java.sql.SQLException

/** Column names and types of a [[WvletResultSet]], mapped from Wvlet type names */
class WvletResultSetMetaData(columns: IndexedSeq[WvletEmbedColumn])
    extends ResultSetMetaData
    with Unsupported:

  private def column(i: Int): WvletEmbedColumn =
    if i < 1 || i > columns.size then
      throw SQLException(s"Column index out of range: ${i}", "07009")
    columns(i - 1)

  private def typeName(i: Int): String = column(i).typeName

  override def getColumnCount: Int                     = columns.size
  override def getColumnName(column: Int): String      = this.column(column).name
  override def getColumnLabel(column: Int): String     = this.column(column).name
  override def getColumnType(column: Int): Int         = JdbcTypes.sqlType(typeName(column))
  override def getColumnTypeName(column: Int): String  = JdbcTypes.sqlTypeName(typeName(column))
  override def getColumnClassName(column: Int): String = JdbcTypes.className(typeName(column))
  override def getPrecision(column: Int): Int          = JdbcTypes.precision(typeName(column))
  override def getScale(column: Int): Int              = JdbcTypes.scale(typeName(column))
  override def isSigned(column: Int): Boolean          = JdbcTypes.isSigned(typeName(column))

  override def getColumnDisplaySize(column: Int): Int =
    val p = JdbcTypes.precision(typeName(column))
    if p == Int.MaxValue then
      // Tools size grid columns by this; strings have no declared length
      256
    else
      p + 2

  override def isNullable(column: Int): Int          = ResultSetMetaData.columnNullableUnknown
  override def isAutoIncrement(column: Int): Boolean = false
  override def isCaseSensitive(column: Int): Boolean =
    JdbcTypes.sqlType(typeName(column)) == java.sql.Types.VARCHAR

  override def isSearchable(column: Int): Boolean         = true
  override def isCurrency(column: Int): Boolean           = false
  override def getSchemaName(column: Int): String         = ""
  override def getTableName(column: Int): String          = ""
  override def getCatalogName(column: Int): String        = ""
  override def isReadOnly(column: Int): Boolean           = true
  override def isWritable(column: Int): Boolean           = false
  override def isDefinitelyWritable(column: Int): Boolean = false

end WvletResultSetMetaData
