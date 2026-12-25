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
package wvlet.lang.runner

import wvlet.lang.connector.codec.JDBCCodec
import wvlet.lang.compiler.Name
import wvlet.lang.compiler.parser.DataTypeParser
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.model.DataType.NamedType
import wvlet.lang.model.DataType.SchemaType
import wvlet.lang.model.DataType.UnresolvedType
import wvlet.uni.weaver.Weaver
import wvlet.uni.weaver.codec.PrimitiveWeaver.given
import scala.util.Try
import wvlet.lang.connector.DBConnector

/** The rows of a SQL query on a [[DBConnector]] */
private[runner] object SqlTableRows:

  /** At most `rowLimit` rows of the query, with the count of all */
  def query(connector: DBConnector, sql: String, rowLimit: Int)(using
      QueryProgressMonitor
  ): TableRows =
    connector.sqlConnector match
      case Some(sc) =>
        // Engines that execute over HTTP instead of JDBC (Trino) return rows as
        // `Seq[Option[String]]` per column — no JDBC ResultSet, no `JDBCCodec`. DuckDB
        // deliberately stays on the JDBC branch below even though it has a stateful
        // `asSqlConnector` view: the cross-platform rows are varchar-coerced, and the
        // JDBC path preserves typed values for `test _.rows` assertions and the web UI.
        TableRows.fromCrossPlatformResult(sc.execute(sql), rowLimit)
      case None =>
        connector.runQuery(sql) { rs =>
          val metadata = rs.getMetaData
          val fields   =
            for i <- 1 to metadata.getColumnCount
            yield NamedType(
              Name.termName(metadata.getColumnName(i)),
              Try(DataTypeParser.parseResultType(metadata.getColumnTypeName(i))).getOrElse {
                UnresolvedType(metadata.getColumnTypeName(i))
              }
            )
          val outputType = SchemaType(None, Name.NoTypeName, fields.toList)
          val codec      = JDBCCodec(rs)
          val rowCodec   = summon[Weaver[Seq[Any]]]
          var rowCount   = 0
          val it         = codec.mapMsgPackArrayRows { msgpack =>
            if rowCount <= rowLimit then
              rowCodec.unweave(msgpack)
            else
              null
          }
          val rows = Seq.newBuilder[IndexedSeq[Any]]
          while it.hasNext do
            val row = it.next()
            rowCount += 1
            if row != null && rowCount <= rowLimit then
              rows += row.toIndexedSeq
          TableRows.ofPositional(
            outputType,
            rows.result(),
            rowCount,
            valueSource = ValueSource.Jdbc
          )
        }

end SqlTableRows
