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

import wvlet.uni.log.LogSupport

import java.sql.Connection
import java.sql.DriverManager
import scala.util.Using
import scala.util.control.NonFatal

/** Reads Iceberg tables with DuckDB, which downloads its extension for them */
object IcebergInDuckDB extends LogSupport:

  /**
    * Loads the extension, or returns false without it. In CI that is an error, since the tests
    * would pass there without reading a table
    */
  def load(conn: Connection): Boolean =
    try
      Using.resource(conn.createStatement()) { stmt =>
        stmt.execute("install iceberg")
        stmt.execute("load iceberg")
      }
      true
    catch
      case NonFatal(e) if sys.env.get("CI").forall(_.isEmpty) =>
        warn(s"DuckDB's iceberg extension is not available: ${e.getMessage}")
        false

  /** The rows of a query in a new database, or None without the extension */
  def query(sql: String): Option[Seq[Seq[Any]]] =
    Class.forName("org.duckdb.DuckDBDriver")
    Using.resource(DriverManager.getConnection("jdbc:duckdb:")) { conn =>
      Option.when(load(conn)) {
        Using.resource(conn.createStatement()) { stmt =>
          val rs = stmt.executeQuery(sql)
          val n  = rs.getMetaData.getColumnCount
          Iterator
            .continually(rs)
            .takeWhile(_.next())
            .map(r => (1 to n).map(r.getObject(_)))
            .toIndexedSeq
        }
      }
    }

end IcebergInDuckDB
