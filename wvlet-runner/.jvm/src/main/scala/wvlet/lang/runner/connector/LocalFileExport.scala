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

import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.connector.DBConnector

/**
  * Writes a query result of an engine that can't write local files itself (e.g. Trino, Snowflake)
  * to a local file with the wvlet engine's writers (Parquet, CSV, TSV, JSON lines). Rows stream
  * page by page, so memory stays bounded by the source's page size
  */
object LocalFileExport:

  /**
    * Run `sql` on `connector` and write all result rows to `path`. `options` are the file writer
    * options (`format`, `compression`, `header`, ...). An empty result still writes a file carrying
    * the result schema (e.g. a header-only CSV). Returns the number of written rows
    */
  def write(connector: DBConnector, sql: String, path: String, options: Map[String, Any])(using
      QueryProgressMonitor
  ): Long =
    connector.sqlConnector match
      case Some(sc) =>
        SqlFileExport.write(sc, sql, path, options)
      case None =>
        connector.runQuery(sql) { rs =>
          val schema = ResultSetBatches.schemaOf(rs)
          SqlFileExport.writeBatches(path, schema, ResultSetBatches.batchesOf(rs, schema), options)
        }

  end write

end LocalFileExport
