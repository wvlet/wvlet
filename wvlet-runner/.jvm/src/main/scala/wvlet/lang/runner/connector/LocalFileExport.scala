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
import wvlet.lang.engine.catalog.DataFileWriter
import wvlet.lang.engine.catalog.StringRows
import wvlet.lang.engine.vector.Batch
import wvlet.lang.engine.vector.Schema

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
    var rowCount                                           = 0L
    def counted(batches: Iterator[Batch]): Iterator[Batch] = batches.map { b =>
      rowCount += b.size
      b
    }
    connector.sqlConnector match
      case Some(sc) =>
        // HTTP-based engines (e.g. Trino) return paginated results with text values
        val handle = sc.submit(sql)
        try
          val pages  = handle.batches().buffered
          val schema =
            if pages.hasNext then
              StringRows.schemaOf(pages.head.columns.map(c => c.name.name -> c.dataType))
            else
              Schema(IndexedSeq.empty)
          val batches = pages.map(p => StringRows.toBatch(schema, p.rows.map(_.values)))
          DataFileWriter.write(path, schema, counted(batches), options)
        finally
          handle.close()
      case None =>
        connector.runQuery(sql) { rs =>
          val schema = ResultSetBatches.schemaOf(rs)
          DataFileWriter.write(
            path,
            schema,
            counted(ResultSetBatches.batchesOf(rs, schema)),
            options
          )
        }
    rowCount

  end write

end LocalFileExport
