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

import wvlet.lang.compiler.connector.SqlConnector
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.engine.catalog.DataFileWriter
import wvlet.lang.engine.catalog.StringRows
import wvlet.lang.engine.vector.Batch
import wvlet.lang.engine.vector.Schema

/** Writes a query result of a [[SqlConnector]] to a local file with the wvlet engine's writers */
object SqlFileExport:

  /**
    * Write all rows of `sql` to `path`, page by page. `options` are the file writer options. An
    * empty result still writes a file with the result schema. Returns the number of written rows
    */
  def write(connector: SqlConnector, sql: String, path: String, options: Map[String, Any])(using
      QueryProgressMonitor
  ): Long =
    val handle = connector.submit(sql)
    try
      val pages  = handle.batches().buffered
      val schema =
        if pages.hasNext then
          StringRows.schemaOf(pages.head.columns.map(c => c.name.name -> c.dataType))
        else
          Schema(IndexedSeq.empty)
      writeBatches(
        path,
        schema,
        pages.map(p => StringRows.toBatch(schema, p.rows.map(_.values), connector.sendsBase64)),
        options
      )
    finally
      handle.close()

  /** Write the batches to `path`, and return the number of rows */
  def writeBatches(
      path: String,
      schema: Schema,
      batches: Iterator[Batch],
      options: Map[String, Any]
  ): Long =
    var rowCount = 0L
    DataFileWriter.write(
      path,
      schema,
      batches.map { b =>
        rowCount += b.size
        b
      },
      options
    )
    rowCount

end SqlFileExport
