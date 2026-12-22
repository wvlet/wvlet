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
package wvlet.lang.engine.catalog.hosted

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.catalog.DataFileWriter
import wvlet.lang.engine.catalog.IcebergWriter
import wvlet.lang.engine.exec.QueryToken
import wvlet.lang.engine.vector.Batch
import wvlet.lang.engine.vector.Schema
import wvlet.uni.cloud.iceberg.IcebergRestCatalog
import wvlet.uni.cloud.iceberg.IcebergTableId
import wvlet.uni.cloud.parquet.ParquetDatasetWriteOptions
import wvlet.uni.cloud.parquet.ParquetWriteMode

import scala.util.Try

/**
  * Writes the tables of an Iceberg REST catalog through uni's writer: data files with the keys that
  * the catalog vends, then a commit that the catalog accepts only on the snapshot it was made for.
  * uni retries a refused commit on the newer snapshot
  *
  * @param name
  *   the catalog's name, for messages
  * @param connect
  *   fails when the catalog can't be used, which would look like a missing table
  * @param current
  *   whether the table exists. Fails, too, when the engine couldn't read what it writes there
  */
private[hosted] class IcebergRestWriter(
    name: String,
    client: IcebergRestCatalog,
    requests: CatalogRequests,
    idOf: (String, String) => IcebergTableId,
    connect: () => Unit,
    current: (String, String) => Boolean
) extends HostedTableWriter:

  override def create(schema: String, table: String, columns: Schema, replace: Boolean): Unit =
    if replace then
      write(schema, table, columns, Nil, ParquetWriteMode.Overwrite)
    else
      connect()
      inSchema(schema) {
        requests.change(s"create table ${name}.${schema}.${table}") {
          client.createTable(idOf(schema, table), DataFileWriter.parquetSchemaOf(columns))
        }
      }

  override def replace(schema: String, table: String, columns: Schema, batches: Seq[Batch]): Unit =
    write(schema, table, columns, batches, ParquetWriteMode.Overwrite)

  override def createWith(
      schema: String,
      table: String,
      columns: Schema,
      batches: Seq[Batch]
  ): Boolean =
    try
      write(schema, table, columns, batches, ParquetWriteMode.ErrorIfExists)
      true
    catch
      case e: WvletLangException
          if e.statusCode == StatusCode.QUERY_EXECUTION_FAILURE &&
            Try(current(schema, table)).getOrElse(false) =>
        false

  override def append(schema: String, table: String, columns: Schema, batches: Seq[Batch]): Unit =
    write(schema, table, columns, batches, ParquetWriteMode.Append)

  override def drop(schema: String, table: String): Boolean =
    connect()
    try
      requests.change(s"drop table ${name}.${schema}.${table}") {
        client.dropTable(idOf(schema, table))
      }
      true
    catch
      case e: WvletLangException if e.statusCode == StatusCode.TABLE_NOT_FOUND =>
        false

  private def write(
      schema: String,
      table: String,
      columns: Schema,
      batches: Seq[Batch],
      mode: ParquetWriteMode
  ): Unit =
    current(schema, table)
    inSchema(schema) {
      requests.change(s"write table ${name}.${schema}.${table}") {
        val pschema = DataFileWriter.parquetSchemaOf(columns)
        IcebergWriter.commit(
          client.newDatasetBatchWriter(
            idOf(schema, table),
            pschema,
            ParquetDatasetWriteOptions.default.withMode(mode)
          ),
          pschema,
          columns,
          batches,
          beforeCommit = () => QueryToken.check()
        )
      }
    }

  // A write creates a missing table, so what it doesn't find is the schema
  private def inSchema[A](schema: String)(body: => A): A =
    try
      body
    catch
      case e: WvletLangException if e.statusCode == StatusCode.TABLE_NOT_FOUND =>
        throw StatusCode.SCHEMA_NOT_FOUND.newException(e.getMessage)

end IcebergRestWriter
