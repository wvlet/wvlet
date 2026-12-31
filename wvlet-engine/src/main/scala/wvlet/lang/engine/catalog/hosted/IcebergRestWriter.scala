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
import wvlet.lang.engine.catalog.IcebergCheckedCommit
import wvlet.lang.engine.catalog.IcebergWriter
import wvlet.lang.engine.catalog.TableRead
import wvlet.lang.engine.exec.QueryToken
import wvlet.lang.engine.distributed.WriteCommit
import wvlet.lang.engine.distributed.WriteFiles
import wvlet.lang.engine.vector.Batch
import wvlet.lang.engine.vector.Schema
import wvlet.uni.cloud.iceberg.IcebergRestCatalog
import wvlet.uni.cloud.iceberg.IcebergTableId
import wvlet.uni.cloud.parquet.ParquetDatasetWriteOptions
import wvlet.uni.cloud.parquet.ParquetWriteMode
import wvlet.uni.util.ULID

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
  * @param files
  *   how tasks write a table's files with the user's own credentials; None when only the catalog's
  *   keys may write them
  */
private[hosted] class IcebergRestWriter(
    name: String,
    client: IcebergRestCatalog,
    requests: CatalogRequests,
    idOf: (String, String) => IcebergTableId,
    connect: () => Unit,
    current: (String, String) => Boolean,
    files: Option[IcebergRestFiles] = None
) extends HostedTableWriter:
  import IcebergRestWriter.inSchema

  override def create(schema: String, table: String, columns: Schema, replace: Boolean): Unit =
    if replace then
      write(schema, table, columns, Nil, ParquetWriteMode.Overwrite)
    else if files.isDefined then
      // Not a plain create, whose folder isn't known before the table exists
      if !writeFiles(schema, table, columns, Nil, ParquetWriteMode.ErrorIfExists) then
        throw StatusCode
          .TABLE_ALREADY_EXISTS
          .newException(s"Table ${name}.${schema}.${table} already exists")
    else
      connect()
      inSchema(schema) {
        requests.change(s"create table ${name}.${schema}.${table}") {
          client.createTable(idOf(schema, table), DataFileWriter.parquetSchemaOf(columns))
        }
      }

  override def replace(
      schema: String,
      table: String,
      columns: Schema,
      batches: Seq[Batch],
      reads: Seq[TableRead]
  ): Unit = write(schema, table, columns, batches, ParquetWriteMode.Overwrite, reads)

  override def createWith(
      schema: String,
      table: String,
      columns: Schema,
      batches: Seq[Batch]
  ): Boolean =
    if files.isDefined then
      writeFiles(schema, table, columns, batches, ParquetWriteMode.ErrorIfExists)
    else
      createVended(schema, table, columns, batches)

  private def createVended(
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

  override def whyNotInTasks(schema: String, table: String): Option[String] =
    files.fold(Some("the storage keys of the catalog's tables stay on this server"))(
      _.whyNot(schema, table)
    )

  override def fileTarget(
      schema: String,
      table: String,
      writeId: String,
      append: Boolean,
      ifNotExists: Boolean,
      reads: () => Seq[TableRead]
  ): HostedTarget = IcebergRestTarget(
    s"${name}.${schema}.${table}",
    client,
    idOf(schema, table),
    requests,
    files.get,
    writeId,
    append,
    ifNotExists,
    reads
  )

  override def drop(schema: String, table: String): Boolean =
    connect()
    // The table's folder must be one that this process may change
    if files.isDefined then
      current(schema, table)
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
      mode: ParquetWriteMode,
      reads: Seq[TableRead] = Nil
  ): Unit =
    if files.exists(_.whyNot(schema, table).isEmpty) then
      writeFiles(schema, table, columns, batches, mode, reads)
    else
      writeBatches(schema, table, columns, batches, mode, reads)

  // Through the target that a query's tasks use, which checks the folder of a new table before it
  // stores anything. False when the table is only to be created, and another writer did first
  private def writeFiles(
      schema: String,
      table: String,
      columns: Schema,
      batches: Seq[Batch],
      mode: ParquetWriteMode,
      reads: Seq[TableRead] = Nil
  ): Boolean =
    val writeId = ULID.newULIDString
    val target  = fileTarget(
      schema,
      table,
      writeId,
      append = mode == ParquetWriteMode.Append,
      ifNotExists = mode == ParquetWriteMode.ErrorIfExists,
      reads = () => reads
    )
    val commit = WriteCommit(writeId, target, tasks = 1)
    try
      target.prepare()
      val sink = target.sink(columns, columns.fields.indices)
      commit
        .start(0)
        .foreach(attempt =>
          commit.complete(
            0,
            attempt,
            sink.write(WriteFiles.prefix(writeId, 0, attempt), columns, batches.iterator)
          )
        )
      commit.commit()
      true
    catch
      case _: WvletLangException if target.lostToCreator =>
        false
    finally
      commit.finish()

  end writeFiles

  private def writeBatches(
      schema: String,
      table: String,
      columns: Schema,
      batches: Seq[Batch],
      mode: ParquetWriteMode,
      reads: Seq[TableRead]
  ): Unit =
    val before = files.flatMap(_.load(schema, table)).flatMap(IcebergRestFiles.uuidOf)
    if files.isEmpty then
      current(schema, table)
    val full = s"${name}.${schema}.${table}"
    val own  = IcebergRestReads(full, client, idOf(schema, table), requests, reads)
    def write(replaced: Option[Seq[String]], checked: Option[Option[Long]]): Unit =
      val pschema                                       = DataFileWriter.parquetSchemaOf(columns)
      def writerOf(options: ParquetDatasetWriteOptions) = client.newDatasetBatchWriter(
        idOf(schema, table),
        pschema,
        options
      )
      val writer =
        if mode == ParquetWriteMode.Overwrite then
          IcebergWriter.openReplace(replaced, own.snapshot, checked)(writerOf)
        else
          writerOf(IcebergWriter.optionsOf(mode))
      // The writer creates a missing table, in a folder that nobody checked. It looked the table
      // up when it opened, so it has the checked one if that is there before and after
      files.foreach { f =>
        val now =
          try
            f.load(schema, table).flatMap(IcebergRestFiles.uuidOf)
          catch
            case e: Throwable =>
              writer.abort()
              throw e
        if before.isEmpty || now != before then
          writer.abort()
          throw StatusCode
            .COMMIT_CONFLICT
            .newException(s"Cannot write table ${full}: it was dropped or replaced meanwhile")
      }
      IcebergWriter.commit(
        writer,
        pschema,
        columns,
        batches,
        beforeCommit =
          () =>
            own.check()
            QueryToken.check()
      )
    end write
    own.check()
    inSchema(schema)(
      requests.change(s"write table ${full}")(
        own.explaining {
          val replaced = own.replacedFiles(columns)
          own.commit(IcebergCheckedCommit.MaxRewrites)(write(replaced, _))
        }
      )
    )

  end writeBatches

end IcebergRestWriter

private[hosted] object IcebergRestWriter:
  // A write creates a missing table, so what it doesn't find is the schema
  def inSchema[A](schema: String)(body: => A): A =
    try
      body
    catch
      case e: WvletLangException if e.statusCode == StatusCode.TABLE_NOT_FOUND =>
        throw StatusCode.SCHEMA_NOT_FOUND.newException(e.getMessage)

end IcebergRestWriter
