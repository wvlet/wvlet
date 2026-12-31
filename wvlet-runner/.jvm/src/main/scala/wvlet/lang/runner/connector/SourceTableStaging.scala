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

import wvlet.lang.api.StatusCode
import wvlet.lang.compiler.DBType
import wvlet.lang.connector.CatalogProvider
import wvlet.lang.connector.Connector
import wvlet.lang.connector.DBConnector
import wvlet.lang.connector.KeyedTable
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.lstore.FreshTable
import wvlet.lang.engine.catalog.lstore.MirroredTable
import wvlet.lang.model.DataType
import wvlet.lang.model.DataType.NamedType
import wvlet.lang.model.plan.TableScan
import wvlet.lang.runner.engine.WvletEngineSession
import wvlet.uni.log.LogSupport

import java.nio.charset.StandardCharsets
import java.nio.file.Files

/**
  * Moves rows between connectors for cross-connector staging: reads a table engine-independently as
  * JSON lines and lands them in a staging table on a SQL engine (#1861 Phase 2/3), or registers it
  * on the in-process wvlet engine as a typed [[RemoteFragmentSource]]
  */
object SourceTableStaging extends LogSupport:

  /** The name of the table of a scan with its catalog and schema, as far as they are known */
  def qualifiedNameOf(scan: TableScan): List[String] =
    scan.name.catalog.toList ++ scan.name.schema :+ scan.name.name

  /** The query for all rows of a table */
  private[connector] def selectAll(db: DBConnector, qualifiedName: List[String]): String =
    val parts =
      if db.dbType.supportCatalogNames then
        qualifiedName
      else
        qualifiedName.takeRight(2)
    // Quote each identifier part: source engines have their own casing/keyword rules
    s"select * from ${parts.map(db.dbType.identifierQuote(_)).mkString(".")}"

  /**
    * Stream every row of a connector's table as JSON object strings through `body`, without
    * materializing the table. The iterator is only valid inside `body`
    */
  def streamTableAsJsonRows[U](source: Connector, qualifiedName: List[String])(
      body: Iterator[String] => U
  ): U =
    source match
      case db: DBConnector =>
        db.streamJsonRows(selectAll(db, qualifiedName))(body)
      case other =>
        val rows = other
          .catalog
          .map(_.scan(qualifiedName.last))
          .getOrElse(
            throw StatusCode
              .INVALID_ARGUMENT
              .newException(
                s"Connector '${other.name}' (${other.connectorType}) exposes no tables to read"
              )
          )
        body(rows.iterator)

  /**
    * Copy a source connector's table into `stagingTable` on the target engine, streaming rows as
    * JSON lines through a temporary file. Returns the number of staged rows. `schemaFields` builds
    * the empty table when there are no rows (read_json_auto cannot infer a schema from an empty
    * file)
    */
  def stageTable(
      source: Connector,
      qualifiedName: List[String],
      engine: DBConnector,
      engineName: String,
      stagingTable: String,
      schemaFields: Seq[NamedType]
  ): Long =
    streamTableAsJsonRows(source, qualifiedName) { rows =>
      loadJsonRows(engine, engineName, stagingTable, rows, schemaFields)
    }

  /**
    * Copy the rows of a keyed table (OLTP) that `access` selects into `stagingTable` on the target
    * engine, read in the statement's shared transaction `txn`. Returns the number of staged rows
    */
  def stageKeyedTable(
      table: KeyedTable,
      txn: SharedKeyedTransaction,
      access: KeyAccess,
      engine: DBConnector,
      engineName: String,
      stagingTable: String,
      schemaFields: Seq[NamedType]
  ): Long =
    val rows = txn.rows(table, access).iterator.map(table.rowJson)
    loadJsonRows(engine, engineName, stagingTable, rows, schemaFields)

  /**
    * Register a source connector's table as `stagingTable` on the in-process wvlet engine
    * `session`, read from the connector when a query scans it ([[RemoteFragmentSource]]). Columns
    * follow `schemaFields` (the compile-time table schema) when given; otherwise they come from the
    * connector. Returns the number of rows when known without reading the table. Wide scans of a
    * keyed table read its `mirror` when given ([[FreshTable]])
    */
  def stageTableOnEngine(
      source: Connector,
      qualifiedName: List[String],
      session: WvletEngineSession,
      stagingTable: String,
      schemaFields: Seq[NamedType],
      keyed: Option[(SharedKeyedTransaction, KeyAccess)] = None,
      mirror: Option[MirroredTable] = None
  ): Option[Long] =
    val table =
      keyed match
        case Some((txn, access)) =>
          val rows = RemoteFragmentSource.ofKeyedTable(
            source,
            stagingTable,
            qualifiedName.last,
            schemaFields,
            Some(txn),
            access,
            mirror.map(_.mirror)
          )
          mirror
            // A key read that the statement itself tells needs no more than the store
            .filterNot(_ => access != KeyAccess.all && rows.readsFewRows(ScanSpec()))
            .flatMap(FreshTable.of(stagingTable, _, () => txn.read(_.readVersion), rows))
            .getOrElse(rows)
        case None =>
          RemoteFragmentSource.ofTable(source, stagingTable, qualifiedName, schemaFields)
    session.registerTemporary(table)
    table.estimatedRows

  end stageTableOnEngine

  /** The log line for a staged table, with its row count when known */
  def stagedMessage(table: String, stagingTable: String, rowCount: Option[Long]): String =
    rowCount match
      case Some(n) =>
        s"Staged ${table} (${n} rows) as ${stagingTable}"
      case None =>
        s"Staged ${table} as ${stagingTable}, read when scanned"

  /**
    * Land JSON rows in `stagingTable` on the target engine, consuming the row iterator
    * incrementally. Returns the number of loaded rows
    */
  def loadJsonRows(
      engine: DBConnector,
      engineName: String,
      stagingTable: String,
      rows: Iterator[String],
      schemaFields: Seq[NamedType]
  ): Long =
    if engine.dbType != DBType.DuckDB then
      throw StatusCode
        .NOT_IMPLEMENTED
        .newException(
          s"Staging into '${engineName}' (${engine.dbType}) is not supported yet; " +
            "use the wvlet engine (or DuckDB) as the staging target"
        )
    val file = Files.createTempFile(s"wv_staging_", ".jsonl")
    // DuckDB accepts forward slashes on every platform; backslashes would need escaping in
    // the SQL literal
    val filePath = file.toAbsolutePath.toString.replace('\\', '/')
    try
      var rowCount = 0L
      scala
        .util
        .Using
        .resource(Files.newBufferedWriter(file, StandardCharsets.UTF_8)) { writer =>
          rows.foreach { row =>
            writer.write(row)
            writer.newLine()
            rowCount += 1
          }
        }
      if rowCount > 0 then
        engine.execute(
          s"""create or replace table "${stagingTable}" as select * from read_json_auto(${engine
              .dbType
              .stringLiteral(filePath)})"""
        )
      else
        val columns = schemaFields
          .map(f => s"${engine.dbType.identifierQuote(f.name.name)} ${duckdbTypeOf(f.dataType)}")
          .mkString(", ")
        engine.execute(s"""create or replace table "${stagingTable}" (${columns})""")
      rowCount
    finally
      Files.deleteIfExists(file)

  end loadJsonRows

  // Best-effort mapping of resolved wvlet types to DuckDB column types for empty staging
  // tables; anything uncommon degrades to VARCHAR (the staging table is empty anyway)
  def duckdbTypeOf(dataType: DataType): String =
    dataType match
      case DataType.IntType =>
        "INTEGER"
      case DataType.LongType =>
        "BIGINT"
      case DataType.FloatType =>
        "FLOAT"
      case DataType.DoubleType =>
        "DOUBLE"
      case DataType.BooleanType =>
        "BOOLEAN"
      case DataType.DateType =>
        "DATE"
      case _: DataType.TimestampType =>
        "TIMESTAMP"
      case _ =>
        "VARCHAR"

end SourceTableStaging
