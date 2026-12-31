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
    * incrementally. Returns the number of loaded rows. Columns have the types of `schemaFields`,
    * and those that JSON values of a source can't always be read as, such as arrays, the types that
    * DuckDB finds in the rows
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
          s"""create or replace table "${stagingTable}" as select * from ${jsonRowsOf(
              engine,
              filePath,
              schemaFields
            )}"""
        )
      else
        val columns = schemaFields
          .map { f =>
            val tpe = duckdbTypeOf(f.dataType).getOrElse("VARCHAR")
            s"${engine.dbType.identifierQuote(f.name.name)} ${tpe}"
          }
          .mkString(", ")
        engine.execute(s"""create or replace table "${stagingTable}" (${columns})""")
      rowCount
    finally
      Files.deleteIfExists(file)
    end try

  end loadJsonRows

  /** The table function for the rows of a JSON lines file, in the order of `schemaFields` */
  private def jsonRowsOf(
      engine: DBConnector,
      filePath: String,
      schemaFields: Seq[NamedType]
  ): String =
    val literal = engine.dbType.stringLiteral
    val file    = s"${literal(filePath)}, format = 'newline_delimited'"
    def guess(options: String): List[(String, String)] =
      engine.runQuery(s"describe select * from read_json(${file}${options})") { rs =>
        val columns = List.newBuilder[(String, String)]
        while rs.next() do
          columns += rs.getString("column_name") -> rs.getString("column_type")
        columns.result()
      }
    // Reading with `columns` takes only ISO dates, so text like 01-02-2024 must stay text. With
    // these formats, DuckDB doesn't find times with a zone, which can be read
    val isoTypes =
      guess(", dateformat = '%Y-%m-%d', timestampformat = '%Y-%m-%d %H:%M:%S.%f'").toMap
    val guessed = guess("").map { (n, t) =>
      n -> (
        if t.contains("WITH TIME ZONE") then
          t
        else
          isoTypes.getOrElse(n, t)
      )
    }
    // The keys of the rows, as another name reads as NULL
    val declared = schemaFields.map { f =>
      val name  = f.name.name
      val found = guessed.find(_._1 == name).orElse(guessed.find(_._1.equalsIgnoreCase(name)))
      val tpe   =
        (duckdbTypeOf(f.dataType), found.map(_._2)) match
          // DuckDB's HUGEINT is a long in Wvlet, too
          case (Some("BIGINT"), Some("HUGEINT" | "UBIGINT" | "DOUBLE")) =>
            "HUGEINT"
          case (declared, guess) =>
            declared.orElse(guess.filter(_ != "\"NULL\"")).getOrElse("VARCHAR")
      found.fold(name)(_._1) -> tpe
    }
    val others  = guessed.filterNot((n, _) => declared.exists(_._1 == n))
    val columns = (declared ++ others).map((n, t) => s"${literal(n)}: ${literal(t)}")
    s"read_json(${file}, columns = {${columns.mkString(", ")}})"

  end jsonRowsOf

  /**
    * The DuckDB type that the JSON values of any source can be read as, which are numbers from JDBC
    * and text from Trino. None for the others: arrays, maps, and structs may be text, and so may
    * the zones of times, which DuckDB doesn't read
    */
  private def duckdbTypeOf(dataType: DataType): Option[String] =
    dataType match
      case DataType.ByteType =>
        Some("TINYINT")
      case DataType.ShortType =>
        Some("SMALLINT")
      case DataType.IntType =>
        Some("INTEGER")
      case DataType.LongType =>
        Some("BIGINT")
      // A `float` of some engines has 64 bits
      case DataType.FloatType | DataType.RealType | DataType.DoubleType =>
        Some("DOUBLE")
      case DataType.DecimalType(DataType.IntConstant(p), DataType.IntConstant(s))
          if p >= 1 && p <= 38 && s >= 0 && s <= p =>
        Some(s"DECIMAL(${p}, ${s})")
      case DataType.BooleanType =>
        Some("BOOLEAN")
      case DataType.StringType | _: DataType.VarcharType | _: DataType.CharType =>
        Some("VARCHAR")
      case DataType.DateType =>
        Some("DATE")
      case DataType.TimestampType(DataType.TimestampField.TIMESTAMP, false, _) =>
        Some("TIMESTAMP")
      case _ =>
        None

end SourceTableStaging
