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

import wvlet.lang.api.StatusCode
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.QueryCancel
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.connector.CancellableStatement
import wvlet.lang.connector.Connector
import wvlet.lang.connector.DBConnector
import wvlet.lang.model.DataType.NamedType
import wvlet.lang.model.plan.Relation
import wvlet.lang.runner.connector.LocalFileExport
import wvlet.lang.runner.connector.RemoteEstimate
import wvlet.lang.runner.connector.RemoteFragmentSource
import wvlet.lang.runner.connector.SourceTableStaging
import wvlet.lang.runner.engine.WvletEngineConnector
import wvlet.lang.runner.engine.WvletEngineSession

import scala.util.Using

/** A stage engine that also reads tables of other connectors */
private[runner] trait FederatedStageEngine extends FlowStageEngine:

  /**
    * Make the table `qualifiedName` of another connector readable as `stagingTable` on this engine,
    * with the compile-time columns `schemaFields`: a copy, or a table read from the connector when
    * scanned. Returns the number of rows when known
    */
  def stageForeignTable(
      source: Connector,
      qualifiedName: List[String],
      stagingTable: String,
      schemaFields: Seq[NamedType],
      engineName: String
  ): Option[Long]

  /**
    * Register `sql`, a part of a stage's query that runs on the connector `source`, as
    * `stagingTable`, read from the connector when the stage scans it. Only the wvlet engine reads
    * parts; SQL engines copy whole tables with [[stageForeignTable]]. `parquet` reads DuckDB parts
    * through a temporary Parquet file, and `sendsKeys` lets the part's query hold join keys
    */
  def stageRemotePart(
      source: DBConnector,
      stagingTable: String,
      sql: String,
      fields: Seq[NamedType],
      estimate: () => RemoteEstimate,
      parquet: Boolean,
      sendsKeys: Boolean
  ): Unit =
    throw StatusCode.NOT_IMPLEMENTED.newException(s"Stages on ${dbType} can't read remote parts")

end FederatedStageEngine

private[runner] object FederatedStageEngine:

  /**
    * The stage engine of a connector: SQL for a [[DBConnector]], plans for the in-process wvlet
    * engine. Other connectors (e.g. Slack) cannot run stages
    */
  def of(connector: Connector): FederatedStageEngine =
    connector match
      case db: DBConnector =>
        DBStageEngine(db)
      case w: WvletEngineConnector =>
        FederatedWvletStageEngine(w.session)
      case other =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"Connector '${other.name}' (${other
                .connectorType}) is not a SQL engine and cannot run a stage"
          )

  /** Whether stages can run on the connector (a SQL engine or the in-process wvlet engine) */
  def canRunStages(connector: Connector): Boolean =
    connector match
      case _: DBConnector | _: WvletEngineConnector =>
        true
      case _ =>
        false

end FederatedStageEngine

/** Stages as SQL statements on a [[DBConnector]] */
private[runner] class DBStageEngine(val db: DBConnector)
    extends SqlStageEngine
    with FederatedStageEngine:
  override def dbType: DBType = db.dbType

  override def activationSource(using Context): ActivationSource = DBActivationSource(db)

  override protected def execute(sql: String): Unit = db.execute(sql)

  // The scheduler stops the statement by its hooks, and `QueryCancel.runStoppable` by `onStop`
  private def stoppable[A](hooks: StatementHooks)(run: (CancellableStatement => Unit) => A): A =
    @volatile
    var running: Option[CancellableStatement] = None
    QueryCancel.onStop(() => running.foreach(_.cancel())) {
      run { stmt =>
        running = Some(stmt)
        hooks.register(stmt)
      }
    }

  override protected def executeCancellable(sql: String, hooks: StatementHooks): Unit =
    stoppable(hooks)(db.executeCancellable(sql, _, hooks.deregister))

  override protected def queryColumns(sql: String, hooks: StatementHooks): List[String] =
    stoppable(hooks)(db.queryColumnsCancellable(sql, _, hooks.deregister))

  override protected def queryJsonRows(sql: String): List[String] = db.queryJsonRows(sql)

  override def query(query: Relation, rowLimit: Int)(using ctx: Context): TableRows =
    val sql = GenSQL.generateSQLFromRelation(query, addHeader = false).sql
    SqlTableRows.query(db, sql, rowLimit)(using ctx.queryProgressMonitor)

  override def stageForeignTable(
      source: Connector,
      qualifiedName: List[String],
      stagingTable: String,
      schemaFields: Seq[NamedType],
      engineName: String
  ): Option[Long] = Some(
    SourceTableStaging.stageTable(source, qualifiedName, db, engineName, stagingTable, schemaFields)
  )

end DBStageEngine

/** Tables of a SQL engine, read with SQL */
private[runner] class DBActivationSource(val db: DBConnector) extends ActivationSource:
  override def jsonRows(table: String, limit: Int): List[String] = db.queryJsonRows(
    s"""select * from "${table}" limit ${limit}"""
  )

  // Engines with native `COPY TO` (DuckDB) write the file directly; others (e.g. Trino) stream
  // the rows page by page into the wvlet engine's file writers
  override def exportToFile(table: String, path: String, format: String): Unit =
    if db.dbType.supportSaveAsFile then
      db.withSession { conn =>
        Using.resource(conn.createStatement()) { stmt =>
          QueryCancel.onStop(() => stmt.cancel())(
            stmt.execute(FlowStageEngine.copyToFileSQL(table, path, format))
          )
        }
      }
    else
      given QueryProgressMonitor = QueryProgressMonitor.noOp
      LocalFileExport.write(
        db,
        s"""select * from "${table}"""",
        path,
        FlowStageEngine.fileWriterOptions(format)
      )

end DBActivationSource

/** Stages on the in-process wvlet engine that read tables of other connectors */
private[runner] class FederatedWvletStageEngine(session: WvletEngineSession)
    extends WvletStageEngine(session)
    with FederatedStageEngine:

  override def stageForeignTable(
      source: Connector,
      qualifiedName: List[String],
      stagingTable: String,
      schemaFields: Seq[NamedType],
      engineName: String
  ): Option[Long] =
    // Not locked: registering the staged table locks the session by itself
    SourceTableStaging.stageTableOnEngine(
      source,
      qualifiedName,
      session,
      stagingTable,
      schemaFields
    )

  override def stageRemotePart(
      source: DBConnector,
      stagingTable: String,
      sql: String,
      fields: Seq[NamedType],
      estimate: () => RemoteEstimate,
      parquet: Boolean,
      sendsKeys: Boolean
  ): Unit = session.registerTemporary(
    RemoteFragmentSource.ofSQL(
      source,
      stagingTable,
      sql,
      fields,
      budget = None,
      estimate,
      parquet,
      sendsKeys
    )
  )

end FederatedWvletStageEngine
