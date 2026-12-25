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

import wvlet.lang.catalog.Catalog
import wvlet.lang.catalog.Catalog.TableName
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.InMemoryCatalog
import wvlet.lang.catalog.LazyCatalog
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.SourceIO
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.connector.SqlConnector
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.compiler.remote.RemoteAccess
import wvlet.lang.model.DataType
import wvlet.lang.model.plan.TablePin
import wvlet.lang.runner.compat.DriverInstall
import wvlet.lang.runner.connector.SqlConnectorProvider
import wvlet.lang.runner.engine.WvletEngineSession
import wvlet.uni.log.LogSupport

import scala.collection.mutable
import scala.util.control.NonFatal

/**
  * The catalog that types the source tables of a build's models. It doesn't show the relations the
  * models persist to (`isTarget`): what an earlier build left there may have other columns than
  * this build writes. Each table is looked up once, so planning again needs no open connection
  */
private[runner] class BuildSourceCatalog(underlying: Catalog, isTarget: TableName => Boolean)
    extends LazyCatalog(underlying.catalogName, underlying.dbType, () => underlying):

  private val found = mutable.Map.empty[(TableName, String), Option[Catalog.TableDef]]

  override def findTable(tableName: TableName, defaultSchema: String): Option[Catalog.TableDef] =
    synchronized {
      found.getOrElseUpdate(
        (tableName, defaultSchema),
        if isTarget(tableName) then
          None
        else
          underlying.findTable(tableName, defaultSchema)
      )
    }

  override def findTable(schemaName: String, tableName: String): Option[Catalog.TableDef] =
    findTable(TableName(None, Some(schemaName), tableName), schemaName)

  override def findTableAt(
      tableName: TableName,
      defaultSchema: String,
      pin: TablePin
  ): Option[Catalog.TableDef] = underlying.findTableAt(tableName, defaultSchema, pin)

end BuildSourceCatalog

private[runner] object BuildSourceCatalog extends LogSupport:

  /**
    * Run `body` with the catalog of the profile's default engine, open until `body` returns. None
    * for an engine whose tables this can't look up, whose sources stay untyped
    */
  def withCatalogOf[A](profile: Profile, workEnv: WorkEnv)(body: Option[Catalog] => A): A =
    val engine = profile.defaultEngine
    if WvletEngineSession.isInProcess(engine) then
      val session = WvletEngineSession(withExistingStorage(engine, workEnv.path), workEnv.path)
      try body(Some(session.catalog))
      finally session.close()
    else if engine.dbType == DBType.DuckDB || engine.dbType == DBType.Trino then
      val provider = SqlConnectorProvider(profile)
      try
        if engine.dbType == DBType.DuckDB then
          // Without its driver, DuckDB can't tell the columns of files either
          tolerant(s"Can't load DuckDB")(())(DriverInstall.duckdb())
        body(Some(SqlTableCatalog(engine, () => provider.getConnector(engine))))
      finally
        provider.close()
    else
      body(None)

  // Opening a session creates its storage folders, which planning must not do. A folder that isn't
  // there holds no source
  def withExistingStorage(engine: ConnectorConfig, workFolder: String): ConnectorConfig =
    def isMissing(folder: String): Boolean =
      !RemoteAccess.isRemote(folder) && {
        val path =
          if SourceIO.isAbsolutePath(folder) then
            folder
          else
            s"${workFolder}/${folder}"
        !SourceIO.existsFile(path)
      }
    val missing = Seq("warehouse", "lstore", "lstoreSchemas").filter(key =>
      engine.properties.get(key).exists(dir => isMissing(dir.toString))
    )
    engine.copy(properties = engine.properties -- missing)

  /** Whether `engine` is a DuckDB database that isn't there before the build creates it */
  def hasNoTables(engine: ConnectorConfig): Boolean =
    engine.dbType == DBType.DuckDB &&
      !engine.properties.get("path").exists(p => SourceIO.existsFile(p.toString))

  private def tolerant[A](what: String)(default: => A)(body: => A): A =
    try
      body
    catch
      case NonFatal(e) =>
        warn(s"${what}, so source columns are not checked: ${e.getMessage}")
        default

  /**
    * The tables of DuckDB or Trino, each looked up in `information_schema` when a query names it.
    * When the engine can't be reached, no table is found, and planning goes on without its types
    */
  class SqlTableCatalog(engine: ConnectorConfig, connector: () => SqlConnector)
      extends InMemoryCatalog(engine.catalog.getOrElse(engine.name), Nil, engine.dbType):

    private val isDuckDB = engine.dbType == DBType.DuckDB
    // An in-memory database has no table before the build, but those that `prepareTPCH` generates,
    // which stay untyped
    private var isReachable = !hasNoTables(engine)

    override def findTable(schemaName: String, tableName: String): Option[Catalog.TableDef] =
      findTable(TableName(None, Some(schemaName), tableName), schemaName)

    override def findTable(tableName: TableName, defaultSchema: String): Option[Catalog.TableDef] =
      val schema = tableName.schema.getOrElse(defaultSchema)
      if !isReachable then
        None
      else
        tolerant(s"Can't read the columns of ${tableName.fullName} on ${engine.name}") {
          // One name may be of a catalog that isn't there; don't ask an engine that is down again
          isReachable = answers
          Option.empty[Catalog.TableDef]
        } {
          columnsQuery(tableName.catalog.orElse(engine.catalog), schema, tableName.name).flatMap {
            sql =>
              given QueryProgressMonitor = QueryProgressMonitor.noOp
              val columns                = connector()
                .execute(sql)
                .rows
                .map(_.values)
                .collect { case Seq(Some(name), Some(tpe), _*) =>
                  Catalog.TableColumn(name, typeOf(tpe))
                }
              Option.when(columns.nonEmpty)(
                Catalog.TableDef(TableName(None, Some(schema), tableName.name), columns)
              )
          }
        }

    private def answers: Boolean =
      try
        connector().execute("select 1")(using QueryProgressMonitor.noOp)
        true
      catch
        case NonFatal(_) =>
          false

    private def typeOf(name: String): DataType =
      try
        DataType.parse(name.toLowerCase)
      catch
        case NonFatal(_) =>
          DataType.AnyType

    private def columnsQuery(
        catalog: Option[String],
        schema: String,
        table: String
    ): Option[String] =
      def lit(s: String): String                      = s"'${s.replace("'", "''")}'"
      def select(from: String, where: String): String =
        s"select column_name, data_type from ${from} where ${where} order by ordinal_position"
      if isDuckDB then
        val database = catalog.map(c => s"lower(${lit(c)})").getOrElse("lower(current_database())")
        Some(
          select(
            "information_schema.columns",
            s"lower(table_catalog) = ${database} and lower(table_schema) = lower(${lit(
                schema
              )}) and lower(table_name) = lower(${lit(table)})"
          )
        )
      else
        // Trino stores names in lower case
        catalog.map(c =>
          select(
            s""""${c.replace("\"", "\"\"")}".information_schema.columns""",
            s"table_schema = ${lit(schema.toLowerCase)} and table_name = ${lit(table.toLowerCase)}"
          )
        )

    end columnsQuery

  end SqlTableCatalog

end BuildSourceCatalog
