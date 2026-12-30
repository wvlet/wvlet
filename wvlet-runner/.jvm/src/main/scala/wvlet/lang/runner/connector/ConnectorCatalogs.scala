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
import wvlet.lang.catalog.Catalog
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.LazyCatalog
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.CompileWith
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.GlobalContext
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.connector.Connector
import wvlet.lang.connector.ConnectorCatalogAdapter
import wvlet.lang.connector.DBConnector
import wvlet.lang.engine.catalog.LocationCredentials
import wvlet.lang.engine.catalog.hosted.HostedCatalog
import wvlet.lang.runner.engine.SharedDatabase
import wvlet.lang.runner.engine.SharedDatabases
import wvlet.lang.runner.engine.WvletEngineConnector
import wvlet.lang.runner.engine.WvletEngineSession
import wvlet.uni.control.Control
import wvlet.uni.log.LogSupport

import scala.util.control.NonFatal

object ConnectorCatalogs extends LogSupport:

  /**
    * Register every connector of the profile on the compiler by name, for `from
    * <connector>.<table>` and `use <connector>`. Catalogs connect on first use
    */
  def register(
      compiler: Compiler,
      profile: Profile,
      connectorOf: ConnectorConfig => Connector,
      isEngine: ConnectorConfig => Boolean,
      skipsFailedLookups: Boolean = false
  ): Unit =
    registerHosted(compiler, profile, connectorOf)
    profile
      .connectors
      .filterNot(_.isHostedCatalog)
      .foreach { conn =>
        val connSchema                               = conn.schema.getOrElse(conn.connectionSchema)
        val catalogName                              = catalogNameOf(conn)
        def lazyCatalogOf(name: String): LazyCatalog =
          def build(): Catalog = catalogOf(connectorOf(conn), conn, name, connSchema)
          if skipsFailedLookups then
            LenientCatalog(conn.name, name, conn.dbType, () => build())
          else
            LazyCatalog(name, conn.dbType, () => build())
        compiler.addConnectorCatalog(
          conn.name,
          lazyCatalogOf(catalogName),
          connSchema,
          // Engines may span multiple catalogs (e.g. Trino), addressable with 4-part
          // <connector>.<catalog>.<schema>.<table> names
          catalogProvider =
            if isEngine(conn) then
              Some(lazyCatalogOf)
            else
              None
          ,
          isDefault = conn.name == profile.defaultEngine.name
        )
      }

  end register

  /**
    * The catalog that holds a connector's tables: `wvlet` for the in-process engine, whatever the
    * profile calls its connector, so that a grant covers a table by every name. A DuckDB connector
    * needs no `catalog`: DuckDB names the one in memory `memory`, and that of a file after the file
    */
  private[runner] def catalogNameOf(conn: ConnectorConfig): String = WvletEngineSession
    .defaultCatalogName(conn)
    .getOrElse {
      if !conn.`type`.equalsIgnoreCase("duckdb") then
        conn.name
      else
        conn.properties.get("path").map(_.toString).filter(p => p.nonEmpty && p != ":memory:") match
          case None =>
            "memory"
          case Some(path) =>
            val name = path.split("[/\\\\]").last.split('.').find(_.nonEmpty).getOrElse(path)
            // Names that DuckDB keeps for itself
            if Set("main", "temp", "system").contains(name.toLowerCase) then
              s"${name}_db"
            else
              name
    }

  /**
    * Compiles with the tables of the profile's connectors, open only while compiling. A connector
    * that can't be read leaves its tables unresolved, so that it fails the stages that read it, not
    * every flow of their files
    */
  def compileWith(
      profile: Profile,
      workEnv: WorkEnv,
      sharedDatabases: Option[SharedDatabases] = None
  ): CompileWith =
    (compiler, compile) =>
      // Compiling may read the columns of files in a named location
      val credentials = LocationCredentials(compiler.principal, compiler.accessControl)
      Control.withResource(
        ConnectorProvider(
          workEnv,
          locationCredentials = Some(credentials),
          sharedDatabases = sharedDatabases
        )
      ) { provider =>
        compiler.setServedCatalogs(profile.servedCatalogs)
        register(
          compiler,
          profile,
          provider.getConnector,
          c => provider.isEngineType(c.`type`),
          skipsFailedLookups = true
        )
        shareDatabases(
          compiler.global,
          provider,
          profile,
          profile.connectors.filter(WvletEngineSession.isInProcess),
          provider.getConnector
        )
        compile()
      }

  /**
    * Lets the statements of `global`, and the in-process `engines` they run on, read the databases
    * that the server shares by name. It is done again before each statement, as the server may get
    * new ones. The first engine is the one that reads them while a SQL connector is active
    */
  def shareDatabases(
      global: GlobalContext,
      provider: ConnectorProvider,
      profile: Profile,
      engines: Seq[ConnectorConfig],
      connectorOf: ConnectorConfig => Connector
  ): Unit = provider
    .sharedDatabases
    .filter(_ => engines.nonEmpty)
    .foreach { shared =>
      global.sharesDatabases = true
      val databases = shared.current()
      global.sharedDatabaseFolders = databases.map(_.root)
      if databases.nonEmpty then
        val sessions = sessionsOf(engines, connectorOf)
        val names    = SharedDatabases.attach(databases, sessions, catalogNamesOf(profile)).toSet
        val known    = global.engineDatabaseNames
        // What was compiled takes such a name for the database, and the engine for its own schema
        databases
          .map(_.name)
          .find(n => known(n) && !names(n) && !sessions.forall(_.isDatabase(n)))
          .foreach { n =>
            throw StatusCode
              .INVALID_ARGUMENT
              .newException(s"${n} names both a shared database and a schema of this engine")
          }
        (names -- known).foreach(n => global.addEngineDatabase(n, sessions.head.databaseCatalog(n)))
    }

  /** The databases of the server that queries with `profile` can read by name */
  def readableDatabases(provider: ConnectorProvider, profile: Profile): Seq[SharedDatabase] =
    val databases = provider.sharedDatabases.toSeq.flatMap(_.current())
    if databases.isEmpty then
      Nil
    else
      val sessions = sessionsOf(inProcessEnginesOf(profile), provider.getConnector)
      val names    = SharedDatabases.attach(databases, sessions, catalogNamesOf(profile)).toSet
      databases.filter(d => names(d.name))

  private def sessionsOf(
      engines: Seq[ConnectorConfig],
      connectorOf: ConnectorConfig => Connector
  ): Seq[WvletEngineSession] = engines
    .distinct
    .map(connectorOf)
    .collect { case w: WvletEngineConnector =>
      w.session
    }

  /** The in-process engines of queries. The first one reads local files for SQL connectors */
  private[runner] def inProcessEnginesOf(profile: Profile): Seq[ConnectorConfig] =
    profile.connectors.filter(WvletEngineSession.isInProcess).distinct match
      case Seq() =>
        Seq(Profile.defaultWvletProfile.defaultEngine)
      case engines =>
        engines

  /** The names, in lower case, that lead to a connector or a catalog of the profile */
  private[runner] def catalogNamesOf(profile: Profile): Set[String] = (
    profile.connectors.flatMap(c => Seq(c.name, catalogNameOf(c))) ++
      profile.servedCatalogs.values.flatten
  ).map(_.toLowerCase).toSet

  /** Finds no table, with a warning, when the connector can't be read */
  private class LenientCatalog(
      connector: String,
      name: String,
      dbType: DBType,
      build: () => Catalog
  ) extends LazyCatalog(name, dbType, build):
    override def findTable(schemaName: String, tableName: String): Option[Catalog.TableDef] =
      try
        super.findTable(schemaName, tableName)
      catch
        case NonFatal(e) =>
          warn(s"Can't look up ${schemaName}.${tableName} on '${connector}': ${e.getMessage}")
          None

  // The tables of hosted catalogs are read by the profile's in-process engine, so they carry no
  // connector name, like those of an imported database
  private def registerHosted(
      compiler: Compiler,
      profile: Profile,
      connectorOf: ConnectorConfig => Connector
  ): Unit = profile
    .connectors
    .find(c => WvletEngineSession.isInProcess(c) && c.hostedCatalogs.nonEmpty)
    .foreach { engine =>
      engine
        .hostedCatalogs
        .foreach { c =>
          compiler.addHostedCatalog(
            c.name,
            LazyCatalog(
              c.name,
              DBType.Wvlet,
              () =>
                connectorOf(engine) match
                  case w: WvletEngineConnector =>
                    w.session.hostedCatalog(c.name)
                  case other =>
                    throw StatusCode
                      .UNEXPECTED_STATE
                      .newException(s"${other.name} is not an in-process wvlet engine")
            ),
            HostedCatalog.defaultSchemaOf(c)
          )
        }
    }

  /**
    * The compiler-facing [[Catalog]] of a connector: SQL engines expose their database catalog;
    * source connectors expose their [[wvlet.lang.connector.CatalogProvider]] tables through a
    * read-only adapter
    */
  def catalogOf(
      connector: Connector,
      config: ConnectorConfig,
      catalogName: String,
      schema: String
  ): Catalog =
    connector match
      case db: DBConnector =>
        db.getCatalog(catalogName, schema)
      case w: WvletEngineConnector =>
        w.session.catalog
      case other =>
        other
          .catalog
          .map(provider => ConnectorCatalogAdapter(catalogName, provider))
          .getOrElse(
            throw StatusCode
              .INVALID_ARGUMENT
              .newException(
                s"Connector '${config.name}' (${other.connectorType}) exposes no tables"
              )
          )

end ConnectorCatalogs
