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
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.connector.Connector
import wvlet.lang.connector.ConnectorCatalogAdapter
import wvlet.lang.connector.DBConnector
import wvlet.lang.engine.catalog.LocationCredentials
import wvlet.lang.engine.catalog.hosted.HostedCatalog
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
  def compileWith(profile: Profile, workEnv: WorkEnv): CompileWith =
    (compiler, compile) =>
      // Compiling may read the columns of files in a named location
      val credentials = LocationCredentials(compiler.principal, compiler.accessControl)
      Control.withResource(ConnectorProvider(workEnv, locationCredentials = Some(credentials))) {
        provider =>
          compiler.setServedCatalogs(profile.servedCatalogs)
          register(
            compiler,
            profile,
            provider.getConnector,
            c => provider.isEngineType(c.`type`),
            skipsFailedLookups = true
          )
          compile()
      }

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
