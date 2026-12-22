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
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.DBType
import wvlet.lang.connector.Connector
import wvlet.lang.connector.ConnectorCatalogAdapter
import wvlet.lang.connector.DBConnector
import wvlet.lang.engine.catalog.hosted.HostedCatalog
import wvlet.lang.runner.engine.WvletEngineConnector
import wvlet.lang.runner.engine.WvletEngineSession

object ConnectorCatalogs:

  /**
    * Register every connector of the profile on the compiler by name, for `from
    * <connector>.<table>` and `use <connector>`. Catalogs connect on first use
    */
  def register(
      compiler: Compiler,
      profile: Profile,
      connectorOf: ConnectorConfig => Connector,
      isEngine: ConnectorConfig => Boolean
  ): Unit =
    registerHosted(compiler, profile, connectorOf)
    profile
      .connectors
      .filterNot(_.isHostedCatalog)
      .foreach { conn =>
        val connSchema                               = conn.schema.getOrElse("main")
        val catalogName                              = conn.catalog.getOrElse(conn.name)
        def lazyCatalogOf(name: String): LazyCatalog = LazyCatalog(
          name,
          conn.dbType,
          () => catalogOf(connectorOf(conn), conn, name, connSchema)
        )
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
        )
      }

  end register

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
