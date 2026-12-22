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
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.engine.catalog.ParquetSource
import wvlet.lang.engine.vector.Schema

/**
  * A catalog that a service hosts, whose tables the engine reads as `<name>.<schema>.<table>`. It
  * answers which file holds a table's metadata and how to reach it; the engine reads the files as
  * it reads those of any remote table. Nothing is asked of the service until a query names it
  */
trait HostedCatalog extends AutoCloseable:
  /** The connector's name, the first part of its tables' names */
  def name: String

  /** What the service is, for messages, such as `Iceberg REST catalog` */
  def kind: String

  /** The schema of `<name>.<table>` */
  def defaultSchema: String

  def schemas: Seq[String]
  def tables(schema: String): Seq[String]

  /** The current version of a table, as table `as` of the engine; None when it doesn't exist */
  def find(schema: String, table: String, as: String): Option[ParquetSource]

  /** The columns of the current version of a table */
  def columns(schema: String, table: String): Option[Schema]

object HostedCatalog:
  /** The schema of `<name>.<table>`: the connector's `schema` */
  def defaultSchemaOf(c: ConnectorConfig): String = c.schema.getOrElse("default")

  /** The catalog that connector `c` describes. No request is sent */
  def of(c: ConnectorConfig): HostedCatalog =
    c.`type`.toLowerCase match
      case ConnectorConfig.IcebergRest =>
        IcebergRestTables.of(c)
      case ConnectorConfig.Unity =>
        UnityTables.of(c)
      case other =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"Connector '${c.name}' of type ${other} is not a catalog")
