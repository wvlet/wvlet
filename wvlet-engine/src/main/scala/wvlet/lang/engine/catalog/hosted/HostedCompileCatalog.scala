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
import wvlet.lang.catalog.Catalog
import wvlet.lang.catalog.Catalog.TableName
import wvlet.lang.catalog.SQLFunction
import wvlet.lang.compiler.DBType

/**
  * The compile-time catalog of a [[HostedCatalog]], from which `<name>.<schema>.<table>` resolves
  * and is typed. It lists names only: the columns of a table are read when a query names it
  */
class HostedCompileCatalog(source: HostedCatalog) extends Catalog:

  override def currentDatabase: Option[String]         = None
  override def database(name: String): Option[Catalog] = None
  override def dbType: DBType                          = DBType.Wvlet
  override def catalogName: String                     = source.name

  private def readOnly: Nothing = throw HostedCompileCatalog.readOnly(source)

  override def listSchemaNames: Seq[String]          = source.schemas
  override def listSchemas: Seq[Catalog.TableSchema] = source
    .schemas
    .map(Catalog.TableSchema(Some(catalogName), _))

  override def schemaExists(schemaName: String): Boolean = source.schemas.contains(schemaName)

  override def getSchema(schemaName: String): Catalog.TableSchema =
    if !schemaExists(schemaName) then
      throw StatusCode
        .SCHEMA_NOT_FOUND
        .newException(s"Schema ${catalogName}.${schemaName} is not found")
    Catalog.TableSchema(Some(catalogName), schemaName)

  override def listTableNames(schemaName: String): Seq[String] = source.tables(schemaName)

  override def listTables(schemaName: String): Seq[Catalog.TableDef] = source
    .tables(schemaName)
    .map(t => Catalog.TableDef(TableName(Some(catalogName), Some(schemaName), t), Nil))

  override def findTable(schemaName: String, tableName: String): Option[Catalog.TableDef] = source
    .columns(schemaName, tableName)
    .map { s =>
      Catalog.TableDef(
        TableName(Some(catalogName), Some(schemaName), tableName),
        s.fields.map(f => Catalog.TableColumn(f.name, f.ptype.toDataType))
      )
    }

  override def getTable(schemaName: String, tableName: String): Catalog.TableDef = findTable(
    schemaName,
    tableName
  ).getOrElse(
    throw StatusCode
      .TABLE_NOT_FOUND
      .newException(s"Table ${catalogName}.${schemaName}.${tableName} is not found")
  )

  override def tableExists(schemaName: String, tableName: String): Boolean =
    findTable(schemaName, tableName).isDefined

  override def listFunctions: Seq[SQLFunction] = Nil

  override def createSchema(schema: Catalog.TableSchema, createMode: Catalog.CreateMode): Unit =
    readOnly

  override def createTable(table: Catalog.TableDef, createMode: Catalog.CreateMode): Unit = readOnly

  override def updateColumns(
      schemaName: String,
      tableName: String,
      columns: Seq[Catalog.TableColumn]
  ): Unit = readOnly

  override def updateTableProperties(
      schemaName: String,
      tableName: String,
      properties: Map[String, Any]
  ): Unit = readOnly

  override def updateDatabaseProperties(schemaName: String, properties: Map[String, Any]): Unit =
    readOnly

end HostedCompileCatalog

object HostedCompileCatalog:
  /** The error of a statement that `c`, a catalog that takes some writes, doesn't take */
  def notSupported(c: HostedCatalog, statement: String): Exception = StatusCode
    .NOT_IMPLEMENTED
    .newException(
      s"${statement} is not supported on the ${c.kind} ${c.name} (supported: save to, append to, " +
        "create table, and drop table)"
    )

  /** The error of a statement that changes `c` */
  def readOnly(c: HostedCatalog): Exception = StatusCode
    .NOT_IMPLEMENTED
    .newException(s"The ${c.kind} ${c.name} is read-only in Wvlet")
