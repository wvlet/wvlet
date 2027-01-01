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
package wvlet.lang.access

import wvlet.lang.api.StatusCode
import wvlet.lang.catalog.Catalog
import wvlet.lang.catalog.SQLFunction
import wvlet.lang.compiler.DBType
import wvlet.lang.model.DataType
import wvlet.lang.model.plan.TablePin

/**
  * A [[Catalog]] that shows a principal only the schemas and tables it has `usage` on. Hidden
  * objects are absent: lookups return None and listings skip them, so name resolution reports them
  * as not found, exactly like objects that don't exist
  *
  * @param served
  *   false for a catalog its connection doesn't serve, which shows nothing to non-admins
  * @param ownTablesOnly
  *   whether every table of `underlying` is in its own catalog. A hidden schema is then not looked
  *   up at all, so that no request to a service tells a hidden table from a missing one
  */
class AccessFilteredCatalog(
    val underlying: Catalog,
    principal: Principal,
    accessControl: AccessControl,
    served: Boolean = true,
    ownTablesOnly: Boolean = false
) extends Catalog:
  override def currentDatabase: Option[String] = underlying.currentDatabase
  override def catalogName: String             = underlying.catalogName

  override def database(name: String): Option[Catalog] = underlying
    .database(name)
    .map(AccessFilteredCatalog(_, principal, accessControl))

  override def dbType: DBType = underlying.dbType

  private def visible(obj: SecurableObject): Boolean =
    (served || accessControl.isAdmin(principal)) && accessControl.isVisible(principal, obj)

  // The engine's catalog has the schemas of the imported databases too, as `<database>.<schema>`
  private def schemaVisible(catalog: String, schema: String): Boolean =
    schema.split("\\.", 2) match
      case Array(db, s) if underlying.database(db).isDefined =>
        visible(SecurableObject.schema(db, s))
      case _ =>
        visible(SecurableObject.schema(catalog, schema))

  // The name with the database that it is looked up in, so that the grants on that one count. As the
  // access check, this never takes a name for one of the connector's own schemas instead
  private def inDatabase(name: Catalog.TableName): Catalog.TableName =
    if name.catalog.isDefined || accessControl.isAdmin(principal) then
      name
    else
      name.schema match
        case Some(db) if underlying.database(db).isDefined =>
          name.copy(catalog = Some(db), schema = Some("main"))
        // One for all databases of the engine
        case Some(s) if s.toLowerCase == "information_schema" =>
          name
        case schema =>
          underlying
            .currentDatabase
            .fold(name)(db => name.copy(catalog = Some(db), schema = schema.orElse(Some("main"))))

  private def tableVisible(t: Catalog.TableDef): Boolean =
    val c = t.tableName.catalog.getOrElse(catalogName)
    t.tableName.schema.forall(s => schemaVisible(c, s))

  private def keepVisible(t: Option[Catalog.TableDef], schema: String): Option[Catalog.TableDef] = t
    .filter(tbl => schemaVisible(tbl.tableName.catalog.getOrElse(catalogName), schema))

  // A name with a catalog was checked in that one
  private def keepVisible(
      t: Option[Catalog.TableDef],
      name: Catalog.TableName,
      schema: String
  ): Option[Catalog.TableDef] =
    if name.catalog.isDefined then
      t
    else
      keepVisible(t, schema)

  override def listSchemaNames: Seq[String] = underlying
    .listSchemaNames
    .filter(schemaVisible(catalogName, _))

  override def listSchemas: Seq[Catalog.TableSchema] = underlying
    .listSchemas
    .filter(s => schemaVisible(s.catalog.getOrElse(catalogName), s.name))

  override def getSchema(schemaName: String): Catalog.TableSchema =
    if schemaVisible(catalogName, schemaName) then
      underlying.getSchema(schemaName)
    else
      throw StatusCode.SCHEMA_NOT_FOUND.newException(s"Schema ${schemaName} is not found")

  override def schemaExists(schemaName: String): Boolean =
    schemaVisible(catalogName, schemaName) && underlying.schemaExists(schemaName)

  override def createSchema(schema: Catalog.TableSchema, createMode: Catalog.CreateMode): Unit =
    underlying.createSchema(schema, createMode)

  override def listTableNames(schemaName: String): Seq[String] =
    if schemaVisible(catalogName, schemaName) then
      underlying.listTableNames(schemaName)
    else
      Nil

  override def listCurrentTableNames(schemaName: String): Seq[String] =
    if schemaVisible(catalogName, schemaName) then
      underlying.listCurrentTableNames(schemaName)
    else
      Nil

  override def listTables(schemaName: String): Seq[Catalog.TableDef] =
    if schemaVisible(catalogName, schemaName) then
      underlying.listTables(schemaName).filter(tableVisible)
    else
      Nil

  override def findTable(schemaName: String, tableName: String): Option[Catalog.TableDef] =
    if ownTablesOnly && !schemaVisible(catalogName, schemaName) then
      None
    else
      keepVisible(underlying.findTable(schemaName, tableName), schemaName)

  override def findTable(
      tableName: Catalog.TableName,
      defaultSchema: String
  ): Option[Catalog.TableDef] =
    val name   = inDatabase(tableName)
    val schema = name.schema.getOrElse(defaultSchema)
    if name.catalog.exists(!schemaVisible(_, schema)) then
      None
    else
      keepVisible(underlying.findTable(name, defaultSchema), name, schema)

  override def findTableAt(
      tableName: Catalog.TableName,
      defaultSchema: String,
      pin: TablePin
  ): Option[Catalog.TableDef] =
    val name   = inDatabase(tableName)
    val schema = name.schema.getOrElse(defaultSchema)
    if name.catalog.exists(!schemaVisible(_, schema)) then
      None
    else
      keepVisible(underlying.findTableAt(name, defaultSchema, pin), name, schema)

  override def findFileSchema(path: String): Option[DataType.SchemaType] = underlying
    .findFileSchema(path)

  override def findRemoteFileSchema(path: String): Option[DataType.SchemaType] = underlying
    .findRemoteFileSchema(path)

  override def builtInCatalogNames: Seq[String] = underlying.builtInCatalogNames

  override def builtInCatalog(name: String): Option[Catalog] = underlying
    .builtInCatalog(name)
    .map(AccessFilteredCatalog(_, principal, accessControl, served))

  override def getTable(tableName: Catalog.TableName): Option[Catalog.TableDef] =
    tableName.catalog match
      case Some(other) if !other.equalsIgnoreCase(catalogName) =>
        tableName
          .schema
          .filter(schemaVisible(other, _))
          .flatMap(_ => underlying.getTable(tableName))
      case _ =>
        super.getTable(tableName)

  override def getTable(schemaName: String, tableName: String): Catalog.TableDef = findTable(
    schemaName,
    tableName
  ).getOrElse(
    throw StatusCode.TABLE_NOT_FOUND.newException(s"Table ${schemaName}.${tableName} is not found")
  )

  override def tableExists(schemaName: String, tableName: String): Boolean =
    schemaVisible(catalogName, schemaName) && underlying.tableExists(schemaName, tableName)

  override def createTable(table: Catalog.TableDef, createMode: Catalog.CreateMode): Unit =
    underlying.createTable(table, createMode)

  override def listFunctions: Seq[SQLFunction] = underlying.listFunctions

  override def updateColumns(
      schemaName: String,
      tableName: String,
      columns: Seq[Catalog.TableColumn]
  ): Unit = underlying.updateColumns(schemaName, tableName, columns)

  override def updateTableProperties(
      schemaName: String,
      tableName: String,
      properties: Map[String, Any]
  ): Unit = underlying.updateTableProperties(schemaName, tableName, properties)

  override def updateDatabaseProperties(schemaName: String, properties: Map[String, Any]): Unit =
    underlying.updateDatabaseProperties(schemaName, properties)

end AccessFilteredCatalog
