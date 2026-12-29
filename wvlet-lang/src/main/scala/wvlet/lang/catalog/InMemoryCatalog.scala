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
package wvlet.lang.catalog

import wvlet.lang.api.StatusCode
import wvlet.lang.catalog.Catalog.CreateMode
import wvlet.lang.compiler.DBType

import scala.collection.mutable

/**
  * A catalog holding schemas and tables in memory. `catalogDBType` records the SQL dialect the
  * catalog targets (e.g. the dbType given in CompilerOptions), so offline compilation can select
  * dialect-specific standard library functions and SQL syntax without a live connector.
  *
  * With `shared`, the catalog reads and writes the tables of another one, except those that it
  * keeps to itself
  */
class InMemoryCatalog(
    val catalogName: String,
    functions: Seq[SQLFunction],
    catalogDBType: DBType = DBType.InMemory,
    shared: Option[InMemoryCatalog.Shared] = None
) extends Catalog:
  import InMemoryCatalog.SchemaHolder

  override def currentDatabase: Option[String]         = None
  override def database(name: String): Option[Catalog] = None

  // Held while using the tables, by this catalog and those that share them
  private val lock: AnyRef = shared.fold(this)(_.catalog.lock)

  // schemaName name -> DatabaseHolder
  private val schemas: mutable.Map[String, SchemaHolder] =
    shared.fold(mutable.Map.empty[String, SchemaHolder])(s =>
      LayeredMap(s.catalog.schemas, s.isOwnSchema)
    )

  // The tables of the shared schemas that have both shared and own ones
  private val layers = mutable.Map.empty[String, LayeredMap[Catalog.TableDef]]

  private def holderOf(name: String): Option[SchemaHolder] = schemas
    .get(name)
    .map { h =>
      shared match
        case Some(s) if !s.isOwnSchema(name) =>
          SchemaHolder(
            h.schema,
            layers.getOrElseUpdate(name, LayeredMap(h.tables, s.isOwnTable(name, _)))
          )
        case _ =>
          h
    }

  /**
    * Forgets the schemas that this catalog kept to itself and `isSchema` picks, and the tables that
    * `isTable` picks, by schema and table name, of the schemas it shares
    */
  def dropOwn(isSchema: String => Boolean, isTable: (String, String) => Boolean): Unit = lock
    .synchronized {
      LayeredMap.dropOwn(schemas)(isSchema)
      layers.foreach((name, tables) => tables.dropOwn(isTable(name, _)))
    }

  override def dbType: DBType = catalogDBType

  /** Adds the schemas and tables that `other` holds now, replacing those of the same name */
  def addAll(other: InMemoryCatalog): Unit =
    val copied = other
      .lock
      .synchronized {
        other.schemas.keys.flatMap(other.holderOf).map(s => (s.schema, s.tables.toMap)).toSeq
      }
    lock.synchronized {
      copied.foreach { (schema, tables) =>
        schemas.getOrElseUpdate(schema.name, SchemaHolder(schema))
        getSchemaHolder(schema.name).tables ++= tables
      }
    }

  override def listSchemaNames: Seq[String] = lock.synchronized {
    schemas.values.map(_.schema.name).toSeq
  }

  override def listSchemas: Seq[Catalog.TableSchema] = lock.synchronized {
    schemas.values.map(_.schema).toSeq
  }

  private def getSchemaHolder(name: String): SchemaHolder = lock.synchronized {
    holderOf(name) match
      case Some(d) =>
        d
      case None =>
        throw StatusCode.SCHEMA_NOT_FOUND.newException(s"schemaName ${name} is not found")
  }

  override def getSchema(schema: String): Catalog.TableSchema = getSchemaHolder(schema).schema

  override def schemaExists(schema: String): Boolean = lock.synchronized(schemas.contains(schema))

  override def createSchema(schema: Catalog.TableSchema, createMode: CreateMode): Unit = lock
    .synchronized {
      schemas.get(schema.name) match
        case Some(_) =>
          createMode match
            case CreateMode.CREATE_IF_NOT_EXISTS =>
            // ok
            case CreateMode.FAIL_IF_EXISTS =>
              throw StatusCode
                .SCHEMA_ALREADY_EXISTS
                .newException(s"schemaName ${schema.name} already exists")
        case None =>
          schemas += schema.name -> SchemaHolder(schema)
    }

  override def listTableNames(schemaName: String): Seq[String] = lock.synchronized {
    val db = getSchemaHolder(schemaName)
    db.tables.values.map(_.name).toSeq
  }

  override def listTables(schemaName: String): Seq[Catalog.TableDef] = lock.synchronized {
    val db = getSchemaHolder(schemaName)
    db.tables.values.toSeq
  }

  override def findTable(schemaName: String, tableName: String): Option[Catalog.TableDef] = lock
    .synchronized {
      holderOf(schemaName).flatMap { d =>
        d.tables.get(tableName)
      }
    }

  override def getTable(schemaName: String, tableName: String): Catalog.TableDef = lock
    .synchronized {
      val db = getSchemaHolder(schemaName)
      db.tables.get(tableName) match
        case Some(tbl) =>
          tbl
        case None =>
          throw StatusCode
            .TABLE_NOT_FOUND
            .newException(s"table ${schemaName}.${tableName} is not found")
    }

  override def tableExists(schemaName: String, tableName: String): Boolean = lock.synchronized {
    holderOf(schemaName) match
      case None =>
        false
      case Some(d) =>
        d.tables.contains(tableName)
  }

  override def createTable(table: Catalog.TableDef, createMode: CreateMode): Unit =
    val schemaName = table
      .schema
      .getOrElse {
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"Missing schemaName for create table request: ${table.name}")
      }
    lock.synchronized {
      val d = getSchemaHolder(schemaName)
      d.tables.get(table.name) match
        case Some(tbl) =>
          createMode match
            case CreateMode.CREATE_IF_NOT_EXISTS =>
            // ok
            case CreateMode.FAIL_IF_EXISTS =>
              throw StatusCode
                .TABLE_ALREADY_EXISTS
                .newException(s"table ${schemaName}.${table.name} already exists")
        case None =>
          d.tables += table.name -> table
    }

  override def listFunctions: Seq[SQLFunction] = functions

  private def updateTable(schemaName: String, tableName: String)(
      updater: Catalog.TableDef => Catalog.TableDef
  ): Unit = lock.synchronized {
    val d = getSchemaHolder(schemaName)
    d.tables.get(tableName) match
      case Some(oldTbl) =>
        d.tables += tableName -> updater(oldTbl)
      case None =>
        throw StatusCode
          .TABLE_NOT_FOUND
          .newException(s"table ${schemaName}.${tableName} is not found")
  }

  override def updateColumns(
      schemaName: String,
      tableName: String,
      columns: Seq[Catalog.TableColumn]
  ): Unit = updateTable(schemaName, tableName)(tbl => tbl.copy(columns = columns))

  override def updateTableProperties(
      schemaName: String,
      tableName: String,
      properties: Map[String, Any]
  ): Unit = updateTable(schemaName, tableName)(tbl => tbl.copy(properties = properties))

  override def updateDatabaseProperties(schemaName: String, properties: Map[String, Any]): Unit =
    lock.synchronized {
      schemas.get(schemaName) match
        case Some(db) =>
          schemas += schemaName -> db.updateDatabase(db.schema.copy(properties = properties))
        case None =>
          throw StatusCode.SCHEMA_NOT_FOUND.newException(s"schemaName ${schemaName} is not found")
    }

end InMemoryCatalog

object InMemoryCatalog:
  /**
    * The tables of `catalog`, except whole schemas (`isOwnSchema`) and, in the other schemas,
    * tables (`isOwnTable`, by schema and table name)
    */
  case class Shared(
      catalog: InMemoryCatalog,
      isOwnSchema: String => Boolean,
      isOwnTable: (String, String) => Boolean
  )

  // table name -> table definition
  private case class SchemaHolder(
      schema: Catalog.TableSchema,
      tables: mutable.Map[String, Catalog.TableDef] = mutable.Map.empty
  ):
    def updateDatabase(schema: Catalog.TableSchema): SchemaHolder = copy(schema = schema)
