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
package wvlet.lang.connector

import com.github.benmanes.caffeine.cache.CacheLoader
import com.github.benmanes.caffeine.cache.Caffeine
import wvlet.lang.api.StatusCode
import wvlet.lang.catalog.Catalog.TableName
import wvlet.lang.catalog.Catalog
import wvlet.lang.catalog.SQLFunction
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.uni.log.LogSupport
import wvlet.uni.weaver.Weaver
import wvlet.uni.weaver.codec.PrimitiveWeaver.given

import java.util.concurrent.TimeUnit

class ConnectorCatalog(
    val catalogName: String,
    defaultSchema: String,
    dbConnector: DBConnector,
    workEnv: WorkEnv
) extends Catalog
    with LogSupport:

  override def currentDatabase: Option[String]         = None
  override def database(name: String): Option[Catalog] = None

  // Resolves via Catalog.tableDefWeaver, which preserves concrete column DataTypes (#1891)
  private val tableDefCodec = summon[Weaver[List[Catalog.TableDef]]]

  private val tablesInSchemaCache = Caffeine
    .newBuilder()
    .expireAfterWrite(5, TimeUnit.MINUTES)
    .build { (schema: String) =>
      // Keyed by connector name: two connectors may name the same catalog (e.g. DuckDB's `memory`)
      val cacheFile =
        s"${dbType.toString.toLowerCase}/${dbConnector.name}/${catalogName}/${schema}.json"
      val currentTimeMillis              = System.currentTimeMillis()
      def load(): List[Catalog.TableDef] =
        debug(s"Loading tables in schema ${catalogName}.${schema}")
        dbConnector.listTableDefs(catalogName, schema)
      val defs: List[Catalog.TableDef] =
        if !dbConnector.cachesCatalogInFiles then
          load()
        else
          workEnv
            .loadCache(cacheFile)
            .filterNot { cache =>
              // Expire the file cache after 5 minutes
              cache.lastUpdatedAt < currentTimeMillis - (5 * 60 * 1000)
            }
            .flatMap { cache =>
              try
                debug(s"Loading tables in schema ${catalogName}.${schema} from cache ${cache.path}")
                val json = cache.contentString
                Some(tableDefCodec.fromJson(json))
              catch
                case e: Throwable =>
                  workEnv.logError(e)
                  None
            }
            .getOrElse {
              val defs = load()
              workEnv.saveToCache(cacheFile, tableDefCodec.toJson(defs))
              defs
            }

      defs
    }

  ThreadUtil.runBackgroundTask(() => init())

  private def init(): Unit =
    // Pre-load tables in defaultSchema and information_schema. Load keys one by one:
    // getAll requires a CacheLoader with a loadAll implementation, which the lambda-based
    // loader lacks, and would fail with UnsupportedOperationException
    List(defaultSchema, "information_schema").foreach(schema => tablesInSchemaCache.get(schema))

  override def dbType: DBType = dbConnector.dbType

  def clearCache(): Unit = tablesInSchemaCache.invalidateAll()

  // implement Catalog interface
  override def listSchemaNames: Seq[String] = dbConnector.listSchemaNames(catalogName)

  override def listSchemas: Seq[Catalog.TableSchema] = dbConnector.listSchemas(catalogName)

  override def getSchema(schemaName: String): Catalog.TableSchema = dbConnector
    .getSchema(catalogName, schemaName)
    .getOrElse {
      throw StatusCode.SCHEMA_NOT_FOUND.newException(s"schemaName ${schemaName} is not found")
    }

  override def schemaExists(schemaName: String): Boolean =
    dbConnector.getSchema(catalogName, schemaName).isDefined

  override def createSchema(schema: Catalog.TableSchema, createMode: Catalog.CreateMode): Unit =
    createMode match
      case Catalog.CreateMode.FAIL_IF_EXISTS =>
        if schemaExists(schema.name) then
          throw StatusCode
            .SCHEMA_ALREADY_EXISTS
            .newException(s"schemaName ${schema.name} already exists")
      case _ =>
      // ok
    dbConnector.createSchema(schema.catalog.getOrElse(catalogName), schema.name)

  override def listTableNames(schemaName: String): Seq[String] = tablesInSchemaCache
    .get(schemaName)
    .map(_.name)

  override def listCurrentTableNames(schemaName: String): Seq[String] = dbConnector
    .listTables(catalogName, schemaName)
    .map(_.name)

  override def listTables(schemaName: String): Seq[Catalog.TableDef] = tablesInSchemaCache.get(
    schemaName
  )

  override def findTable(schemaName: String, tableName: String): Option[Catalog.TableDef] =
    tablesInSchemaCache
      .get(schemaName)
      .find(_.name == tableName)
      .orElse {
        // If an entry is not found in the cache, check again
        dbConnector.getTableDef(catalogName, schemaName, tableName)
      }

  override def getTable(schemaName: String, tableName: String): Catalog.TableDef = findTable(
    schemaName,
    tableName
  ).getOrElse {
    throw StatusCode
      .TABLE_NOT_FOUND
      .newException(s"tableName ${schemaName}.${tableName} is not found")
  }

  override def tableExists(schemaName: String, tableName: String): Boolean =
    findTable(schemaName, tableName).isDefined

  override def createTable(tableName: Catalog.TableDef, createMode: Catalog.CreateMode): Unit = ???

  override def listFunctions: Seq[SQLFunction] = dbConnector.listFunctions(catalogName)

  override def updateColumns(
      schemaName: String,
      tableName: String,
      columns: Seq[Catalog.TableColumn]
  ): Unit = ???

  override def updateTableProperties(
      schemaName: String,
      tableName: String,
      properties: Map[String, Any]
  ): Unit = ???

  override def updateDatabaseProperties(schemaName: String, properties: Map[String, Any]): Unit =
    ???

end ConnectorCatalog
