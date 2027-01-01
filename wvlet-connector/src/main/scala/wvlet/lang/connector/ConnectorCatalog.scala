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

import java.nio.charset.StandardCharsets
import java.security.MessageDigest
import java.util.HexFormat
import java.util.concurrent.TimeUnit
import scala.util.control.NonFatal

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
      val currentTimeMillis              = System.currentTimeMillis()
      def load(): List[Catalog.TableDef] =
        debug(s"Loading tables in schema ${catalogName}.${schema}")
        dbConnector.listTableDefs(catalogName, schema)
      dbConnector.sharedCatalogKey match
        case None =>
          load()
        case Some(server) =>
          val names     = Seq(dbType.toString.toLowerCase, server, catalogName, schema)
          val cacheFile = s"${names.map(ConnectorCatalog.fileNameOf).mkString("/")}.json"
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
              // An empty list may mean that there is no such schema
              if defs.nonEmpty then
                workEnv.saveToCache(cacheFile, tableDefCodec.toJson(defs))
              defs
            }
      end match
    }

  private object otherTables:
    private val cache = Caffeine
      .newBuilder()
      .expireAfterWrite(5, TimeUnit.MINUTES)
      .maximumSize(10000)
      .build[TableName, Catalog.TableDef]()

    def get(name: TableName): Option[Catalog.TableDef]      = Option(cache.getIfPresent(name))
    def put(name: TableName, table: Catalog.TableDef): Unit = cache.put(name, table)

  ThreadUtil.runBackgroundTask(() => init())

  private def init(): Unit =
    // Pre-load tables in defaultSchema and information_schema. Load keys one by one:
    // getAll requires a CacheLoader with a loadAll implementation, which the lambda-based
    // loader lacks, and would fail with UnsupportedOperationException
    List(defaultSchema, "information_schema").foreach(schema => tablesInSchemaCache.get(schema))

  override def dbType: DBType = dbConnector.dbType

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

  // The server may have other catalogs, such as `iceberg.sales.orders` beside `hive`
  private def isOther(catalog: String): Boolean = !catalog.equalsIgnoreCase(catalogName)

  override def findTable(tableName: TableName, defaultSchema: String): Option[Catalog.TableDef] =
    tableName match
      case TableName(Some(catalog), Some(schema), name) if isOther(catalog) =>
        otherTables
          .get(tableName)
          .orElse {
            try
              val found = dbConnector.getTableDef(catalog, schema, name)
              found.foreach(otherTables.put(tableName, _))
              found
            catch
              // Its columns stay unknown, and the engine reports the name when the query runs
              case NonFatal(e) =>
                debug(s"Can't look up ${tableName.fullName}: ${e.getMessage}")
                None
          }
      case _ =>
        super.findTable(tableName, defaultSchema)

  override def getTable(tableName: TableName): Option[Catalog.TableDef] =
    tableName match
      // Fails when the catalog can't be asked: a write must not take the table for a new one
      case TableName(Some(catalog), Some(schema), name) if isOther(catalog) =>
        dbConnector.getTableDef(catalog, schema, name)
      case _ =>
        super.getTable(tableName)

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

object ConnectorCatalog:
  private val MaxNameLength = 200

  /**
    * A file name for any name of a server, catalog, or schema, which may hold `/` and `..`, and may
    * differ from another one only in its case
    */
  private[connector] def fileNameOf(name: String): String =
    val b = StringBuilder()
    name
      .getBytes(StandardCharsets.UTF_8)
      .foreach { c =>
        if c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '_' || c == '-' then
          b.append(c.toChar)
        else
          b.append(f"%%${c & 0xff}%02X")
      }
    if b.length <= MaxNameLength then
      b.result()
    else
      // File systems limit a name to 255 bytes. `~` is in no other name
      val hash = MessageDigest.getInstance("SHA-256").digest(name.getBytes(StandardCharsets.UTF_8))
      s"${b.take(MaxNameLength - 65)}~${HexFormat.of().formatHex(hash)}"
