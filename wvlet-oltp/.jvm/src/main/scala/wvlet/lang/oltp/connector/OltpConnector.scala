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
package wvlet.lang.oltp.connector

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.Catalog.TableName
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.compiler.Name
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.connector.CatalogProvider
import wvlet.lang.connector.Connector
import wvlet.lang.connector.ConnectorFactory
import wvlet.lang.connector.ConnectorFactoryProvider
import wvlet.lang.connector.KeyBounds
import wvlet.lang.connector.KeyedTable
import wvlet.lang.connector.KeyedTableStore
import wvlet.lang.connector.KeyedTransaction
import wvlet.lang.model.DataType
import wvlet.lang.model.DataType.NamedType
import wvlet.lang.model.DataType.SchemaType
import wvlet.lang.model.RelationType
import wvlet.lang.oltp.OltpStore
import wvlet.lang.oltp.Transaction
import wvlet.lang.oltp.pg.PgCodec
import wvlet.lang.oltp.pg.PgError
import wvlet.lang.oltp.pg.PgSchema
import wvlet.lang.oltp.pg.PgTable
import wvlet.lang.oltp.pg.PgType
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.json.JSON.JSONBoolean
import wvlet.uni.json.JSON.JSONDouble
import wvlet.uni.json.JSON.JSONLong
import wvlet.uni.json.JSON.JSONNull
import wvlet.uni.json.JSON.JSONObject
import wvlet.uni.json.JSON.JSONString
import wvlet.uni.json.JSON.JSONValue

import java.nio.channels.FileChannel
import java.nio.channels.FileLock
import java.nio.file.Paths
import java.nio.file.StandardOpenOption

/** Registers the `oltp` connector type */
class OltpConnectorFactories extends ConnectorFactoryProvider:
  override def factories: Seq[ConnectorFactory] = Seq(OltpConnectorFactory)

/**
  * Creates `type: oltp` connectors. Properties:
  *   - `schema`: a file of `create table` and `create index` statements (as `PgServerMain --schema`
  *     takes), or `ddl`: the statements themselves
  *   - `path`: the store folder; without it the store is in memory
  */
object OltpConnectorFactory extends ConnectorFactory:
  override def connectorType: String = "oltp"
  override def isEngine: Boolean     = false

  override def create(config: ConnectorConfig, workEnv: WorkEnv): Connector =
    def property(key: String): Option[String] = config.properties.get(key).map(_.toString)
    val ddl                                   = property("ddl")
      .orElse(property("schema").map(f => FileSystem.readString(IOPath.of(f))))
      .getOrElse(
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"OLTP connector '${config.name}' needs `schema` (a file of create table " +
              "statements) or `ddl`"
          )
      )
    val tables = OltpConnector.translate(PgSchema.parse(ddl))
    property("path") match
      case Some(path) =>
        val lock = OltpConnector.lockFolder(path)
        try
          OltpConnector(config.name, OltpStore.open(IOPath.of(path)), tables, Some(lock))
        catch
          case e: Throwable =>
            lock.release()
            lock.channel().close()
            throw e
      case None =>
        OltpConnector(config.name, OltpStore.inMemory(), tables, None)

end OltpConnectorFactory

/**
  * A connector over an OLTP store opened in this process: its tables are typed for the compiler,
  * readable by the engine, and read and written in transactions through [[keyedTables]]
  */
class OltpConnector(
    val name: String,
    store: OltpStore,
    pgTables: Seq[PgTable],
    lock: Option[FileLock]
) extends Connector:
  override def connectorType: String = "oltp"

  private val byName: Map[String, PgTable] = pgTables.map(t => t.name.toLowerCase -> t).toMap

  private def pgTable(table: String): PgTable = byName.getOrElse(
    table.toLowerCase,
    throw StatusCode
      .TABLE_NOT_FOUND
      .newException(s"OLTP connector '${name}' has no table '${table}'")
  )

  private val keyed: Seq[KeyedTable] = pgTables.map { t =>
    KeyedTable(
      t.name,
      t.columns.map(c => c.name -> OltpConnector.dataTypeOf(c.tpe)),
      t.primaryKey,
      t.indexes
    )
  }

  override val keyedTables: Option[KeyedTableStore] = Some(
    new KeyedTableStore:
      override def tables: Seq[KeyedTable]   = keyed
      override def begin(): KeyedTransaction = OltpTransaction(store.begin())
  )

  override val catalog: Option[CatalogProvider] = Some(
    new CatalogProvider:
      override def listTables: Seq[TableName] = keyed.map(t =>
        TableName(Some(name), Some("main"), t.name)
      )

      override def schemaOf(table: String): Option[RelationType] = keyed
        .find(_.name.equalsIgnoreCase(table))
        .map { t =>
          SchemaType(
            None,
            Name.typeName(t.name),
            t.columns.map((c, tpe) => NamedType(Name.termName(c), tpe)).toList
          )
        }

      override def scan(table: String): Seq[String] =
        val t   = pgTable(table)
        val txn = OltpTransaction(store.begin())
        try
          txn
            .scan(table)
            .map { row =>
              JSONObject(t.columns.zip(row).map((c, v) => c.name -> OltpConnector.jsonOf(v))).toJSON
            }
            .toSeq
        finally txn.rollback()
  )

  override def close(): Unit =
    try store.close()
    finally lock.foreach { l =>
        l.release()
        l.channel().close()
      }

  private class OltpTransaction(tx: Transaction) extends KeyedTransaction:
    override def readVersion: Long = tx.readVersion

    override def scan(table: String, bounds: KeyBounds): Iterator[Array[Any]] = OltpConnector
      .checked {
        val t             = pgTable(table)
        val (from, until) = t.keyRange(
          bounds.prefix,
          bounds.lower.map(b => (b.value, b.inclusive)),
          bounds.upper.map(b => (b.value, b.inclusive))
        )
        val prefix = t.table.prefix.length
        tx.scan(from, until).iterator.map((k, v) => t.decodeRow(k.slice(prefix, k.length), v))
      }

    override def lookup(table: String, column: String, value: Any): Iterator[Array[Any]] =
      OltpConnector.checked {
        val t = pgTable(table)
        val i = t
          .columnIndex(column)
          .filter(t.indexOf.contains)
          .getOrElse(
            throw StatusCode
              .INVALID_ARGUMENT
              .newException(s"Column '${column}' of ${table} has no index")
          )
        val tpe = t.columns(i).tpe
        Option(tpe.coerce(value))
          .iterator
          .flatMap { v =>
            t.indexOf(i)
              .lookup(tx, PgCodec.indexValue(tpe, v))
              .iterator
              .flatMap(pk => t.table.get(tx, pk).map(t.decodeRow(pk, _)))
          }
      }

    override def put(table: String, row: Array[Any]): Unit = OltpConnector.checked {
      val t      = pgTable(table)
      val values = Array.tabulate[Any](t.columns.size)(i => t.columns(i).tpe.coerce(row(i)))
      t.keyIndexes
        .find(values(_) == null)
        .foreach { i =>
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(s"Key column '${t.columns(i).name}' of ${table} is null")
        }
      t.table.upsert(tx, t.keyOfRow(values), t.encodeRow(values))
    }

    override def get(table: String, key: Seq[Any]): Option[Array[Any]] = OltpConnector.checked {
      val t  = pgTable(table)
      val pk = keyOf(t, key)
      t.table.get(tx, pk).map(t.decodeRow(pk, _))
    }

    override def delete(table: String, key: Seq[Any]): Unit = OltpConnector.checked {
      val t = pgTable(table)
      t.table.delete(tx, keyOf(t, key))
    }

    private def keyOf(t: PgTable, key: Seq[Any]) =
      if key.size != t.keyTypes.size then
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"${t.name} has ${t.keyTypes.size} key columns, but the key has ${key.size}"
          )
      t.encodeKey(t.keyTypes.zip(key).map((tpe, v) => tpe.coerce(v)))

    override def commit(): Long = tx.commit()

    override def rollback(): Unit = tx.rollback()

  end OltpTransaction

end OltpConnector

object OltpConnector:
  /** The engine-neutral column type of a stored type */
  def dataTypeOf(tpe: PgType): DataType =
    tpe match
      case PgType.Int8 =>
        DataType.LongType
      case PgType.Int4 =>
        DataType.IntType
      case PgType.Float8 =>
        DataType.DoubleType
      case PgType.Bool =>
        DataType.BooleanType
      case PgType.Text =>
        DataType.StringType

  private[connector] def translate(tables: => Seq[PgTable]): Seq[PgTable] = checked(tables)

  private def jsonOf(v: Any): JSONValue =
    v match
      case null =>
        JSONNull()
      case l: Long =>
        JSONLong(l)
      case i: Int =>
        JSONLong(i.toLong)
      case d: Double =>
        JSONDouble(d)
      case b: Boolean =>
        JSONBoolean(b)
      case other =>
        JSONString(other.toString)

  /** Runs `body`, reporting the table layer's errors as Wvlet errors */
  private def checked[A](body: => A): A =
    try
      body
    catch
      case e: PgError =>
        throw StatusCode.INVALID_ARGUMENT.newException(e.getMessage, e)
      case e: IllegalArgumentException =>
        throw StatusCode.INVALID_ARGUMENT.newException(e.getMessage, e)

  /**
    * Take the store folder's lock, so that one process at a time opens the store: a second one,
    * such as a `PgServerMain` on the same folder, would run a second sequencer over the same log
    */
  private[connector] def lockFolder(path: String): FileLock =
    val dir = Paths.get(path)
    java.nio.file.Files.createDirectories(dir)
    val channel = FileChannel.open(
      dir.resolve("LOCK"),
      StandardOpenOption.CREATE,
      StandardOpenOption.WRITE
    )
    val lock =
      try
        channel.tryLock()
      catch
        case e: java.nio.channels.OverlappingFileLockException =>
          channel.close()
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(s"The OLTP store at ${path} is already open in this process")
        case e: java.io.IOException =>
          channel.close()
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(s"Can't lock the OLTP store at ${path}: ${e.getMessage}", e)
    if lock == null then
      channel.close()
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"The OLTP store at ${path} is open in another process")
    lock

end OltpConnector
