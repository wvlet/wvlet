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
import wvlet.lang.oltp.Isolation
import wvlet.lang.oltp.OltpConfig
import wvlet.lang.oltp.OltpStore
import wvlet.lang.oltp.StoreLock
import wvlet.lang.oltp.Transaction
import wvlet.lang.oltp.table.TableCodec
import wvlet.lang.oltp.table.TableError
import wvlet.lang.oltp.table.TableDdl
import wvlet.lang.oltp.table.OltpTable
import wvlet.lang.oltp.table.ColumnType
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.log.LogSupport

import java.nio.file.Path
import scala.collection.mutable
import scala.util.control.NonFatal

/** Registers the `oltp` connector type */
class OltpConnectorFactories extends ConnectorFactoryProvider:
  override def factories: Seq[ConnectorFactory] = Seq(OltpConnectorFactory)

/**
  * Creates `type: oltp` connectors. Properties:
  *   - `schema`: a file of `create table` and `create index` statements, or `ddl`: the statements
  *     themselves
  *   - `path`: the store folder; without it the store is in memory
  *   - `isolation`: `ssi` (the default) or `si`
  *   - `buffer`: the memory for data read from the store folder, such as `512MB` or `4GB`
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
    val tables    = OltpConnector.translate(TableDdl.parse(ddl))
    val isolation = OltpConfig().withIsolation(
      property("isolation")
        .map { v =>
          Isolation
            .values
            .find(_.toString.equalsIgnoreCase(v))
            .getOrElse(
              throw StatusCode
                .INVALID_ARGUMENT
                .newException(
                  s"OLTP connector '${config.name}' has isolation '${v}': use ssi or si"
                )
            )
        }
        .getOrElse(Isolation.SSI)
    )
    val storeConfig =
      property("buffer").fold(isolation)(v =>
        isolation.withBufferBytes(bufferBytes(config.name, v))
      )
    property("path") match
      case Some(path) =>
        val shared = OpenStores.acquire(path, OpenStores.Setup(tables, storeConfig))
        OltpConnector(config.name, () => shared.store, tables, () => shared.release())
      case None =>
        val store = OltpStore.inMemory(storeConfig)
        OltpConnector(config.name, () => store, tables, () => store.close())

  end create

  private def bufferBytes(name: String, v: String): Long =
    val size = "([1-9][0-9]{0,5}) ?(MB|GB)".r
    v.trim.toUpperCase match
      case size(n, "MB") =>
        n.toLong << 20
      case size(n, _) =>
        n.toLong << 30
      case _ =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"OLTP connector '${name}' has buffer '${v}': use a size such as 512MB or 4GB"
          )

end OltpConnectorFactory

/**
  * The store folders open in this process. Connectors of one folder, such as those of several JDBC
  * connections, share its store and its lock; the last one to close closes them. A store that
  * failed is opened again for all of them.
  *
  * @param open
  *   opens the store in a folder; the last argument is `cutAfter` of [[OltpStore.open]]
  */
private[connector] class OpenStores(open: (IOPath, OltpConfig, Option[Long]) => OltpStore)
    extends LogSupport:
  import OpenStores.Setup

  private class Entry(
      val path: String,
      val setup: Setup,
      @volatile
      var store: OltpStore,
      val lock: StoreLock
  ):
    var users: Int = 0

  private val entries = mutable.HashMap.empty[String, Entry]

  /** One connector's use of a store, until [[release]] */
  class Use private[OpenStores] (key: String, entry: Entry):
    private var released = false

    /**
      * The folder's store, opened again when it failed; a transaction stays on the one it began on
      */
    def store: OltpStore =
      if entry.store.hasFailed then
        OpenStores.this.synchronized {
          if !released then
            reopenIfFailed(entry)
        }
      entry.store

    def release(): Unit = OpenStores.this.synchronized {
      if !released then
        released = true
        entry.users -= 1
        if entry.users == 0 then
          entries.remove(key)
          try
            // Cuts the failed commits while the folder is locked, so that no later open replays them
            try
              reopenIfFailed(entry)
            catch
              case NonFatal(e) =>
                warn(s"Could not repair the failed OLTP store at ${entry.path}: ${e.getMessage}")
            entry.store.close()
          finally
            entry.lock.release()
    }

  end Use

  // The folder stays locked meanwhile. When this fails, the next use tries again
  private def reopenIfFailed(entry: Entry): Unit =
    val failed = entry.store
    if failed.hasFailed then
      try
        failed.close()
      catch
        case NonFatal(e) =>
          warn(s"Could not close the failed OLTP store at ${entry.path}: ${e.getMessage}")
      if !failed.hasStopped then
        throw StatusCode
          .UNEXPECTED_STATE
          .newException(
            s"The failed OLTP store at ${entry.path} is still writing its files: try again later"
          )
      entry.store = open(IOPath.of(entry.path), entry.setup.config, Some(failed.currentVersion))
      warn(s"Reopened the failed OLTP store at ${entry.path}")

  /**
    * The store at `path`, opened unless this process has it open
    *
    * @throws wvlet.lang.api.WvletLangException
    *   INVALID_ARGUMENT when another process has it open, or this one with another setup
    */
  def acquire(path: String, setup: Setup): Use = synchronized {
    val key   = Path.of(path).toAbsolutePath.normalize.toString
    val entry = entries.getOrElseUpdate(
      key, {
        val (store, lock) = StoreLock.openWith(path)(open(IOPath.of(path), setup.config, None))
        Entry(path, setup, store, lock)
      }
    )
    if entry.setup != setup then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"The OLTP store at ${path} is already open in this process with other tables or " +
            "another isolation or buffer: use the same settings, or close it first"
        )
    reopenIfFailed(entry)
    entry.users += 1
    Use(key, entry)
  }

end OpenStores

private[connector] object OpenStores
    extends OpenStores((dir, config, cutAfter) => OltpStore.open(dir, config, cutAfter = cutAfter)):
  /** What the connectors of one folder must agree on, since it decides how rows are written */
  case class Setup(tables: Seq[OltpTable], config: OltpConfig)

/**
  * A connector over an OLTP store opened in this process: its tables are typed for the compiler,
  * readable by the engine, and read and written in transactions through [[keyedTables]]
  *
  * @param store
  *   the store of the next transaction, which changes when a shared store is reopened
  */
class OltpConnector(
    val name: String,
    store: () => OltpStore,
    oltpTables: Seq[OltpTable],
    closeStore: () => Unit
) extends Connector:
  override def connectorType: String = "oltp"

  private val byName: Map[String, OltpTable] = oltpTables.map(t => t.name.toLowerCase -> t).toMap

  private def oltpTable(table: String): OltpTable = byName.getOrElse(
    table.toLowerCase,
    throw StatusCode
      .TABLE_NOT_FOUND
      .newException(s"OLTP connector '${name}' has no table '${table}'")
  )

  private val keyed: Seq[KeyedTable] = oltpTables.map { t =>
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
      override def begin(): KeyedTransaction = OltpTransaction(store().begin())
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
        val t   = oltpTable(table)
        val txn = OltpTransaction(store().begin())
        try
          txn
            .scan(table)
            .map { row =>
              KeyedTable.rowJson(t.columns.map(_.name), row)
            }
            .toSeq
        finally txn.rollback()
  )

  override def close(): Unit = closeStore()

  private class OltpTransaction(tx: Transaction) extends KeyedTransaction:
    override def readVersion: Long = tx.readVersion

    override def scan(table: String, bounds: KeyBounds): Iterator[Array[Any]] = OltpConnector
      .checked {
        val t             = oltpTable(table)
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
        val t = oltpTable(table)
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
              .lookup(tx, TableCodec.indexValue(tpe, v))
              .iterator
              .flatMap(pk => t.table.get(tx, pk).map(t.decodeRow(pk, _)))
          }
      }

    override def put(table: String, row: Array[Any]): Unit = OltpConnector.checked {
      val t      = oltpTable(table)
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
      val t  = oltpTable(table)
      val pk = keyOf(t, key)
      t.table.get(tx, pk).map(t.decodeRow(pk, _))
    }

    override def delete(table: String, key: Seq[Any]): Unit = OltpConnector.checked {
      val t = oltpTable(table)
      t.table.delete(tx, keyOf(t, key))
    }

    private def keyOf(t: OltpTable, key: Seq[Any]) =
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
  def dataTypeOf(tpe: ColumnType): DataType =
    tpe match
      case ColumnType.Int8 =>
        DataType.LongType
      case ColumnType.Int4 =>
        DataType.IntType
      case ColumnType.Float8 =>
        DataType.DoubleType
      case ColumnType.Bool =>
        DataType.BooleanType
      case ColumnType.Text =>
        DataType.StringType

  private[connector] def translate(tables: => Seq[OltpTable]): Seq[OltpTable] = checked(tables)

  /** Runs `body`, reporting the table layer's errors as Wvlet errors */
  private def checked[A](body: => A): A =
    try
      body
    catch
      case e: TableError =>
        throw StatusCode.INVALID_ARGUMENT.newException(e.getMessage, e)
      case e: IllegalArgumentException =>
        throw StatusCode.INVALID_ARGUMENT.newException(e.getMessage, e)

end OltpConnector
