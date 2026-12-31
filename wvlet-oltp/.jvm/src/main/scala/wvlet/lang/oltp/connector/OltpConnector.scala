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
import wvlet.lang.connector.ToolResult
import wvlet.lang.connector.ToolSpec
import wvlet.lang.engine.catalog.S3Settings
import wvlet.lang.engine.catalog.lstore.LogDatabases
import wvlet.lang.engine.catalog.lstore.MirroredTables
import wvlet.lang.engine.catalog.lstore.MirrorSnapshot
import wvlet.lang.model.DataType
import wvlet.lang.model.DataType.NamedType
import wvlet.lang.model.DataType.SchemaType
import wvlet.lang.model.RelationType
import wvlet.lang.oltp.Isolation
import wvlet.lang.oltp.OltpConfig
import wvlet.lang.oltp.OltpStore
import wvlet.lang.oltp.StoreLock
import wvlet.lang.oltp.Transaction
import wvlet.lang.oltp.table.IndexBuilder
import wvlet.lang.oltp.table.StoreSchema
import wvlet.lang.oltp.table.TableCodec
import wvlet.lang.oltp.table.TableError
import wvlet.lang.oltp.table.TableDdl
import wvlet.lang.oltp.table.OltpTable
import wvlet.lang.oltp.table.ColumnType
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.json.JSON.JSONObject
import wvlet.uni.json.JSON.JSONString
import wvlet.uni.log.LogSupport

import java.net.URI
import java.nio.file.Path
import scala.collection.mutable
import scala.concurrent.duration.*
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
  *   - `mirror`: the L-Store database (a folder or an object store URL) to copy the tables into;
  *     without it they aren't copied. Needs `path`
  *   - `mirrorInterval`: how long to wait between two copies of the changes, such as `5s`
  *   - `logNodes`: the URLs of the log nodes of a store that several servers keep together
  *     ([[ReplicatedStore]]), `logNode`: the one of this server, `sharedStorage`: the folder of an
  *     object store for its checkpoints, `logToken`: the secret the servers share, `takeover`: how
  *     long the writer must be silent before another server takes over, such as `10s`
  *   - `s3Region`, `s3Endpoint`, `s3PathStyle`, `s3Anonymous`: how to reach a mirror or the shared
  *     storage on S3 ([[S3Settings]])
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
    val replication = replicationOf(config)
    if replication.isDefined && (property("path").isEmpty || property("mirror").isDefined) then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"OLTP connector '${config.name}' has logNodes, which need a path, the folder of this " +
            "server's part, and can't be combined with mirror yet"
        )
    property("path") match
      case Some(path) if replication.isDefined =>
        val r                = replication.get
        val s3               = S3Settings.of(config)
        val (store, release) =
          ReplicatedStore.acquire(path, (tables, storeConfig, r, s3)) {
            ReplicatedStore(path, tables, storeConfig, r, LogDatabases.profileFolder(r.shared, s3))
          }
        OltpConnector(config.name, () => store.begin(), tables, release)
      case Some(path) =>
        if FileSystem.exists(IOPath.of(path).resolve(ReplicatedStore.NodeFolder)) then
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(
              s"${path} is part of an OLTP store on several servers: set logNodes of connector " +
                s"'${config.name}'"
            )
        // As the `lstore` property of the `wvlet` connector, which names the same database
        val database = property("mirror").map { d =>
          if d.trim.isEmpty || d.contains("://") || Path.of(d).isAbsolute then
            d
          else
            s"${workEnv.path.stripSuffix("/")}/${d}"
        }
        val mirror = mirrorOf(config.name, path, database, property("mirrorInterval")).map(
          _.withS3(S3Settings.of(config))
        )
        val shared = OpenStores.acquire(path, OpenStores.Setup(tables, storeConfig, mirror))
        OltpConnector(
          config.name,
          () => shared.store.begin(),
          tables,
          () => shared.release(),
          () => shared.mirror
        )
      case None =>
        if property("mirror").isDefined then
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(
              s"OLTP connector '${config.name}' has mirror but no path: a mirror outlives the " +
                "process, so set the folder that stores the tables too"
            )
        val store = OltpStore.inMemory(storeConfig)
        OltpConnector(config.name, () => store.begin(), tables, () => store.close())
    end match

  end create

  private[connector] def replicationOf(config: ConnectorConfig): Option[Replication] =
    def invalid(message: String) = StatusCode
      .INVALID_ARGUMENT
      .newException(s"OLTP connector '${config.name}' ${message}")
    def property(key: String): Option[String] = config.properties.get(key).map(_.toString.trim)
    def required(key: String, what: String)   = property(key)
      .filter(_.nonEmpty)
      .getOrElse(throw invalid(s"has logNodes but no ${key}: set ${what}"))
    // The scheme, host, and port, which is what the servers compare
    def urlOf(v: String): String =
      val uri =
        try
          URI.create(v.trim.stripSuffix("/"))
        catch
          case _: IllegalArgumentException =>
            throw invalid("has a log node that isn't a URL")
      if uri.getScheme != "http" || uri.getHost == null || uri.getPort <= 0 ||
        uri.getUserInfo != null || uri.getRawPath.nonEmpty || uri.getRawQuery != null
      then
        throw invalid("has a log node that isn't like http://host1:7070")
      uri.toString.toLowerCase
    val listed =
      config.properties.get("logNodes") match
        case Some(s: Seq[?]) =>
          s.map(_.toString)
        case other =>
          other.toSeq.flatMap(_.toString.split(","))
    val rest = Seq("logNode", "sharedStorage", "logToken", "takeover")
    if !config.properties.contains("logNodes") then
      rest
        .find(config.properties.contains)
        .foreach(k => throw invalid(s"has ${k} but no logNodes: list the servers' log nodes"))
      None
    else
      val nodes = listed.map(urlOf)
      if nodes.size < 3 || nodes.size % 2 == 0 || nodes.distinct.size != nodes.size then
        throw invalid("needs 3 or 5 different logNodes, so that a majority is left without one")
      val self = urlOf(required("logNode", "the one of logNodes that this server runs"))
      if !nodes.contains(self) then
        throw invalid(s"has the logNode ${self}, which isn't one of its logNodes")
      val token = property("logToken").filter(_.nonEmpty)
      if token.isEmpty && !nodes.forall(n => ConnectorConfig.isLoopbackHost(URI.create(n).getHost))
      then
        throw invalid(
          "has logNodes on other hosts but no logToken: set a secret that the servers share"
        )
      val shared = required("sharedStorage", "a folder of an object store, such as s3://bucket/app")
      val takeover =
        property("takeover").fold(Replication.DefaultTakeover) { v =>
          intervalOf(v)
            .filter(_ >= Replication.MinTakeover)
            .getOrElse(throw invalid(s"has takeover '${v}': use a time of 1s or more, such as 10s"))
        }
      Some(Replication(nodes, self, shared, token, takeover))
    end if

  end replicationOf

  private[connector] def mirrorOf(
      name: String,
      path: String,
      database: Option[String],
      interval: Option[String]
  ): Option[MirrorSetup] =
    def invalid(message: String) = StatusCode
      .INVALID_ARGUMENT
      .newException(s"OLTP connector '${name}' ${message}")
    if database.isEmpty && interval.isDefined then
      throw invalid("has mirrorInterval but no mirror: set the L-Store database to mirror into")
    database.map { db =>
      val folder = Path.of(path).toAbsolutePath.normalize
      if db.trim.isEmpty then
        throw invalid("has an empty mirror: set a folder or an object store URL")
      if !db.contains("://") && Path.of(db).toAbsolutePath.normalize.startsWith(folder) then
        throw invalid(s"mirrors into ${db}, inside its own path ${path}: use another folder")
      // The folder's name tells the stores of one database apart, and stays when its parent moves
      val source = Option(folder.getFileName)
        .fold("oltp")(_.toString)
        .map(c =>
          if c.isLetterOrDigit && c < 128 || "_.-".contains(c) then
            c
          else
            '_'
        )
      val setup = MirrorSetup(db, source)
      interval.fold(setup)(v =>
        setup.withInterval(
          intervalOf(v).getOrElse(
            throw invalid(s"has mirrorInterval '${v}': use a time such as 500ms, 5s, or 1m")
          )
        )
      )
    }

  end mirrorOf

  private def intervalOf(v: String): Option[FiniteDuration] =
    val time = "([1-9][0-9]{0,8}) ?(ms|s|m|h)".r
    v.trim.toLowerCase match
      case time(n, unit) =>
        Some(
          FiniteDuration(
            n.toLong,
            unit match
              case "ms" =>
                MILLISECONDS
              case "s" =>
                SECONDS
              case "m" =>
                MINUTES
              case _ =>
                HOURS
          )
        )
      case _ =>
        None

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

    /** Whether the last connector is closing it; the folder can be opened again after that */
    var closing: Boolean = false

    val mirror: Option[StoreMirror] = setup.mirror.map(StoreMirror(_, setup.tables, () => store))

  private val entries = mutable.HashMap.empty[String, Entry]
  // The folders being opened for the first connector, which is outside the lock
  private val opening = mutable.HashSet.empty[String]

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

    /** The mirror of the folder's store, if it has one */
    def mirror: Option[StoreMirror] = entry.mirror

    def release(): Unit =
      val isLast = OpenStores.this.synchronized {
        val last = !released && entry.users == 1
        if !released then
          released = true
          entry.users -= 1
        if last then
          entry.closing = true
          // Cuts the failed commits while the folder is locked, so that no later open replays them
          try
            reopenIfFailed(entry)
          catch
            case NonFatal(e) =>
              warn(s"Could not repair the failed OLTP store at ${entry.path}: ${e.getMessage}")
        last
      }
      if isLast then
        // The mirror's last cut may take long, so the stores of other folders don't wait for it
        try entry.mirror.foreach(_.close())
        finally OpenStores.this.synchronized {
            try
              try entry.store.close()
              finally entry.lock.releaseWhen(entry.store.hasStopped)
            finally
              entries.remove(key)
              OpenStores.this.notifyAll()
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

  private def openEntry(path: String, setup: Setup): Entry =
    val (store, lock) = StoreLock.openWith(path)(open(IOPath.of(path), setup.config, None))
    try
      opened(path, setup, store, lock)
    catch
      case e: Throwable =>
        try store.close()
        finally lock.releaseWhen(store.hasStopped)
        throw e

  private def opened(path: String, setup: Setup, store: OltpStore, lock: StoreLock): Entry =
    // Before the mirror starts, since nothing else may use the store meanwhile
    OltpConnector.checked {
      // First, since the index entries are read from the rows
      StoreSchema(IOPath.of(path).resolve(StoreSchema.fileName)).align(store, setup.tables)
      setup.tables.foreach(IndexBuilder(store).align)
    }
    val old = StoreMirror.dropOldPins(store, setup.mirror)
    if old.nonEmpty then
      warn(
        s"The OLTP store at ${path} is no longer mirrored as ${old.mkString(", ")}. " +
          "Its log now drops the changes that mirror lacks, so turning it on again copies " +
          "the tables in full"
      )
    val entry = Entry(path, setup, store, lock)
    entry.mirror.foreach(_.start())
    entry

  /**
    * The store at `path`, opened unless this process has it open
    *
    * @throws wvlet.lang.api.WvletLangException
    *   INVALID_ARGUMENT when another process has it open, or this one with another setup
    */
  def acquire(path: String, setup: Setup): Use =
    val key = Path.of(path).toAbsolutePath.normalize.toString
    useOpen(key, path, setup).getOrElse {
      // Building an index may take long, so the stores of other folders don't wait for it
      var entry = Option.empty[Entry]
      try entry = Some(openEntry(path, setup))
      finally synchronized {
          opening -= key
          entry.foreach { e =>
            e.users = 1
            entries(key) = e
          }
          notifyAll()
        }
      Use(key, entry.get)
    }

  /** A use of the store when it is open, or None after marking its folder as being opened */
  private def useOpen(key: String, path: String, setup: Setup): Option[Use] = synchronized {
    while opening(key) || entries.get(key).exists(_.closing) do
      wait()
    val entry = entries.get(key)
    if entry.isEmpty then
      opening += key
    entry.map { e =>
      if e.setup != setup then
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"The OLTP store at ${path} is already open in this process with other tables or " +
              "another isolation, buffer, or mirror: use the same settings, or close it first"
          )
      reopenIfFailed(e)
      e.users += 1
      Use(key, e)
    }
  }

end OpenStores

private[connector] object OpenStores
    extends OpenStores((dir, config, cutAfter) => OltpStore.open(dir, config, cutAfter = cutAfter)):
  /**
    * What the connectors of one folder must agree on: how rows are written, and where they are
    * mirrored
    */
  case class Setup(tables: Seq[OltpTable], config: OltpConfig, mirror: Option[MirrorSetup] = None)

/**
  * A connector over an OLTP store opened in this process: its tables are typed for the compiler,
  * readable by the engine, and read and written in transactions through [[keyedTables]]
  *
  * @param beginOn
  *   begins a transaction on the store, which changes when a shared store is reopened
  * @param mirror
  *   the store's mirror, which [[tools]] tell about and rebuild
  */
class OltpConnector(
    val name: String,
    beginOn: () => Transaction,
    oltpTables: Seq[OltpTable],
    closeStore: () => Unit,
    mirror: () => Option[StoreMirror] = () => None
) extends Connector:
  override def connectorType: String = "oltp"

  override def tools: Seq[ToolSpec] =
    if mirror().isEmpty then
      Nil
    else
      Seq(
        ToolSpec(
          StoreMirror.StatusTool,
          "Tell which version of the tables the mirror holds, how many commits it is behind, " +
            "and why its last copy failed",
          OltpConnector.noArguments
        ),
        ToolSpec(
          StoreMirror.RebuildTool,
          "Replace the mirrored tables by new copies of the store's tables",
          OltpConnector.noArguments
        )
      )

  override def invoke(tool: String, args: JSONObject): ToolResult =
    (tool, mirror()) match
      case (StoreMirror.StatusTool, Some(m)) =>
        ToolResult(m.status.toJson)
      case (StoreMirror.RebuildTool, Some(m)) =>
        m.rebuild()
        ToolResult(m.status.toJson)
      case _ =>
        super.invoke(tool, args)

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
    new KeyedTableStore with MirroredTables:
      override def tables: Seq[KeyedTable]              = keyed
      override def begin(): KeyedTransaction            = OltpTransaction(beginOn())
      override def openMirror(): Option[MirrorSnapshot] = mirror().flatMap(_.open())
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
        val txn = OltpTransaction(beginOn())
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

    override def hasWrites: Boolean = tx.hasWrites

    override def hasWritten(table: String, key: Seq[Any]): Boolean = OltpConnector.checked {
      val t = oltpTable(table)
      tx.hasWritten(t.table.rowKey(keyOf(t, key)))
    }

    override def storedKey(table: String, key: Seq[Any]): Seq[Any] = OltpConnector.checked(
      coerceKey(oltpTable(table), key)
    )

    private def keyOf(t: OltpTable, key: Seq[Any]) = t.encodeKey(coerceKey(t, key))

    private def coerceKey(t: OltpTable, key: Seq[Any]): Seq[Any] =
      if key.size != t.keyTypes.size then
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"${t.name} has ${t.keyTypes.size} key columns, but the key has ${key.size}"
          )
      t.keyTypes.zip(key).map((tpe, v) => tpe.coerce(v))

    override def commit(): Long = tx.commit()

    override def rollback(): Unit = tx.rollback()

  end OltpTransaction

end OltpConnector

object OltpConnector:
  private val noArguments = JSONObject(
    Seq("type" -> JSONString("object"), "properties" -> JSONObject(Nil))
  )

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
  private[connector] def checked[A](body: => A): A =
    try
      body
    catch
      case e: TableError =>
        throw StatusCode.INVALID_ARGUMENT.newException(e.getMessage, e)
      case e: IllegalArgumentException =>
        throw StatusCode.INVALID_ARGUMENT.newException(e.getMessage, e)

end OltpConnector
