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
package wvlet.lang.server

import wvlet.lang.access.Grant
import wvlet.lang.access.Grantee
import wvlet.lang.access.Privilege
import wvlet.lang.access.SecurableObject
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.remote.LocationIdentity
import wvlet.lang.compiler.remote.RemoteAccess
import wvlet.lang.engine.catalog.S3Settings
import wvlet.lang.engine.catalog.lstore.LogCatalog
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.runner.engine.NewSharedDatabase
import wvlet.lang.runner.engine.SharedDatabase
import wvlet.lang.runner.engine.SharedDatabases
import wvlet.lang.server.job.ConfigReader
import wvlet.lang.server.job.StageCluster
import wvlet.uni.json.JSON
import wvlet.uni.log.LogSupport

import java.io.IOException
import java.nio.charset.CharacterCodingException
import java.nio.file.Files
import java.nio.file.InvalidPathException
import java.nio.file.Path
import java.nio.file.attribute.BasicFileAttributes
import java.nio.file.attribute.FileTime
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import scala.collection.immutable.ListMap
import scala.util.control.NonFatal

/**
  * A shared database in `databases.json`: its folder, the role that its clients get, and whether
  * their credentials may name writes ([[SharedDatabase.namesWrites]])
  */
case class DatabaseEntry(
    path: String,
    clientRole: LocationIdentity = LocationIdentity(),
    namesWrites: Boolean = false
)

/** Reads and writes the text of `databases.json`: the folder of each shared database by its name */
object DatabaseConfig:
  private val NamesWrites = "manyFiles"

  private[server] val keys: Set[String] = Set("path", "role", "externalId", NamesWrites)

  def parse(text: String, path: String = ServerFiles.Databases): ListMap[String, DatabaseEntry] =
    val reader = ConfigReader(s"databases file ${path}")
    val all    = reader
      .parse(text, Set("databases"))
      .get("databases")
      .toSeq
      .flatMap(reader.fields(_, "databases", Set.empty))
      .map { (given_, body) =>
        val name                              = given_.toLowerCase
        val what                              = s"database '${given_}'"
        val fields                            = reader.fields(body, what, keys)
        def text(key: String): Option[String] = fields
          .get(key)
          .map(reader.textOf(_, s"the ${key} of ${what}"))
        val folder = text("path")
          // All of them: the file is written again with this path, which must not change each time
          .map(_.replaceFirst("/+\\z", ""))
          .getOrElse(reader.fail(s"${what} needs a path"))
        val clientRole = LocationIdentity(text("role"), text("externalId"))
        LocationConfig.checkRole(reader, what, clientRole)
        val namesWrites = fields
          .get(NamesWrites)
          .exists {
            case JSON.JSONBoolean(b) =>
              b
            case _ =>
              reader.fail(s"the ${NamesWrites} of ${what} must be true or false")
          }
        if namesWrites && clientRole.role.isEmpty then
          reader.fail(s"${what} has ${NamesWrites}, which is for a role")
        if !SharedDatabases.isValidName(name) then
          reader.fail(
            s"${what} needs another name: one of letters, digits, and _ that Wvlet doesn't use itself"
          )
        val path =
          if RemoteAccess.isRemote(folder) then
            folder
          else
            val local =
              try
                Path.of(folder)
              catch
                case e: InvalidPathException =>
                  reader.fail(s"the path of ${what} isn't a path: ${e.getReason}")
            if !local.isAbsolute then
              reader.fail(s"the path of ${what} must be absolute, but is ${folder}")
            local.normalize.toString
        name -> DatabaseEntry(path, clientRole, namesWrites)
      }
    all
      .groupBy(_._1)
      .find(_._2.size > 1)
      .foreach((name, _) => reader.fail(s"it has two databases named ${name}"))
    all
      .combinations(2)
      .collectFirst {
        case Seq((a, x), (b, y)) if overlaps(x.path, y.path) =>
          (a, b)
      }
      .foreach((a, b) => reader.fail(s"the folders of ${a} and ${b} are inside one another"))
    ListMap.from(all)

  end parse

  /** The databases of the file, if there is one */
  def read(path: Path): ListMap[String, DatabaseEntry] =
    if Files.exists(path) then
      parse(Files.readString(path), path.toString)
    else
      ListMap.empty

  def render(databases: Iterable[(String, DatabaseEntry)]): String =
    def q(s: String): String = JSON.JSONString(s).toJSON
    databases
      .map { (name, e) =>
        val fields =
          Seq("path" -> e.path) ++ e.clientRole.role.map("role" -> _) ++
            e.clientRole.externalId.map("externalId" -> _)
        (
          fields.map((k, v) => s"${q(k)}: ${q(v)}") ++
            Option.when(e.namesWrites)(s"${q(NamesWrites)}: true")
        ).mkString(s"    ${q(name)}: {", ", ", "}")
      }
      .mkString("{\n  \"databases\": {\n", ",\n", "\n  }\n}\n")

  /** Whether two folders are the same, or one is inside the other */
  def overlaps(a: String, b: String): Boolean =
    // Two schemes of one store
    def key(p: String) = s"${p.stripSuffix("/").replaceFirst("^azure://", "az://")}/"
    val (x, y)         = (key(a), key(b))
    x.startsWith(y) || y.startsWith(x)

end DatabaseConfig

/** Where `create database` puts a database's name and folder, instead of the operator's file */
trait CreatedDatabases:
  def all: Seq[(String, String)]
  def add(name: String, path: String): Unit
  def remove(name: String): Unit

/**
  * The databases in the file `path`, which [[ServerFiles.Databases]] names. An invalid file stops
  * the server; a later edit that is invalid keeps the last good list. A database that can't be
  * opened doesn't stop anything: it is tried again every `retryMillis`.
  *
  * Entries that an edit adds are opened in the background. One that it removes or moves stays as it
  * is until a restart
  *
  * @param created
  *   holds the databases that users create, and leaves the file to the operator, whose entries win
  */
class ServerDatabases(
    path: Path,
    s3: S3Settings = S3Settings.default,
    retryMillis: Long = ServerDatabases.RetryMillis,
    startMillis: Long = ServerDatabases.StartMillis,
    created: Option[CreatedDatabases] = None
) extends SharedDatabases
    with AutoCloseable
    with LogSupport:

  private type Stamp = Option[(FileTime, Long)]

  private val databases = ConcurrentHashMap[String, SharedDatabase]()

  @volatile
  private var list: Seq[SharedDatabase] = Nil

  @volatile
  private var seen: Stamp = stampNow

  // Whether the file as `seen` could not be read, which may pass
  @volatile
  private var isUnread = false

  @volatile
  private var closed = false

  // Held to change the list, and by `create` during its requests to the storage
  private val changes = Object()

  // In one call, since the file may go away at any time
  private def stampNow: Stamp =
    try
      val a = Files.readAttributes(path, classOf[BasicFileAttributes])
      Some((a.lastModifiedTime(), a.size()))
    catch
      case _: IOException =>
        None

  private def read(): ListMap[String, DatabaseEntry] =
    val file             = DatabaseConfig.read(path)
    val (hidden, others) = created
      .toSeq
      .flatMap(_.all)
      // An operator may give a created database a role
      .filterNot((name, root) => file.get(name).exists(_.path == root))
      .partition((name, root) =>
        file.contains(name) || file.values.exists(e => DatabaseConfig.overlaps(e.path, root))
      )
    hidden.foreach { (name, root) =>
      warn(s"Database ${name} at ${root} isn't shared: an entry of ${path} has its name or folder")
    }
    file ++ others.map((name, root) => name -> DatabaseEntry(root))

  add(read())
  openAll(startMillis)

  private val opener = Thread
    .ofVirtual()
    .name("wvlet-shared-databases")
    .start { () =>
      try
        while !closed do
          Thread.sleep(retryMillis)
          if isUnread then
            seen = None
            current()
          openAll(retryMillis)
      catch
        case _: InterruptedException =>
    }

  override def close(): Unit =
    closed = true
    opener.interrupt()

  private def add(entries: Iterable[(String, DatabaseEntry)]): Unit =
    entries.foreach { (name, e) =>
      val db = databases.compute(
        name,
        (_, now) =>
          if now == null then
            SharedDatabase(
              name,
              e.path,
              Left("the server is opening it"),
              e.clientRole,
              e.namesWrites
            )
          else if now.root == e.path then
            now.copy(clientRole = e.clientRole, namesWrites = e.namesWrites)
          else
            now
      )
      if db.root != e.path then
        warn(s"The new path of database ${name} takes effect when the server restarts")
    }
    publish()

  private def publish(): Unit =
    import scala.jdk.CollectionConverters.*
    // One at a time, or an older list could replace a newer one
    databases.synchronized {
      list = databases.values().asScala.toSeq.sortBy(_.name)
    }

  // Opens what isn't open yet, all at once, and waits for it for a while
  private def openAll(waitMillis: Long): Unit =
    val closedOnes = list.filter(_.catalog.isLeft)
    val done       = CountDownLatch(closedOnes.size)
    closedOnes.foreach { db =>
      Thread
        .ofVirtual()
        .start { () =>
          try open(db)
          finally done.countDown()
        }
    }
    done.await(waitMillis, TimeUnit.MILLISECONDS)

  private def open(db: SharedDatabase): Unit =
    val opened: Either[String, LogCatalog] =
      try
        Right(LogWarehouse.open(db.root, s3 = s3))
      catch
        case NonFatal(e) =>
          warn(s"Database ${db.name} at ${db.root} can't be opened: ${e.getMessage}")
          Left(SharedDatabases.AskOperator)
    databases.computeIfPresent(
      db.name,
      (_, now) =>
        if now.catalog.isRight then
          now
        else
          now.copy(catalog = opened)
    )
    publish()

  override def current(): Seq[SharedDatabase] =
    if stampNow != seen then
      changes.synchronized {
        val stamp = stampNow
        if stamp != seen then
          seen = stamp
          isUnread = false
          try
            val known = databases.keySet()
            val fresh = read()
            val isNew = fresh.keys.exists(!known.contains(_))
            add(fresh)
            if isNew then
              Thread.ofVirtual().start(() => openAll(retryMillis))
          catch
            case NonFatal(e) =>
              isUnread = isPassing(e)
              error(s"Keeping the last list of databases: ${ServerDatabases.reasonOf(e)}")
      }
    list

  // Text that isn't UTF-8 stays so until the next edit
  private def isPassing(e: Throwable): Boolean =
    e match
      case _: CharacterCodingException =>
        false
      case _: IOException =>
        true
      case _ =>
        false

  override def create(db: NewSharedDatabase): Unit = changes.synchronized {
    val access  = db.accessControl
    val isAdmin = access.isAdmin(db.principal)
    // As the file is now, so that an edit since then isn't lost. An invalid one fails here
    val entries = read()
    // Those who have grants on the name would take the new database for the one that they know
    def hasGrants = access.listGrants().exists(g => ServerDatabases.isIn(g.obj, db.name))
    if databases.containsKey(db.name) || entries.contains(db.name) || (!isAdmin && hasGrants) then
      throw SharedDatabases.nameTaken(db.name)
    if (entries.values.map(_.path) ++ list.map(_.root)).exists(DatabaseConfig.overlaps(_, db.root))
    then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          "A shared database is in this folder, around it, or inside it. Choose another folder"
        )
    val catalog =
      if !db.ifNotExists then
        LogWarehouse.create(db.root, s3 = s3)
      else if isAdmin then
        LogWarehouse.openOrCreate(db.root, s3 = s3)
      else if LogWarehouse.exists(db.root, s3 = s3) then
        throw StatusCode
          .PERMISSION_DENIED
          .newException("Only an admin may share a database that exists already")
      else
        LogWarehouse.create(db.root, s3 = s3)
    val owns = Grant(
      Privilege.ownership,
      SecurableObject.catalog(db.name),
      Grantee.User(db.principal.user)
    )
    try
      val forget = store(db.name, db.root, entries)
      if !isAdmin then
        try
          access.grant(owns)
        catch
          case NonFatal(e) =>
            try
              forget()
            catch
              case NonFatal(e2) =>
                warn(s"Database ${db.name} stays in the list without an owner: ${e2}")
                e.addSuppressed(e2)
            throw e
    catch
      case NonFatal(e) =>
        val code =
          e match
            case w: WvletLangException =>
              w.statusCode
            case _ =>
              StatusCode.INTERNAL_ERROR
        throw code.newException(
          s"Failed to share database ${db.name}: ${ServerDatabases.reasonOf(e)}. The folder ${db
              .root} holds a " +
            "database now, so use another folder, or let an admin run the statement with " +
            "`if not exists`",
          e
        )
    if !isAdmin then
      db.accessAudit.changed(db.principal, isGrant = true, Seq(owns))
    databases.put(db.name, SharedDatabase(db.name, db.root, Right(catalog)))
    // `current` reads the file again, with what else an operator added to it
    publish()
    info(s"${db.principal} created database ${db.name} at ${db.root}")
  }

  // Returns what takes it back
  private def store(
      name: String,
      root: String,
      entries: ListMap[String, DatabaseEntry]
  ): () => Unit =
    created match
      case Some(c) =>
        c.add(name, root)
        () => c.remove(name)
      case None =>
        val file =
          if Files.exists(path) then
            path.toRealPath()
          else
            path
        PrivateFile.replace(
          file,
          DatabaseConfig.render(entries.toSeq :+ (name -> DatabaseEntry(root)))
        )
        () => PrivateFile.replace(file, DatabaseConfig.render(entries))

end ServerDatabases

object ServerDatabases:
  /** How often a database that can't be opened is tried again */
  val RetryMillis: Long = 30_000L

  /** How long the start of a server waits for its databases */
  val StartMillis: Long = 10_000L

  // Some I/O errors have only a path as their message
  private def reasonOf(e: Throwable): String =
    e match
      case w: WvletLangException =>
        w.getMessage
      case _ =>
        e.toString

  private def isIn(obj: SecurableObject, database: String): Boolean = obj
    .selfAndAncestors
    .contains(SecurableObject.catalog(database))

/** What flow runs share with the queries of the server */
private[server] case class FlowResources(cluster: StageCluster, shared: SharedDatabasesOfServer)

/** The shared databases of a server that may have none */
private[server] class SharedDatabasesOfServer(val databases: Option[ServerDatabases])
    extends AutoCloseable:
  override def close(): Unit = databases.foreach(_.close())
