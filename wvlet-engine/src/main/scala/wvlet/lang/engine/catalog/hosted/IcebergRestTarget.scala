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
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.remote.RemoteAccess
import wvlet.lang.engine.catalog.DataFileWriter
import wvlet.lang.engine.catalog.IcebergCheckedCommit
import wvlet.lang.engine.catalog.IcebergWriteId
import wvlet.lang.engine.catalog.IcebergWriter
import wvlet.lang.engine.catalog.ObjectDatabase
import wvlet.lang.engine.catalog.TableRead
import wvlet.lang.engine.catalog.lstore.LogDatabases
import wvlet.lang.engine.distributed.DatabaseSink
import wvlet.lang.engine.distributed.IcebergSink
import wvlet.lang.engine.distributed.PublishResult
import wvlet.lang.engine.distributed.WriteSink
import wvlet.lang.engine.distributed.WrittenFile
import wvlet.lang.engine.vector.Schema
import wvlet.lang.lstore.LogStorage
import wvlet.uni.cloud.iceberg.IcebergDataFile
import wvlet.uni.cloud.iceberg.IcebergFileCommit
import wvlet.uni.cloud.iceberg.IcebergLoadedTable
import wvlet.uni.cloud.iceberg.IcebergRestCatalog
import wvlet.uni.cloud.iceberg.IcebergSnapshotConflict
import wvlet.uni.cloud.iceberg.IcebergTableId
import wvlet.uni.cloud.parquet.ParquetDatasetWriteOptions
import wvlet.uni.cloud.parquet.ParquetException
import wvlet.uni.cloud.parquet.ParquetWriteMode
import wvlet.uni.json.JSON.*
import wvlet.uni.log.LogSupport

/**
  * How the tasks of a query write the files of a REST catalog's tables, with the credentials of the
  * process that runs them
  *
  * @param load
  *   the table as the catalog has it now, which this process may write
  * @param storeOf
  *   how to reach the folder of a table, which may not exist yet, without credentials
  */
private[hosted] class IcebergRestFiles(
    val load: (String, String) => Option[IcebergLoadedTable],
    val storeOf: (String, Option[IcebergLoadedTable]) => ObjectDatabase
):
  def whyNot(schema: String, table: String): Option[String] = load(schema, table)
    .filter(IcebergRestFiles.isPartitioned)
    .map(_ => s"${table} is partitioned")

private[hosted] object IcebergRestFiles:
  /** What tells the table from another one of the same name */
  def uuidOf(t: IcebergLoadedTable): Option[String] = text(t, "table-uuid")

  def lastSequenceOf(t: IcebergLoadedTable): Long =
    t.metadata.get("last-sequence-number") match
      case Some(JSONLong(n)) =>
        n
      case _ =>
        0L

  private def text(t: IcebergLoadedTable, key: String): Option[String] = t
    .metadata
    .get(key)
    .collect { case JSONString(s) =>
      s
    }

  /** The table's folder, without a trailing `/` */
  def locationOf(t: IcebergLoadedTable): String = text(t, "location")
    .getOrElse(
      throw StatusCode
        .QUERY_EXECUTION_FAILURE
        .newException(s"The catalog gave no location for ${t.id}")
    )
    .stripSuffix("/")

  /** Fail unless this process may write under `root`: a server's operator lists the prefixes */
  def checkRoot(table: String, root: String): Unit =
    if !root.startsWith("s3://") then
      throw StatusCode
        .NOT_IMPLEMENTED
        .newException(s"The wvlet engine can't write ${table}: its files are not on s3://")
    RemoteAccess.check(s"${root}/")

  private def isPartitioned(t: IcebergLoadedTable): Boolean =
    val current = t.metadata.get("default-spec-id").map(_.toJSON)
    t.metadata.get("partition-specs") match
      case Some(JSONArray(specs)) =>
        specs.exists {
          case s: JSONObject if s.get("spec-id").map(_.toJSON) == current =>
            s.get("fields") match
              case Some(JSONArray(fields)) =>
                fields.nonEmpty
              case _ =>
                false
          case _ =>
            false
        }
      case _ =>
        false

end IcebergRestFiles

/**
  * A table of an Iceberg REST catalog that the tasks of a query write files to, committed as one
  * snapshot (`design/distributed.md`, Iceberg tables). `reads` gives, once the query ran, the table
  * versions that it read
  */
private[hosted] class IcebergRestTarget(
    name: String,
    client: IcebergRestCatalog,
    id: IcebergTableId,
    requests: CatalogRequests,
    tables: IcebergRestFiles,
    writeId: String,
    append: Boolean,
    ifNotExists: Boolean,
    reads: () => Seq[TableRead] = () => Nil
) extends HostedTarget
    with LogSupport:
  import IcebergRestFiles.*

  private case class Plan(
      schema: Schema,
      commit: IcebergFileCommit,
      // Whether the write replaces or adds to a table, and that table's id
      existed: Boolean,
      uuid: Option[String],
      database: ObjectDatabase
  ):
    val storage: LogStorage = LogDatabases.unregistered(database)

  private val commitId = IcebergWriteId(writeId, client.findCommit(id, _))

  // Only the coordinator creates it. Object stores have no hidden files that storage would list
  private val marker = s"data/${writeId}.writing"

  // The commit as the table was when the query started, which gives the files their field ids
  private var planned = Option.empty[Plan]
  private var sending = Option.empty[IcebergFileCommit]
  private var lost    = false
  // Whether [[landed]] found the commit
  private var isThere = false

  override def lostToCreator: Boolean = lost

  private def current(): Option[IcebergLoadedTable] = tables.load(id.namespace.toString, id.name)

  override def sink(schema: Schema, sources: IndexedSeq[Int]): WriteSink =
    // A second run of the query must not plan again: the first one's files may be in the folder
    if planned.isEmpty then
      val before = current()
      val commit = creating(writing(open(schema)))
      try
        val root = commit.root.stripSuffix("/")
        checkRoot(name, root)
        val plan = Plan(
          schema,
          commit,
          before.isDefined,
          before.flatMap(uuidOf),
          tables.storeOf(root, before)
        )
        // A coordinator that takes over puts it too, always empty, and only this write reads it
        plan.storage.putNew(marker, Array.emptyByteArray)
        planned = Some(plan)
      catch
        case e: Throwable =>
          commit.close()
          throw e
    val p = planned.get
    WriteSink(
      "data",
      schema,
      sources,
      iceberg = Some(
        IcebergSink(
          p.database.root,
          marker,
          DataFileWriter.fieldIdsOf(p.commit.schema),
          DatabaseSink.DefaultFileBytes,
          Some(p.database)
        )
      )
    )

  end sink

  // What the query of a replace read of this table, once it ran
  private lazy val own: IcebergRestReads = IcebergRestReads(
    name,
    client,
    id,
    requests,
    if append || ifNotExists then
      Nil
    else
      reads()
  )

  // `rejected` is the error when the table can't take the columns. With `replaced`, a replace
  // removes only those files, at the snapshot `checked`. One of the whole table expects `snapshot`
  private def open(
      schema: Schema,
      rejected: ParquetException => Exception = identity,
      replaced: Option[Seq[String]] = None,
      snapshot: Option[Option[Long]] = None,
      checked: Option[Option[Long]] = None
  ): IcebergFileCommit =
    def commitWith(options: ParquetDatasetWriteOptions): IcebergFileCommit = client.newFileCommit(
      id,
      DataFileWriter.parquetSchemaOf(schema),
      options
    )
    try
      if append then
        commitWith(IcebergWriter.optionsOf(ParquetWriteMode.Append))
      else if ifNotExists then
        commitWith(IcebergWriter.optionsOf(ParquetWriteMode.ErrorIfExists))
      else
        IcebergWriter.openReplace(replaced, snapshot, checked)(commitWith)
    catch
      case e: ParquetException if !e.isInstanceOf[IcebergSnapshotConflict] =>
        throw rejected(e)

  // Errors of `body`, which writes to the table, as those of the query
  private def writing[A](body: => A): A =
    IcebergRestWriter.inSchema(id.namespace.toString)(
      requests.explained(s"write table ${name}")(body)
    )

  // Remembers when `body` fails because another writer created the table
  private def creating[A](body: => A): A =
    try
      body
    catch
      case e: WvletLangException =>
        if ifNotExists then
          lost =
            try
              current().isDefined
            catch
              case _: WvletLangException =>
                false
        throw e

  /** The table's last sequence number: a commit of this write has a higher one */
  override def version(): Long =
    if planned.exists(_.existed) then
      current().fold(0L)(lastSequenceOf)
    else
      0L

  override def share(): Unit = commitId.share()

  // A replace that read the table is checked from the version it read, which only this process knows
  override def isResumable: Boolean =
    !ifNotExists && planned.exists(p => !p.existed || p.uuid.isDefined) &&
      (append || !IcebergRestReads.isRead(name, reads()))

  override def targetId: String =
    val table = planned.flatMap(_.uuid).getOrElse("to create")
    s"Iceberg table ${table} as ${name}, append=${append}"

  override def publish(base: Long, written: Seq[WrittenFile]): PublishResult =
    try
      creating {
        own.explaining {
          writing {
            val added = written.flatMap(_.iceberg)
            commitId.publish(planned.flatMap(_.uuid), base) {
              sending match
                case Some(c) =>
                  // Sending again never commits twice
                  commitId.commit(c, added)
                case None =>
                  commitNow(added)
            }
          }
        }
      }
    catch
      case e: WvletLangException =>
        commitId.refused(e)

  private def send(c: IcebergFileCommit, added: Seq[IcebergDataFile]): Unit =
    sending = Some(c)
    try
      commitId.commit(c, added)
    catch
      case e: IcebergSnapshotConflict =>
        // It didn't land, so another commit may be sent
        sending = None
        c.close()
        throw e

  // Commits to the table as it is now, which must take the files as they were written. A new
  // table keeps the first plan, whose commit fails if there is a table by now
  private def commitNow(added: Seq[IcebergDataFile]): Unit =
    val p = planned.get
    if !p.existed then
      // An earlier process may have created the table with these files, and a drop deleted them
      if !IcebergWriteId.hasAll(files(), added) then
        throw conflict("was dropped")
      // The query may have read the table before it was dropped
      own.check()
      send(p.commit, added)
    else
      // A drop may have deleted the files of this write too, even if there is a new table by now
      val before = current()
      if before.isEmpty || before.flatMap(uuidOf) != p.uuid || p.storage.read(marker).isEmpty then
        throw conflict("was dropped or replaced")
      own.check()
      val replaced = own.replacedFiles(p.schema)
      // Checks again first, as the files to replace were listed after the first check
      own.commit(IcebergCheckedCommit.MaxCommits) { checked =>
        val now = open(
          p.schema,
          e => conflict(s"doesn't take the rows anymore (${e.getMessage})"),
          replaced,
          own.snapshot,
          checked
        )
        if now.schema != p.commit.schema || now.root != p.commit.root then
          now.close()
          throw conflict("was replaced or its columns changed")
        send(now, added)
      }

  end commitNow

  private def conflict(what: String): WvletLangException = StatusCode
    .COMMIT_CONFLICT
    .newException(
      s"Cannot commit the change of table ${name}: the table ${what} while the query ran"
    )

  override def landed(): Boolean =
    val found =
      try
        writing(commitId.landed(sending))
      catch
        case e: WvletLangException =>
          debug(s"Can't tell whether write ${writeId} landed: ${e.getMessage}")
          false
    isThere = isThere || found
    found

  override def files(): Seq[String] = planned
    .toSeq
    .flatMap(_.storage.list(s"data/${writeId}-", limit = Int.MaxValue))

  override def delete(paths: Seq[String]): Unit = planned.foreach(_.storage.deleteAll(paths))

  override def close(): Unit =
    (planned.map(_.commit) ++ sending).foreach(_.close())
    // Without a plan, the coordinator whose commit is in the table wrote the marker
    def landedIn = Option
      .when(isThere)(current())
      .flatten
      .map(t => LogDatabases.unregistered(tables.storeOf(locationOf(t), Some(t))))
    planned.map(_.storage).orElse(landedIn).foreach(_.delete(marker))

end IcebergRestTarget
