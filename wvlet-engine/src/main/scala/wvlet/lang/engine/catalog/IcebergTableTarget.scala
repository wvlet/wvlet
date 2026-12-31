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
package wvlet.lang.engine.catalog

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.distributed.IcebergSink
import wvlet.lang.engine.distributed.PublishResult
import wvlet.lang.engine.distributed.TableTarget
import wvlet.lang.engine.distributed.WriteSink
import wvlet.lang.engine.distributed.WrittenFile
import wvlet.lang.engine.vector.*
import wvlet.uni.cloud.iceberg.Iceberg
import wvlet.uni.cloud.iceberg.IcebergDataFile
import wvlet.uni.cloud.iceberg.IcebergFileCommit
import wvlet.uni.cloud.iceberg.IcebergSnapshotConflict
import wvlet.uni.cloud.parquet.ParquetDatasetWriteOptions
import wvlet.uni.cloud.parquet.ParquetException
import wvlet.uni.cloud.parquet.ParquetWriteMode
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.log.LogSupport

import scala.util.control.NonFatal

/**
  * An Iceberg table that the tasks of a query write files to, committed as one snapshot
  * (`design/distributed.md`, Iceberg tables). `reads` gives, once the query ran, its reads of this
  * table, which a replace must not commit after a change since
  */
class IcebergTableTarget(
    warehouse: IcebergWarehouse,
    key: String,
    writeId: String,
    append: Boolean,
    properties: Map[String, String] = Map.empty,
    reads: () => Seq[IcebergRead] = () => Nil
) extends TableTarget
    with LogSupport:
  import IcebergTableTarget.*

  warehouse.requireSchemaOf(key)
  private val path    = SourceDescriptor.absolute(warehouse.pathOf(key))
  private val existed = IcebergWriter.isTable(path)
  private val uuid    =
    if existed then
      IcebergRead.metadataOf(path).flatMap(_.tableId)
    else
      None

  private val id = IcebergWriteId(writeId, Iceberg.findCommit(path, _))

  // uni creates no table over Parquet files, unless a name in their path starts with `_`. A new
  // table's files have such a folder, so that those of a dead coordinator don't block the next one
  private val dataDir =
    if existed then
      DataDir
    else
      newTableDir(writeId)

  private val marker = markerIn(dataDir, writeId)

  // The commit as the table was when the query started, which gives the files their field ids
  private var planned = Option.empty[(Schema, IcebergFileCommit)]
  private var sending = Option.empty[IcebergFileCommit]

  private def pathOf(file: String): IOPath = IOPath.parse(s"${path}/${file}")

  override def prepare(): Unit =
    FileSystem.createDirectoryIfNotExists(pathOf(dataDir))
    FileSystem.writeString(pathOf(marker), "")

  def sink(schema: Schema, sources: IndexedSeq[Int]): WriteSink =
    // A second run of the query must not plan again: the first one's files may be in the folder
    if planned.isEmpty then
      planned = Some((schema, open(schema)))
    WriteSink(
      dataDir,
      schema,
      sources,
      iceberg = Some(IcebergSink(path, marker, fieldIds(planned.get._2)))
    )

  // With `replaced`, a replace removes only those files, at the snapshot `checked`. One of the whole
  // table expects `snapshot`
  private def open(
      schema: Schema,
      replaced: Option[Seq[String]] = None,
      snapshot: Option[Option[Long]] = None,
      checked: Option[Option[Long]] = None
  ): IcebergFileCommit =
    def commitWith(options: ParquetDatasetWriteOptions): IcebergFileCommit = Iceberg.newFileCommit(
      path,
      DataFileWriter.parquetSchemaOf(schema),
      options.withTableProperties(properties)
    )
    try
      if append then
        commitWith(IcebergWriter.optionsOf(ParquetWriteMode.Append))
      else
        IcebergWriter.openReplace(replaced, snapshot, checked)(commitWith)
    catch
      case e: ParquetException if !e.isInstanceOf[IcebergSnapshotConflict] =>
        throw IcebergWriter.failed(path, e)

  private def fieldIds(c: IcebergFileCommit): IndexedSeq[Int] = DataFileWriter.fieldIdsOf(c.schema)

  /** The table's last sequence number: a commit of this write has a higher one */
  def version(): Long =
    if existed then
      IcebergRead.metadataOf(path).fold(0L)(_.lastSequence)
    else
      0L

  override def share(): Unit = id.share()

  // A replace that read the table is checked from the snapshot it read, which only this process
  // knows
  override def isResumable: Boolean = (!existed || uuid.isDefined) && reads().isEmpty

  override def targetId: String =
    s"Iceberg table ${uuid.getOrElse("to create")} in ${path}, append=${append}"

  def publish(base: Long, files: Seq[WrittenFile]): PublishResult =
    val added = files.flatMap(_.iceberg)
    try
      id.publish(uuid, base) {
        sending match
          case Some(c) =>
            // Sending again never commits twice
            id.commit(c, added)
          case None =>
            commitNow(added)
      }
    catch
      case e: ParquetException =>
        id.refused(
          try
            warehouse.checkUnchanged(key, reads())
            IcebergWriter.failed(path, e)
          catch
            case c: WvletLangException =>
              c
        )
      case e: WvletLangException =>
        id.refused(e)

  private def send(c: IcebergFileCommit, added: Seq[IcebergDataFile]): Unit =
    sending = Some(c)
    try
      id.commit(c, added)
    catch
      case e: IcebergSnapshotConflict =>
        // It didn't land, so another commit may be sent
        sending = None
        c.close()
        throw e

  // Commits to the table as it is now, which must take the files as they were written. A new
  // table keeps the first plan, whose commit fails if there is a table by now
  private def commitNow(added: Seq[IcebergDataFile]): Unit =
    val (schema, first) = planned.get
    // Dropping a table deletes the files of this write too, even if there is a new one by now
    if !FileSystem.exists(pathOf(marker)) then
      throw conflict("was dropped")
    val own                                                                          = reads()
    def commitTo(replaced: Option[Seq[String]], checked: Option[Option[Long]]): Unit =
      val now =
        try
          open(schema, replaced, IcebergRead.snapshotOf(own), checked)
        catch
          case e: WvletLangException =>
            throw conflict(s"doesn't take the rows anymore (${e.getMessage})")
      // An append would make the table again
      if append && !IcebergWriter.isTable(path) then
        now.close()
        throw conflict("was dropped")
      if now.schema != first.schema then
        now.close()
        throw conflict("was replaced or its columns changed")
      send(now, added)
    if !existed then
      // An earlier process may have created the table with these files, and a drop deleted them
      if !IcebergWriteId.hasAll(files(), added) then
        throw conflict("was dropped")
      // The query read a table that is gone since
      if own.nonEmpty then
        warehouse.checkUnchanged(key, own)
      send(first, added)
    else if own.isEmpty then
      commitTo(None, None)
    else
      warehouse.checkUnchanged(key, own)
      val replaced = warehouse.replacedFiles(key, schema)
      // Checks again first, as the files to replace were listed after the first check
      warehouse
        .checkedCommitOf(key, own, Nil)
        .commit(IcebergCheckedCommit.MaxCommits)(s => commitTo(replaced, Some(s)))

  end commitNow

  private def conflict(what: String): WvletLangException = StatusCode
    .COMMIT_CONFLICT
    .newException(
      s"Cannot commit the change of table ${key}: the table ${what} while the query ran"
    )

  def landed(): Boolean = id.landed(sending)

  def files(): Seq[String] =
    if FileSystem.isDirectory(pathOf(dataDir)) then
      FileSystem
        .list(pathOf(dataDir))
        .map(_.fileName)
        .filter(_.startsWith(s"${writeId}-"))
        .map(n => s"${dataDir}/${n}")
    else
      Nil

  def delete(paths: Seq[String]): Unit = paths.foreach(f => FileSystem.deleteIfExists(pathOf(f)))

  override def close(): Unit =
    (planned.map(_._2) ++ sending).foreach(_.close())
    // Another coordinator may have started the write before the table was there
    Seq(DataDir, newTableDir(writeId)).foreach(d =>
      FileSystem.deleteIfExists(pathOf(markerIn(d, writeId)))
    )
    // The write's own folder, and those of a table that wasn't created, unless they hold files
    val own    = Option(pathOf(newTableDir(writeId)))
    val tables =
      if IcebergWriter.isTable(path) then
        Nil
      else
        Seq(pathOf(DataDir), IOPath.parse(path))
    try
      (own ++ tables).foreach { d =>
        if FileSystem.isDirectory(d) && FileSystem.list(d).isEmpty then
          FileSystem.delete(d)
      }
    catch
      case NonFatal(e) =>
        debug(s"Kept the folder ${path}: ${e.getMessage}")

  def table: WarehouseTable = warehouse.committed(key)

end IcebergTableTarget

object IcebergTableTarget:
  private val DataDir = "data"

  private def newTableDir(writeId: String): String = s"${DataDir}/_${writeId}"

  private def markerIn(dir: String, writeId: String): String = s"${dir}/.${writeId}"
