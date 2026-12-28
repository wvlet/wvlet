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
import wvlet.lang.compiler.SourceIO
import wvlet.lang.engine.catalog.lstore.RealPath
import wvlet.lang.engine.vector.Schema
import wvlet.uni.cloud.parquet.ParquetDataset
import wvlet.uni.cloud.parquet.ParquetField
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.*

import scala.annotation.tailrec
import scala.util.control.NonFatal

/** The Iceberg table at `path` as a query read it; no state when there was no table */
private[engine] case class IcebergRead(path: String, state: Option[IcebergState]) extends TableRead

/** What tells one state of an Iceberg table's rows and columns from another */
private[engine] case class IcebergState(
    table: String,
    schemaId: Option[Long],
    snapshotId: Option[Long]
):
  /** The snapshot as uni gives it: older writers record -1 for a table without one */
  def currentSnapshot: Option[Long] = snapshotId.filter(_ >= 0)

  /** Whether both are states of one table with the same columns */
  def hasColumnsOf(other: IcebergState): Boolean =
    table == other.table && schemaId == other.schemaId

/**
  * The Iceberg table at `path` as a write that replaces some of its files listed them, with the
  * number of delete files it had, if known. Unlike an [[IcebergRead]], it conflicts only with a
  * commit that may delete rows of files that stay in the table
  */
private[engine] case class IcebergListing(
    path: String,
    state: IcebergState,
    deleteFiles: Option[Long]
) extends TableRead

private[engine] object IcebergRead:
  // `v3.metadata.json`, `00003-<uuid>.metadata.json`, or compressed: `v3.gz.metadata.json`, and
  // `v3.metadata.json.gz` of older writers
  private val MetadataFile = """v?(\d+)(?:[.-].*)?\.metadata\.json(?:\.gz)?""".r

  /** The state of the table at the local `path`, from its newest metadata file */
  def stateOf(path: String): Option[IcebergState] = metadataOf(path).map(_.state)

  /** The listing of the table at the local `path` that starts now */
  def listingOf(path: String): Option[IcebergListing] = metadataOf(path).map(_.listing(path))

  /** The metadata file `file` of a table, with its content unless that can't be read */
  private[catalog] class Metadata(val file: String, content: Option[JSONObject]):
    private def long(o: JSONObject, key: String): Option[Long] = o
      .get(key)
      .collect { case JSONLong(v) =>
        v
      }

    private def string(o: JSONObject, key: String): Option[String] = o
      .get(key)
      .collect { case JSONString(v) =>
        v
      }

    val state: IcebergState =
      content match
        case Some(m) =>
          IcebergState(
            string(m, "table-uuid").getOrElse(file),
            long(m, "current-schema-id"),
            long(m, "current-snapshot-id")
          )
        case None =>
          // Not readable, or deleted since: any later metadata file is another state
          IcebergState(file, None, None)

    private lazy val snapshots: Map[Long, JSONObject] =
      content
        .flatMap(_.get("snapshots"))
        .toSeq
        .collect { case JSONArray(ss) =>
          ss
        }
        .flatten
        .collect { case s: JSONObject =>
          s
        }
        .flatMap(s => long(s, "snapshot-id").map(_ -> s))
        .toMap

    private def summaryOf(snapshot: JSONObject): Option[JSONObject] = snapshot
      .get("summary")
      .collect { case s: JSONObject =>
        s
      }

    private def count(snapshot: JSONObject, key: String): Option[Long] = summaryOf(snapshot)
      .flatMap(string(_, key))
      .flatMap(_.toLongOption)

    /** The table's uuid, unless this file can't tell it */
    def tableId: Option[String] = content.flatMap(string(_, "table-uuid"))

    /** The sequence number of the newest snapshot that the table ever had, 0 without one */
    def lastSequence: Long = content.flatMap(long(_, "last-sequence-number")).getOrElse(0L)

    /** A table property */
    def property(key: String): Option[String] = content
      .flatMap(_.get("properties"))
      .collect { case p: JSONObject =>
        p
      }
      .flatMap(string(_, key))

    /** The listing of the table at `path` in this state */
    def listing(path: String): IcebergListing = IcebergListing(path, state, deleteFiles)

    // The delete files of the current snapshot, if its summary tells
    private def deleteFiles: Option[Long] = state
      .snapshotId
      .flatMap(snapshots.get)
      .flatMap(count(_, "total-delete-files"))

    private def isAppend(snapshot: JSONObject): Boolean = summaryOf(snapshot)
      .flatMap(string(_, "operation"))
      .contains("append")

    // Whether `p` holds for every snapshot of this state after `since`, as far as they are known
    @tailrec
    private def allSince(since: Option[Long], id: Option[Long] = state.snapshotId)(
        p: JSONObject => Boolean
    ): Boolean =
      id == since || {
        id.flatMap(snapshots.get) match
          case Some(s) if p(s) =>
            allSince(since, long(s, "parent-snapshot-id"))(p)
          case _ =>
            false
      }

    // Counts are optional in a summary, so one without any may hide deletes
    private def addsNoDeletes(snapshot: JSONObject): Boolean =
      isAppend(snapshot) ||
        count(snapshot, "total-delete-files").isDefined &&
        count(snapshot, "added-delete-files").forall(_ == 0)

    /** Whether each file of `l` that is still in the table has the rows it had then */
    def keepsRowsOf(l: IcebergListing): Boolean =
      state == l.state ||
        // Also when the snapshots in between have expired
        l.deleteFiles.contains(0L) && deleteFiles.contains(0L) ||
        // Without its content, a metadata file has no snapshot id either
        l.state.snapshotId.isDefined && allSince(l.state.snapshotId)(addsNoDeletes)

    def keepsRowsOf(before: Metadata): Boolean = keepsRowsOf(before.listing(file))

    /** Whether others have only added rows to the table since `before` */
    def onlyAddsTo(before: Metadata): Boolean =
      state == before.state ||
        before.state.snapshotId.isDefined && allSince(before.state.snapshotId)(isAppend)

  end Metadata

  /** The newest metadata file of the table at the local `path` */
  private[catalog] def metadataOf(path: String): Option[Metadata] =
    val folder = s"${path.stripSuffix("/")}/metadata"
    val files  =
      if SourceIO.isDirectory(folder) then
        SourceIO.listFiles(folder)
      else
        Nil
    files
      .flatMap { f =>
        f.split("[/\\\\]").last match
          case MetadataFile(version) =>
            Some(BigInt(version) -> f)
          case _ =>
            None
      }
      .maxByOption(_._1)
      .map { (_, file) =>
        val content =
          try
            val text =
              if file.endsWith(".gz") || file.endsWith(".gz.metadata.json") then
                SourceIO.readGzipAsString(file)
              else
                SourceIO.readAsString(file)
            Some(JSON.parse(text)).collect { case m: JSONObject =>
              m
            }
          catch
            case NonFatal(_) =>
              None
        Metadata(file, content)
      }

  end metadataOf

  /** The read of the Iceberg table in the local folder `path`, or None if there is none */
  def ofFolder(path: String): Option[IcebergRead] = stateOf(path).map(state =>
    IcebergRead(RealPath.of(path), Some(state))
  )

  /** Whether two local paths name one folder */
  def isSameFolder(a: String, b: String): Boolean = RealPath.of(a) == RealPath.of(b)

  /** The reads among `reads` of the table in the folder `path`, whatever names it */
  def of(path: String, reads: Seq[TableRead]): Seq[IcebergRead] =
    val target = RealPath.of(path)
    reads.collect {
      case r: IcebergRead if RealPath.of(r.path) == target =>
        r
    }

  /** The snapshot that a commit replacing every row must find in the table that `reads` are of */
  def snapshotOf(reads: Seq[IcebergRead]): Option[Option[Long]] = reads
    .headOption
    .flatMap(_.state)
    .map(_.currentSnapshot)

  /** Fail unless the table at `path`, shown as `name`, is still as `reads` found it */
  def checkUnchanged(name: String, path: String, reads: Seq[IcebergRead]): Unit =
    if reads.nonEmpty then
      val now = stateOf(path)
      if reads.exists(_.state != now) then
        throw changedMeanwhile(name)

  /**
    * The replace of files of the table shown as `name`, whose metadata `load` gives, by rows made
    * from it at `reads`. Its files were listed at `listings`. Or, with `onlyAdds`, the append of
    * such rows
    */
  def checkedCommitOf(
      name: String,
      reads: Seq[IcebergRead],
      listings: Seq[IcebergListing],
      newKeys: Option[IcebergNewKeys] = None,
      onlyAdds: Boolean = false
  )(load: => Option[Metadata]): IcebergCheckedCommit = IcebergCheckedCommit(
    () => changedMeanwhile(name),
    () => load,
    now => reads.forall(_.state == now.map(_.state)),
    hasReads = reads.nonEmpty,
    listings,
    newKeys,
    onlyAdds
  )

  def changedMeanwhile(name: String): WvletLangException = StatusCode
    .COMMIT_CONFLICT
    .newException(
      s"Another command changed table ${name} after this one read it: run this one again"
    )

  def droppedMeanwhile(name: String): WvletLangException = StatusCode
    .COMMIT_CONFLICT
    .newException(s"Another command dropped table ${name} meanwhile: run this one again")

  /** Fail unless `now` is of the table of `first`, shown as `name`. Changes of that one are fine */
  def checkExists(name: String, first: Option[Metadata], now: Option[Metadata]): Unit =
    val ids = Seq(first, now).map(_.getOrElse(throw droppedMeanwhile(name)).tableId)
    if ids.flatten.distinct.size > 1 then
      throw droppedMeanwhile(name)

  /**
    * Runs a write of rows made from reads that `check` checks. An error that comes from a change of
    * the table is a conflict, unless the change may be this commit
    */
  def writeAfter[A](check: => Unit)(write: => A): A =
    check
    try
      write
    catch
      case NonFatal(e) if !IcebergWriter.mayHaveLanded(e) =>
        check
        throw e

  /**
    * The files that a write of rows of `schema`, made from the table `ds`, replaces. None when the
    * table has other columns: uni removes given files only from a table that keeps its columns
    */
  def replacedFiles(ds: ParquetDataset, schema: Schema): Option[Seq[String]] = ds
    .declaredSchema
    .filter(s => sameColumns(s.fields, DataFileWriter.parquetSchemaOf(schema).fields))
    .map(_ => ds.files.map(_.path))

  /** Whether `schema`, the columns of a [[ManagedTable]], are those of the table `ds` */
  def hasColumns(ds: ParquetDataset, schema: Schema): Boolean =
    ds.schema.fields.map(f => f.name -> ParquetSource.columnPtypeOf(f)) ==
      schema.fields.map(f => f.name -> f.ptype)

  private def sameColumns(a: Seq[ParquetField], b: Seq[ParquetField]): Boolean =
    a.size == b.size &&
      a.zip(b)
        .forall {
          case (x: ParquetField.Primitive, y: ParquetField.Primitive) =>
            x.name == y.name && x.repetition == y.repetition && x.physicalType == y.physicalType &&
            x.typeLength == y.typeLength && x.logicalType == y.logicalType
          case (x: ParquetField.Group, y: ParquetField.Group) =>
            x.name == y.name && x.repetition == y.repetition && x.logicalType == y.logicalType &&
            sameColumns(x.children, y.children)
          case _ =>
            false
        }

end IcebergRead
