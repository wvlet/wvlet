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

import scala.util.control.NonFatal

/** The Iceberg table at `path` as a query read it; no state when there was no table */
private[engine] case class IcebergRead(path: String, state: Option[IcebergState]) extends TableRead

/** What tells one state of an Iceberg table's rows and columns from another */
private[engine] case class IcebergState(
    table: String,
    schemaId: Option[Long],
    snapshotId: Option[Long]
):
  /** Whether both are states of one table with the same columns */
  def hasColumnsOf(other: IcebergState): Boolean =
    table == other.table && schemaId == other.schemaId

private[engine] object IcebergRead:
  // `v3.metadata.json`, `v3.gz.metadata.json`, or `00003-<uuid>.metadata.json`
  private val MetadataFile = """v?(\d+)(?:[.-].*)?\.metadata\.json""".r

  /** The state of the table at the local `path`, from its newest metadata file */
  def stateOf(path: String): Option[IcebergState] =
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
        try
          JSON.parse(SourceIO.readAsString(file)) match
            case m: JSONObject =>
              def long(key: String): Option[Long] = m
                .get(key)
                .collect { case JSONLong(v) =>
                  v
                }
              val uuid = m
                .get("table-uuid")
                .collect { case JSONString(v) =>
                  v
                }
              IcebergState(
                uuid.getOrElse(file),
                long("current-schema-id"),
                long("current-snapshot-id")
              )
            case _ =>
              IcebergState(file, None, None)
        catch
          // Compressed, or deleted since: any later metadata file is another state
          case NonFatal(_) =>
            IcebergState(file, None, None)
      }

  end stateOf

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

  /** Fail unless the table at `path`, shown as `name`, is still as `reads` found it */
  def checkUnchanged(name: String, path: String, reads: Seq[IcebergRead]): Unit =
    if reads.nonEmpty then
      val now = stateOf(path)
      if reads.exists(_.state != now) then
        throw changedMeanwhile(name)

  def changedMeanwhile(name: String): WvletLangException = StatusCode
    .COMMIT_CONFLICT
    .newException(
      s"Another command changed table ${name} after this one read it: run this one again"
    )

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
