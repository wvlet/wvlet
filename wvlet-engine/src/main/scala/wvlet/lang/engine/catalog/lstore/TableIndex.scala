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
package wvlet.lang.engine.catalog.lstore

import wvlet.lang.api.StatusCode
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.vector.Batch
import wvlet.lang.engine.vector.PType
import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.index.IndexFiles
import wvlet.lang.lstore.index.IndexSettings
import wvlet.uni.json.JSON

import scala.util.control.NonFatal

/**
  * What a build did for one index of a table
  *
  * @param settings
  *   what describes the index, beside its columns
  * @param built
  *   the files that got a segment, which have `bytes` in all
  */
case class BuiltIndex(
    columns: Seq[String],
    settings: Seq[(String, JSON.JSONValue)],
    built: Int,
    bytes: Long
):
  private[lstore] def description: Seq[(String, JSON.JSONValue)] =
    ("columns" -> JSON.JSONArray(columns.map(JSON.JSONString(_)).toIndexedSeq)) +: settings

  private[lstore] def work: Seq[(String, JSON.JSONValue)] = Seq(
    "files_built" -> JSON.JSONLong(built),
    "bytes_built" -> JSON.JSONLong(bytes)
  )

/**
  * What a build of a table's indexes of one kind did
  *
  * @param files
  *   the table's data files
  */
case class IndexBuild(table: String, files: Int, indexes: Seq[BuiltIndex]):
  /** The segments built */
  def built: Int = indexes.map(_.built).sum

  /**
    * The result of `call create_<kind>_index(...)` and `call build_<kind>_index(...)`. Several
    * indexes are listed under `indexes`
    */
  def toJSON: String =
    val name  = Seq("table" -> JSON.JSONString(table))
    val count = Seq("files" -> JSON.JSONLong(files))
    JSON
      .JSONObject(
        indexes match
          case Seq(i) =>
            name ++ i.description ++ count ++ i.work
          case _ =>
            val each = indexes.map(i => JSON.JSONObject(i.description ++ i.work)).toIndexedSeq
            name ++ count :+ ("indexes" -> JSON.JSONArray(each))
      )
      .toJSON

end IndexBuild

/** What a segment says about itself: the suffix of its settings, and the rows it covers */
case class SegmentSummary(suffix: String, rows: Long)

/**
  * A kind of index that L-Store tables can have. A table declares its indexes of a kind in a
  * property, and each of its data files gets a segment per index under `indexes/`. A segment is
  * only an access path: the log doesn't name it, and a file without one is scanned
  * (`WvletFormal/LogCatalog/IndexSegments.lean`). [[LogWarehouse]] declares and builds indexes,
  * [[CatalogOrphans]] deletes their segments, and [[LogCatalogCheck]] checks them, the same way for
  * every kind
  */
trait TableIndex:
  type Settings <: IndexSettings

  /** The name in segment names, in the property, and in the calls */
  def kind: String

  /** What builds this index for the files that a write adds */
  def buildToggle: Optimization

  /** Whether a table can have more than one index of this kind */
  def allowsSeveral: Boolean

  /**
    * The table property that declares the indexes of this kind, as JSON: an object, or an array of
    * them for several
    */
  final def property: String = s"index.${kind}"

  /** The value of [[property]] that declares `settings` alone */
  def encode(settings: Settings): String

  /** What [[encode]] wrote; None for settings that this build doesn't know */
  protected def decode(o: JSON.JSONObject): Option[Settings]

  /** What describes the settings to users, beside the columns */
  def describe(settings: Settings): Seq[(String, JSON.JSONValue)]

  /**
    * Writes the segment of data file `file`, whose bytes are at `location` (an absolute path), and
    * returns its size. The columns are read by id, whatever the table's columns are now, so that
    * the segment of a file depends only on the file and `settings`
    */
  final def build(storage: LogStorage, file: DataFile, location: String, settings: Settings): Long =
    val path = IndexFiles
      .pathOf(file.path, settings)
      .getOrElse(
        throw StatusCode.NOT_IMPLEMENTED.newException(s"${file.path} can't have a ${kind} index")
      )
    val columns = settings.columnIds.map(id => LogColumn(id, s"c${id}", columnType.name))
    val source  = LogTableFiles.part(
      s"${kind}_index",
      location.stripSuffix(file.path),
      file.copy(path = location),
      older = true,
      columns
    )
    var rows    = 0L
    val counted = source
      .scan(ScanSpec(columns = Some(columns.map(_.name))))
      .map { b =>
        rows += b.size
        b
      }
    def checkRows(): Iterator[Batch] =
      if rows != file.rows then
        throw StatusCode
          .CORRUPTED_DATA_FILE
          .newException(s"${file.path} has ${rows} rows, but its entry records ${file.rows}")
      Iterator.empty
    // Checked at the end of the batches, before the segment is complete, so that a wrong one never
    // exists
    writeSegment(storage, path, settings, counted ++ checkRows())
    storage.info(path).map(_.size).getOrElse(0L)

  end build

  /** The type that the columns of an index are read as */
  protected def columnType: PType

  /**
    * Writes a segment of the rows in `batches`, which have the columns of `settings` in order. It
    * must have read all of them before it completes the segment, since their end fails for a
    * damaged file
    */
  protected def writeSegment(
      storage: LogStorage,
      path: String,
      settings: Settings,
      batches: Iterator[Batch]
  ): Unit

  /**
    * Whether this build knows every setting that a segment with `suffix` can have, so that it can
    * tell one that no table declares. False for other kinds and for those of newer builds
    */
  def isKnown(suffix: String): Boolean

  /** Whether a segment with `suffix` is one that this build writes and reads */
  def isCurrent(suffix: String): Boolean

  /** Reads all of a segment, and fails if it is damaged; None when it is gone */
  def verify(storage: LogStorage, path: String): Option[SegmentSummary]

  // The entries of a declaration, None for one that this build can't read at all
  private def entries(properties: Map[String, String]): Option[Seq[JSON.JSONValue]] =
    properties.get(property).filter(_.nonEmpty) match
      case None =>
        Some(Nil)
      case Some(text) =>
        try
          JSON.parse(text) match
            case o: JSON.JSONObject =>
              Some(Seq(o))
            case JSON.JSONArray(values) if allowsSeveral =>
              Some(values)
            case _ =>
              None
        catch
          case NonFatal(_) =>
            None

  private def read(entry: JSON.JSONValue): Option[Settings] =
    entry match
      case o: JSON.JSONObject =>
        decode(o)
      case _ =>
        None

  private def write(entries: Seq[String]): String =
    entries match
      case Seq(one) =>
        one
      case Nil =>
        ""
      case several =>
        several.mkString("[", ",", "]")

  /**
    * The indexes that a table's properties declare, without those that this build doesn't know,
    * which it neither reads nor builds
    */
  final def declared(properties: Map[String, String]): Seq[Settings] =
    entries(properties).getOrElse(Nil).flatMap(read).distinct

  /** Whether the properties declare an index that this build doesn't know, such as a newer one's */
  final def isUnknown(properties: Map[String, String]): Boolean =
    !entries(properties).exists(_.forall(read(_).isDefined))

  /** The declared indexes of a table that have one of their columns still in the table */
  final def of(properties: Map[String, String], columns: Seq[(Int, ColumnRow)]): Seq[Settings] =
    declared(properties).filter(s => columns.exists(c => s.columnIds.contains(c._1)))

  /**
    * The value of [[property]] that also declares `settings`, or that alone if a table can have
    * only one index of this kind. Entries that this build doesn't know stay as they are
    */
  final def declare(properties: Map[String, String], settings: Settings): String =
    if allowsSeveral then
      write(entries(properties).getOrElse(Nil).map(_.toJSON) :+ encode(settings))
    else
      encode(settings)

  /** The value of [[property]] that declares all of `settings` and nothing else */
  final def declareOnly(settings: Seq[Settings]): String = write(settings.distinct.map(encode))

  /** The value of [[property]] without the known indexes that `gone` picks */
  final def undeclare(properties: Map[String, String])(gone: Settings => Boolean): String = write(
    entries(properties).getOrElse(Nil).filterNot(read(_).exists(gone)).map(_.toJSON)
  )

end TableIndex

object TableIndex:
  /** Every kind that this build knows */
  val all: Seq[TableIndex] = Seq(TextIndexes, VectorIndexes)
