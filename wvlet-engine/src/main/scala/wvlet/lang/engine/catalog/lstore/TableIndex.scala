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

import wvlet.lang.engine.plan.Optimization
import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.index.IndexSettings
import wvlet.uni.json.JSON

import scala.util.control.NonFatal

/**
  * What a build of a table's index did
  *
  * @param settings
  *   what describes the index, beside its columns
  * @param files
  *   the table's data files
  * @param built
  *   the files that got a segment, which has `bytes` in all
  */
case class IndexBuild(
    table: String,
    columns: Seq[String],
    settings: Seq[(String, JSON.JSONValue)],
    files: Int,
    built: Int,
    bytes: Long
):
  /** The result of `call create_<kind>_index(...)` and `call build_<kind>_index(...)` */
  def toJSON: String =
    JSON
      .JSONObject(
        Seq(
          "table"   -> JSON.JSONString(table),
          "columns" -> JSON.JSONArray(columns.map(JSON.JSONString(_)).toIndexedSeq)
        ) ++ settings ++
          Seq(
            "files"       -> JSON.JSONLong(files),
            "files_built" -> JSON.JSONLong(built),
            "bytes_built" -> JSON.JSONLong(bytes)
          )
      )
      .toJSON

/** What a segment says about itself: the suffix of its settings, and the rows it covers */
case class SegmentSummary(suffix: String, rows: Long)

/**
  * A kind of index that L-Store tables can have. A table declares one in a property, and each of
  * its data files gets a segment under `indexes/`. A segment is only an access path: the log
  * doesn't name it, and a file without one is scanned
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

  /** The table property that declares an index of this kind, as JSON */
  final def property: String = s"index.${kind}"

  /** The value of [[property]] that declares `settings` */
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
  def build(storage: LogStorage, file: DataFile, location: String, settings: Settings): Long

  /**
    * Whether this build knows every setting that a segment with `suffix` can have, so that it can
    * tell one that no table declares. False for other kinds and for those of newer builds
    */
  def isKnown(suffix: String): Boolean

  /** Whether a segment with `suffix` is one that this build writes and reads */
  def isCurrent(suffix: String): Boolean

  /** Reads all of a segment, and fails if it is damaged; None when it is gone */
  def verify(storage: LogStorage, path: String): Option[SegmentSummary]

  /**
    * The index that a table's properties declare. None without one, and for one that this build
    * doesn't know, which it neither reads nor builds
    */
  final def declared(properties: Map[String, String]): Option[Settings] = properties
    .get(property)
    .filter(_.nonEmpty)
    .flatMap { text =>
      try
        JSON.parse(text) match
          case o: JSON.JSONObject =>
            decode(o)
          case _ =>
            None
      catch
        case NonFatal(_) =>
          None
    }

  /** Whether the properties declare an index that this build doesn't know, such as a newer one's */
  final def isUnknown(properties: Map[String, String]): Boolean =
    properties.get(property).exists(_.nonEmpty) && declared(properties).isEmpty

  /** The declared index of a table, if one of its columns is still in the table */
  final def of(properties: Map[String, String], columns: Seq[(Int, ColumnRow)]): Option[Settings] =
    declared(properties).filter(s => columns.exists(c => s.columnIds.contains(c._1)))

end TableIndex

object TableIndex:
  /** Every kind that this build knows */
  val all: Seq[TableIndex] = Seq(TextIndexes, VectorIndexes)
