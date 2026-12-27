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
package wvlet.lang.lstore.index

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.api.search.TextAnalyzer

/**
  * What an index of a table covers and how it is built. A segment is a function of its data file
  * and of these settings, which its name tells
  */
trait IndexSettings:
  /** The ids of the columns that a segment is built from */
  def columnIds: IndexedSeq[Int]

  /** What follows the name of the data file in the name of a segment with these settings */
  def suffix: String

/**
  * What a text index covers: the columns by id, and how their texts are cut into terms. Segments of
  * other settings have other names, so a table's settings may change at any time
  */
case class TextIndexSettings private (columnIds: IndexedSeq[Int], analyzer: TextAnalyzer)
    extends IndexSettings:
  lazy val suffix: String =
    val text = s"${analyzer.name}|${columnIds.mkString(",")}"
    f"${IndexFiles.TextKind}-${TextSegment.FormatVersion}-${TextAnalyzer.Version}-${IndexFiles.hash(
        text
      )}%016x"

object TextIndexSettings:
  /** The order of the columns doesn't matter */
  def of(columnIds: Seq[Int], analyzer: TextAnalyzer): TextIndexSettings =
    require(columnIds.nonEmpty, "a text index needs a column")
    TextIndexSettings(columnIds.distinct.sorted.toIndexedSeq, analyzer)

/** What a vector index ranks by; a smaller distance is nearer */
enum VectorMetric(val name: String):
  /** 1 - the cosine of the angle between the vectors */
  case Cosine extends VectorMetric("cosine")

  /** The length of the difference */
  case Euclidean extends VectorMetric("euclidean")

  /** The inner product, negated */
  case InnerProduct extends VectorMetric("inner_product")

object VectorMetric:
  def of(name: String): Option[VectorMetric] = values.find(_.name == name)

/**
  * What a vector index covers: a column of lists of numbers, and the distance that its searches
  * rank by. A search by another distance can't use it
  */
case class VectorIndexSettings(columnId: Int, metric: VectorMetric) extends IndexSettings:
  def columnIds: IndexedSeq[Int] = IndexedSeq(columnId)

  lazy val suffix: String =
    f"${IndexFiles.VectorKind}-${VectorSegment.FormatVersion}-${IndexFiles.hash(
        s"${metric.name}|${columnId}"
      )}%016x"

/**
  * The names of index files: `indexes/<table>/<file>.<kind>-<settings>` for the data file
  * `data/<table>/<file>.parquet`. Readers compute them, so finding one never lists
  * (design/lstore-format.md, Index files)
  */
object IndexFiles:
  val Folder: String   = "indexes/"
  val TextKind: String = "text"

  val VectorKind: String = "vector"

  private val DataFolder    = "data/"
  private val DataExtension = ".parquet"

  /** The index file of a data file; None for a data file whose name writers don't give */
  def pathOf(dataPath: String, settings: IndexSettings): Option[String] =
    Option.when(dataPath.startsWith(DataFolder) && dataPath.endsWith(DataExtension))(
      s"${Folder}${dataPath.substring(
          DataFolder.length,
          dataPath.length - DataExtension.length
        )}.${settings.suffix}"
    )

  /** The data file and the suffix of an index file of any kind; None for another file */
  def parse(indexPath: String): Option[(String, String)] =
    val dot = indexPath.lastIndexOf('.')
    Option.when(indexPath.startsWith(Folder) && dot > indexPath.lastIndexOf('/') + 1)(
      s"${DataFolder}${indexPath.substring(Folder.length, dot)}${DataExtension}" ->
        indexPath.substring(dot + 1)
    )

  /**
    * Whether this build knows every setting that a text segment with `suffix` can have, so that it
    * can tell one that no table declares. False for other kinds and for those of newer builds
    */
  def isKnownText(suffix: String): Boolean =
    suffix.split('-') match
      case Array(TextKind, format, analyzer, _) =>
        format.toIntOption.exists(_ <= TextSegment.FormatVersion) &&
        analyzer.toIntOption.exists(_ <= TextAnalyzer.Version)
      case _ =>
        false

  /** Whether a text segment with `suffix` is one that this build writes and reads */
  def isCurrentText(suffix: String): Boolean = suffix.startsWith(
    s"${TextKind}-${TextSegment.FormatVersion}-${TextAnalyzer.Version}-"
  )

  /** Whether this build knows every setting that a vector segment with `suffix` can have */
  def isKnownVector(suffix: String): Boolean =
    suffix.split('-') match
      case Array(VectorKind, format, _) =>
        format.toIntOption.exists(_ <= VectorSegment.FormatVersion)
      case _ =>
        false

  /** Whether a vector segment with `suffix` is one that this build writes and reads */
  def isCurrentVector(suffix: String): Boolean = suffix.startsWith(
    s"${VectorKind}-${VectorSegment.FormatVersion}-"
  )

  /** 64-bit FNV-1a of the ASCII text */
  private[index] def hash(text: String): Long =
    var h = 0xcbf29ce484222325L
    text.foreach { c =>
      h ^= c & 0xff
      h *= 0x100000001b3L
    }
    h

end IndexFiles

private[index] def corrupted(message: String): WvletLangException = StatusCode
  .CORRUPTED_LOG_RECORD
  .newException(s"Corrupted index file: ${message}")
