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

import wvlet.lang.api.search.TextAnalyzer
import wvlet.lang.engine.exec.SpillCompat
import wvlet.lang.engine.exec.TaskRunner
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.vector.Batch
import wvlet.lang.engine.vector.PType
import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.index.IndexFiles
import wvlet.lang.lstore.index.TextIndexSettings
import wvlet.lang.lstore.index.TextSegment
import wvlet.uni.json.JSON

import scala.collection.mutable

/**
  * Text indexes of L-Store tables: a table declares one in its property [[property]], and each of
  * its data files gets a segment ([[TextSegment]]) under `indexes/`. A segment is only an access
  * path: a file without one is scanned (`WvletFormal/LogCatalog/IndexSegments.lean`)
  */
object TextIndexes extends TableIndex:
  type Settings = TextIndexSettings

  val kind: String           = IndexFiles.TextKind
  def allowsSeveral: Boolean = false

  def buildToggle: Optimization = Optimization.LogTextIndexBuild

  def encode(settings: TextIndexSettings): String =
    JSON
      .JSONObject(
        Seq(
          "columns"   -> JSON.JSONArray(settings.columnIds.map(i => JSON.JSONLong(i.toLong))),
          "tokenizer" -> JSON.JSONString(settings.analyzer.name)
        )
      )
      .toJSON

  protected def decode(o: JSON.JSONObject): Option[TextIndexSettings] =
    for
      case JSON.JSONArray(ids) <- o.get("columns")
      case JSON.JSONString(name) <- o.get("tokenizer")
      analyzer <- TextAnalyzer.all.find(_.name == name)
      columns = ids.collect { case JSON.JSONLong(i) =>
        i.toInt
      }
      if columns.nonEmpty && columns.size == ids.size
    yield TextIndexSettings.of(columns, analyzer)

  def describe(settings: TextIndexSettings): Seq[(String, JSON.JSONValue)] = Seq(
    "tokenizer" -> JSON.JSONString(settings.analyzer.name)
  )

  def isKnown(suffix: String): Boolean   = IndexFiles.isKnownText(suffix)
  def isCurrent(suffix: String): Boolean = IndexFiles.isCurrentText(suffix)

  def verify(storage: LogStorage, path: String): Option[SegmentSummary] = TextSegment
    .read(storage, path)
    .map { s =>
      s.verify()
      SegmentSummary(s.settings.suffix, s.rowCount)
    }

  // Rows encoded as one chunk are held in memory with their texts, up to about this many chars
  private val MaxGroupChars = 1L << 27
  // What encoding one chunk may take at most, to choose how many are encoded at a time
  private val GroupBytes = 1L << 29

  protected def columnType: PType = PType.Str

  protected def writeSegment(
      storage: LogStorage,
      path: String,
      settings: TextIndexSettings,
      batches: Iterator[Batch]
  ): Unit =
    val runner   = TaskRunner.default
    val parallel =
      math
        .min(runner.parallelism.toLong, SpillCompat.defaultThresholdBytes / GroupBytes)
        .max(1L)
        .toInt
    val encoded = groups(batches.filter(_.size > 0))
      .grouped(parallel)
      .flatMap { gs =>
        TaskRunner.inParallel(runner, gs.size)(i => encode(gs(i), settings)).iterator.flatten
      }
    TextSegment.write(storage, path, settings)(encoded)

  private def encode(
      batches: Seq[Batch],
      settings: TextIndexSettings
  ): IndexedSeq[TextSegment.EncodedChunk] =
    TextSegment.encode(settings) { add =>
      batches.foreach { b =>
        var row    = 0
        val textOf =
          (field: Int) =>
            val v = b.column(field)
            if v.isNull(row) then
              null
            else
              v.get(row).asInstanceOf[String]
        while row < b.size do
          add(textOf)
          row += 1
      }
    }

  /** The batches in groups for one chunk each */
  private def groups(batches: Iterator[Batch]): Iterator[Seq[Batch]] =
    new Iterator[Seq[Batch]]:
      private val in                  = batches.buffered
      override def hasNext: Boolean   = in.hasNext
      override def next(): Seq[Batch] =
        val out   = mutable.ArrayBuffer.empty[Batch]
        var rows  = 0L
        var chars = 0L
        while in.hasNext && chars < MaxGroupChars &&
          (out.isEmpty || rows + in.head.size <= TextSegment.MaxChunkRows)
        do
          val b = in.next()
          rows += b.size
          b.columns
            .foreach { v =>
              var i = 0
              while i < b.size do
                if !v.isNull(i) then
                  chars += v.get(i).asInstanceOf[String].length
                i += 1
            }
          out += b
        out.toSeq

end TextIndexes
