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

import wvlet.lang.engine.exec.TaskRunner
import wvlet.lang.engine.vector.ValueOps
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.vector.Batch
import wvlet.lang.engine.vector.FlatDoubles
import wvlet.lang.engine.vector.PType
import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.index.IndexFiles
import wvlet.lang.lstore.index.VectorChunkBuilder
import wvlet.lang.lstore.index.VectorIndexSettings
import wvlet.lang.lstore.index.VectorMetric
import wvlet.lang.lstore.index.VectorSegment
import wvlet.uni.json.JSON

/**
  * Vector indexes of L-Store tables, for nearest-neighbor searches by one metric over a column of
  * lists of numbers. Each data file gets a [[VectorSegment]]
  */
object VectorIndexes extends TableIndex:
  type Settings = VectorIndexSettings

  val kind: String           = IndexFiles.VectorKind
  def allowsSeveral: Boolean = true

  def buildToggle: Optimization = Optimization.LogVectorIndexBuild

  def encode(settings: VectorIndexSettings): String =
    JSON
      .JSONObject(
        Seq(
          "columns" -> JSON.JSONArray(IndexedSeq(JSON.JSONLong(settings.columnId.toLong))),
          "metric"  -> JSON.JSONString(settings.metric.name)
        )
      )
      .toJSON

  protected def decode(o: JSON.JSONObject): Option[VectorIndexSettings] =
    for
      case JSON.JSONArray(Seq(JSON.JSONLong(id))) <- o.get("columns")
      case JSON.JSONString(name) <- o.get("metric")
      metric <- VectorMetric.of(name)
    yield VectorIndexSettings(id.toInt, metric)

  def describe(settings: VectorIndexSettings): Seq[(String, JSON.JSONValue)] = Seq(
    "metric" -> JSON.JSONString(settings.metric.name)
  )

  def isKnown(suffix: String): Boolean   = IndexFiles.isKnownVector(suffix)
  def isCurrent(suffix: String): Boolean = IndexFiles.isCurrentVector(suffix)

  def verify(storage: LogStorage, path: String): Option[SegmentSummary] = VectorSegment
    .read(storage, path)
    .map { s =>
      s.verify()
      SegmentSummary(s.settings.suffix, s.rowCount)
    }

  protected def columnType: PType = PType.ListT(PType.Float64)

  protected def writeSegment(
      storage: LogStorage,
      path: String,
      settings: VectorIndexSettings,
      batches: Iterator[Batch]
  ): Unit =
    val runner  = TaskRunner.default
    val builder = VectorChunkBuilder(settings, (n, f) => TaskRunner.inParallel(runner, n)(f): Unit)
    val chunks  = batches.flatMap(b => builder.add(b.size, vectorsOf(b)))
    VectorSegment.write(storage, path, settings)(chunks ++ builder.finish().iterator)

  // The vectors of a batch as the builder takes them, to be read from several threads
  private def vectorsOf(b: Batch): Int => Array[Double] =
    val column = b.column(0)
    val values =
      Array.tabulate[Any](b.size)(i =>
        if column.isNull(i) then
          null
        else
          column.get(i)
      )
    i =>
      values(i) match
        case null =>
          null
        case v: FlatDoubles =>
          v.toArray
        case v: Seq[?] =>
          if v.contains(null) then
            Array.emptyDoubleArray
          else
            v.iterator.map(ValueOps.toDouble).toArray

end VectorIndexes
