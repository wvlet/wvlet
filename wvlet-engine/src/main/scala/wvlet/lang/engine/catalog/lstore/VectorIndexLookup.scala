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

import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.index.VectorIndexSettings
import wvlet.lang.lstore.index.VectorMetric
import wvlet.lang.lstore.index.VectorSegment

/** Finds the vector segments of a table's files */
object VectorIndexLookup extends SegmentLookup[VectorSegment, VectorIndexSettings]:
  protected def open(
      storage: LogStorage,
      path: String,
      settings: VectorIndexSettings
  ): Option[VectorSegment] = VectorSegment.open(storage, path, settings)

  protected def rowCount(s: VectorSegment): Long      = s.rowCount
  protected def retainedBytes(s: VectorSegment): Long = s.retainedBytes

  /**
    * The files of the L-Store table `source` for a search in `column`, in the order of its rows.
    * None when it has no index of the column by this metric, or no file has a segment
    */
  def filesOf(
      source: TableSource,
      column: String,
      metric: VectorMetric
  ): Option[IndexedSeq[TableFiles[VectorSegment]]] =
    filesOf(source)(settingsOf(_, _, column, metric))

  /** Whether `source` is an L-Store table that declares an index of the column by this metric */
  def isDeclared(source: TableSource, column: String, metric: VectorMetric): Boolean =
    source match
      case t: LogTable if !t.isInstanceOf[LogPart] =>
        settingsOf(t.properties, t.columns, column, metric).isDefined
      case t: DeletedLogTable =>
        settingsOf(t.properties, t.columns, column, metric).isDefined
      case _ =>
        false

  private def settingsOf(
      properties: Map[String, String],
      columns: Seq[LogColumn],
      column: String,
      metric: VectorMetric
  ): Option[VectorIndexSettings] = VectorIndexes
    .declared(properties)
    .find(s => s.metric == metric && columns.exists(c => c.name == column && c.id == s.columnId))

end VectorIndexLookup
