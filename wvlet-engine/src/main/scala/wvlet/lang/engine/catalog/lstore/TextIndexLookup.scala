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
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.index.TextIndexSettings
import wvlet.lang.lstore.index.TextSegment

/** Finds the text segments of a table's files */
object TextIndexLookup extends SegmentLookup[TextSegment, TextIndexSettings]:
  protected def open(
      storage: LogStorage,
      path: String,
      settings: TextIndexSettings
  ): Option[TextSegment] = TextSegment.open(storage, path, settings)

  protected def rowCount(s: TextSegment): Long      = s.rowCount
  protected def retainedBytes(s: TextSegment): Long = s.retainedBytes

  /**
    * The files of the L-Store table `source` for a search in `columns`, in the order of its rows,
    * and the field of each column in their segments. None when it has no index of these columns
    * with this tokenizer, or no file has a segment
    */
  def filesOf(
      source: TableSource,
      columns: Seq[String],
      analyzer: TextAnalyzer
  ): Option[(IndexedSeq[TableFiles[TextSegment]], IndexedSeq[Int])] =
    var fields = IndexedSeq.empty[Int]
    filesOf(source) { (properties, table) =>
      TextIndexes
        .declared(properties)
        .filter(_.analyzer == analyzer)
        .filter { settings =>
          fields =
            columns
              .map(c => table.find(_.name == c).fold(-1)(t => settings.columnIds.indexOf(t.id)))
              .toIndexedSeq
          !fields.contains(-1)
        }
    }.map((_, fields))

end TextIndexLookup
