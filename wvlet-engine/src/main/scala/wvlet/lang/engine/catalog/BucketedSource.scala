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
import wvlet.lang.engine.vector.*

/**
  * A source whose scan parts carry the Iceberg bucket of `column` (of `buckets` buckets) that each
  * holds, so that a task of a distributed stage reads the parts of its buckets
  * ([[TableSource.bucketSplits]]). Two such sources bucketed alike on a join key are joined bucket
  * by bucket without an exchange
  */
final class BucketedSource(val inner: TableSource, val column: String, val buckets: Int)
    extends TableSource:
  def name: String   = inner.name
  def schema: Schema = inner.schema

  def scan(spec: ScanSpec): Iterator[Batch] =
    val s  = splits(spec)
    val it = s.parts.iterator.flatMap(_())
    new Iterator[Batch]:
      private var closed   = false
      def hasNext: Boolean =
        val more = it.hasNext
        if !more && !closed then
          closed = true
          s.close()
        more

      def next(): Batch = it.next()

  override def scanSplits(spec: ScanSpec): Option[ScanSplits] = Some(splits(spec))

  // A table bucketed again since the query was planned would put keys in other tasks
  private def splits(spec: ScanSpec): ScanSplits =
    if !inner.bucketCount(column).contains(buckets) then
      throw StatusCode
        .UNEXPECTED_STATE
        .newException(s"${name} is no longer in ${buckets} buckets of ${column}")
    inner
      .bucketSplits(spec, column)
      .getOrElse {
        throw StatusCode
          .UNEXPECTED_STATE
          .newException(s"${name} is not bucketed by ${column} for a bucketed scan")
      }

  override def canSplit: Boolean                                   = true
  override def supportsFilter: Boolean                             = inner.supportsFilter
  override def canFilterOn(column: String): Boolean                = inner.canFilterOn(column)
  override def supportsRowFilter: Boolean                          = inner.supportsRowFilter
  override def canRowFilterOn(column: String): Boolean             = inner.canRowFilterOn(column)
  override def canCompareRealsOn(column: String): Boolean          = inner.canCompareRealsOn(column)
  override def takesKeyFilters: Boolean                            = inner.takesKeyFilters
  override def takesKeyRanges: Boolean                             = inner.takesKeyRanges
  override def takesStringKeys(column: String): Boolean            = inner.takesStringKeys(column)
  override def supportsKeySetRowGroups: Boolean                    = inner.supportsKeySetRowGroups
  override def columnRange(column: String): Option[(Long, Long)]   = inner.columnRange(column)
  override def realRange(column: String): Option[(Double, Double)] = inner.realRange(column)
  override def estimatedRows: Option[Long]                         = inner.estimatedRows
  override def isInput: Boolean                                    = inner.isInput
  override def scannedRows: Option[Long]                           = inner.scannedRows
  override def estimatedDistinct(column: String): Option[Double]   = inner.estimatedDistinct(column)
  override def valueCounts(column: String): Option[ValueCounts]    = inner.valueCounts(column)
  override def keyRunLength(column: String): Option[Double]        = inner.keyRunLength(column)
  override def uniqueKeys: Seq[Seq[String]]                        = inner.uniqueKeys
  override def noNulls(column: String): Boolean                    = inner.noNulls(column)
  override def bucketCount(column: String): Option[Int]            = inner.bucketCount(column)
  override def bucketSplits(spec: ScanSpec, column: String): Option[ScanSplits] = inner
    .bucketSplits(spec, column)

  override def explainDetail(indent: Int): Option[String] = inner.explainDetail(indent)
  override def key: Any                                   = (inner.key, "bucketed", column, buckets)

  override def descriptor: Option[SourceDescriptor] = inner
    .descriptor
    .map(SourceDescriptor.Bucketed(_, column, buckets))

end BucketedSource
