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
package wvlet.lang.api.search

/**
  * What BM25 needs to know about all searched rows. Integers that add up, so that scores don't
  * depend on how the rows are split into sources
  *
  * @param rowCount
  *   the number of live rows, also counting those without any text
  * @param totalLength
  *   the number of terms in all searched fields of the live rows
  * @param phraseRowCounts
  *   the number of live rows that have a phrase, whether they match the query or not, by phrase id.
  *   0 for a phrase that isn't scored
  */
case class SearchStatistics(rowCount: Long, totalLength: Long, phraseRowCounts: IndexedSeq[Long]):
  def +(other: SearchStatistics): SearchStatistics = SearchStatistics(
    rowCount + other.rowCount,
    totalLength + other.totalLength,
    phraseRowCounts.zip(other.phraseRowCounts).map(_ + _)
  )

object SearchStatistics:
  /** The statistics of no rows */
  def empty(query: SearchQuery): SearchStatistics = SearchStatistics(
    0,
    0,
    IndexedSeq.fill(query.phrases.size)(0L)
  )

/**
  * Scores rows by BM25. A higher score is a better match, and every matching row's is above 0.
  *
  * A phrase's score grows with its frequency and falls with the row's length. So for any
  * statistics, the score of the highest frequency and the smallest length in a block of rows is a
  * bound for all of them.
  *
  * @param inverseRowFrequency
  *   the weight of a phrase, from the number of all rows and of those that have it
  */
class Bm25(
    statistics: SearchStatistics,
    inverseRowFrequency: (Long, Long) => Double = Bm25.inverseRowFrequency
):
  import Bm25.*

  private val weights: Array[Double] =
    statistics
      .phraseRowCounts
      .map(n => inverseRowFrequency(statistics.rowCount, n) * (K1 + 1))
      .toArray

  private val averageLength: Double =
    statistics.totalLength.toDouble / math.max(statistics.rowCount, 1L)

  /** What a phrase adds to the score of a row, by its frequency (above 0) and the row's length */
  def score(phrase: Int, frequency: Int, length: Int): Double =
    weights(phrase) * frequency / (frequency + K1 * (1 - B + B * length / averageLength))

object Bm25:
  /** How soon more occurrences of a phrase stop adding to the score */
  final val K1 = 1.2

  /** How much a row's length matters, from 0 to 1 */
  final val B = 0.75

  // FTS5 has no `1 +`. Then the weight of a phrase in more than half of the rows is negative
  def inverseRowFrequency(rowCount: Long, phraseRowCount: Long): Double = math.log(
    1 + (rowCount - phraseRowCount + 0.5) / (phraseRowCount + 0.5)
  )
