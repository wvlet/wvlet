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
package wvlet.lang.engine.distributed

import wvlet.lang.engine.exec.AggSpillRouter
import wvlet.lang.engine.exec.GroupTable
import wvlet.lang.engine.vector.*

/**
  * How a producer task splits its rows into the virtual buckets of an exchange. The bucket count is
  * fixed when the producer stage is planned; which consumer reads which bucket is decided later
  */
sealed trait ExchangePartitioning:
  /** The number of buckets, B */
  def buckets: Int

  /** A new router of `schema`'s rows, for one producer task */
  def router(schema: Schema): ExchangeRouter

/** Splits batches of one producer task into buckets */
trait ExchangeRouter:
  /** The row positions of `b` in each bucket, in row order (null or empty for none) */
  def route(b: Batch): Array[Array[Int]]

object ExchangePartitioning:
  /**
    * Rows by the hash of `keys` (column positions), B a power of two. The bucket is the top bits of
    * the key hash reseeded by [[Seed]], so the consumers' own hash partitions, which take the top
    * bits of the plain hash, still spread a bucket's rows
    */
  final case class Hash(keys: IndexedSeq[Int], buckets: Int) extends ExchangePartitioning:
    require(
      buckets > 0 && Integer.bitCount(buckets) == 1,
      s"Hash buckets must be a power of two: ${buckets}"
    )

    require(keys.nonEmpty, "Hash partitioning needs a key")

    def router(schema: Schema): ExchangeRouter =
      val hasher = GroupTable(keys.map(schema(_).ptype))
      b =>
        val n = b.size
        if buckets == 1 then
          Array(allRows(n))
        else
          val h = hasher.keyHashes(keys.map(b.column).toArray, n)
          AggSpillRouter.reseed(h, n, Seed)
          GroupTable.partitionRows(h, n, buckets)

  /** Every row to one bucket, read by every consumer (a broadcast join's build side) */
  case object Broadcast extends ExchangePartitioning:
    def buckets: Int                           = 1
    def router(schema: Schema): ExchangeRouter = b => Array(allRows(b.size))

  /** Every row to one bucket, read by one consumer (a final sort, limit, or result) */
  case object Gather extends ExchangePartitioning:
    def buckets: Int                           = 1
    def router(schema: Schema): ExchangeRouter = b => Array(allRows(b.size))

  /** The seed that bucket hashes are reseeded with ([[Hash]]) */
  final val Seed = 0x5eed_e8c4

  private def allRows(n: Int): Array[Int] =
    val all = new Array[Int](n)
    var i   = 0
    while i < n do
      all(i) = i
      i += 1
    all

end ExchangePartitioning
