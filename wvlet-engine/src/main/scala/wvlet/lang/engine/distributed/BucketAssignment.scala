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

import scala.collection.mutable.ArrayBuffer

/**
  * The coordinator's map from the (bucket, producer task) streams of a consumer stage's hashed
  * inputs to the consumer tasks that read them (`design/distributed.md`, Re-planning; the Lean
  * model is `formal/WvletFormal/Exchange/Replan.lean`). `assign(b)(p)` is the consumer of bucket
  * `b` from producer task `p`.
  *
  * A stream is *read* once a consumer task that reads it is leased. A bucket none of whose streams
  * was read may move to another consumer, or be split by moving some of its streams; the whole
  * assignment may change while nothing was read. Each method returns whether it was accepted.
  *
  * `splitInput` is the producer stage whose streams the assignment maps one by one (a join's probe
  * side, [[Replanner.splitInput]]); every other hashed input is read by bucket, by every consumer
  * of some stream of the bucket. Without one, each bucket has one stream.
  */
final class BucketAssignment(init: IndexedSeq[IndexedSeq[Int]], val splitInput: Option[Int] = None):
  private val current                          = ArrayBuffer.from(init)
  private val readLog                          = ArrayBuffer.empty[(Int, Int, Int)]
  private def streams(b: Int): IndexedSeq[Int] = current.lift(b).getOrElse(IndexedSeq.empty)

  def assign: IndexedSeq[IndexedSeq[Int]] = synchronized(current.toIndexedSeq)

  /** Every read, as (bucket, producer task, consumer), in order */
  def reads: Seq[(Int, Int, Int)] = synchronized(readLog.toSeq)

  def consumer(b: Int, p: Int): Int = synchronized {
    val s = streams(b)
    require(p < s.size, s"No stream (${b}, ${p}) in an assignment of ${current.size} buckets")
    s(p)
  }

  private def started(b: Int): Boolean = readLog.exists(_._1 == b)

  /** The consumer of stream (b, p) reads it */
  def read(b: Int, p: Int): Boolean = synchronized {
    val ok = b < current.size && p < streams(b).size
    if ok then
      readLog += ((b, p, streams(b)(p)))
    ok
  }

  /** Every stream of bucket `b` to consumer `c` */
  def move(b: Int, c: Int): Boolean = synchronized {
    val ok = b < current.size && !started(b)
    if ok then
      current(b) = IndexedSeq.fill(streams(b).size)(c)
    ok
  }

  /** Stream (b, p) to consumer `c`: splits bucket `b` when its other streams stay */
  def split(b: Int, p: Int, c: Int): Boolean = synchronized {
    val ok = b < current.size && p < streams(b).size && !started(b)
    if ok then
      current(b) = streams(b).updated(p, c)
    ok
  }

  /** A new assignment of the same shape, while nothing was read */
  def replan(next: IndexedSeq[IndexedSeq[Int]]): Boolean = synchronized {
    val ok = readLog.isEmpty && next.map(_.size) == current.map(_.size).toIndexedSeq
    if ok then
      current.clear()
      current ++= next
    ok
  }

  /** The consumers that read some stream of bucket `b`, which each read the copied sides whole */
  def readersOf(b: Int): Set[Int] = synchronized(streams(b).toSet)

  /** The number of consumer tasks: one more than the largest consumer */
  def tasks: Int = synchronized(current.iterator.flatMap(_.iterator).maxOption.getOrElse(0) + 1)

end BucketAssignment

object BucketAssignment:
  /** Bucket b from every one of `producers` producer tasks to consumer b % tasks */
  def byModulo(buckets: Int, producers: Int, tasks: Int): IndexedSeq[IndexedSeq[Int]] =
    IndexedSeq.tabulate(buckets)(b => IndexedSeq.fill(producers)(b % tasks))

  /**
    * An assignment from measured bytes: `bytes(b)(p)` is bucket b's bytes from producer task p.
    * Buckets are packed in order into consumer tasks of about `total / maxTasks` bytes (at least
    * `minTaskBytes`), so small buckets coalesce; with `split`, a bucket larger than
    * `total / splitTasks` bytes is split by producer task into consumers of about that size each,
    * as each of them reads the other join side of the bucket again. The result depends only on
    * `bytes`
    */
  def fromBytes(
      bytes: IndexedSeq[IndexedSeq[Long]],
      maxTasks: Int,
      minTaskBytes: Long,
      split: Boolean,
      splitTasks: Int
  ): IndexedSeq[IndexedSeq[Int]] =
    val total           = bytes.iterator.flatMap(_.iterator).sum
    def perTask(n: Int) = math.max(math.max(minTaskBytes, 1L), (total + n - 1) / math.max(n, 1))
    val target          = perTask(maxTasks)
    val splitTarget     = perTask(splitTasks)
    var task            = 0
    var size            = 0L
    bytes.map { streams =>
      val b = streams.sum
      if split && b > splitTarget && streams.size > 1 then
        if size > 0 then
          task += 1
          size = 0
        val out = streams.map { s =>
          if size > 0 && size + s > splitTarget then
            task += 1
            size = 0
          size += s
          task
        }
        task += 1
        size = 0
        out
      else
        if size > 0 && size + b > target then
          task += 1
          size = 0
        size += b
        IndexedSeq.fill(streams.size)(task)
    }

  end fromBytes

end BucketAssignment
