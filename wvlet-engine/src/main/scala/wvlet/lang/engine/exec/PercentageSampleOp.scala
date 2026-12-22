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
package wvlet.lang.engine.exec

import wvlet.lang.engine.vector.*

/**
  * Where a copy of a pipeline's operators runs: a part of one of its scans, or a range of one of
  * its tails. A [[PercentageSampleOp]] draws from a stream of its own for each
  */
private[engine] object PipelineStream:
  private val ambient =
    new ThreadLocal[java.lang.Long]:
      override def initialValue(): java.lang.Long = Whole

  /** Part `k` of scan `segment`. Part 0 of the first scan is also a whole input read in one run */
  def part(segment: Int, k: Int): Long =
    if segment == 0 && k == 0 then
      Whole
    else
      DrawStream.mix(DrawStream.mix(segment + 1L) + k + 1L)

  /** The run of tail `tail` from build row (or spilled partition) `from` */
  def tail(tail: Int, from: Int, spill: Boolean): Long =
    val kind =
      if spill then
        -2L
      else
        -1L
    DrawStream.mix(DrawStream.mix(DrawStream.mix(kind) + tail) + from)

  /** The stream of a whole input read in one run */
  val Whole: Long = 0L

  /** The stream of the operators made on this thread */
  def current: Long = ambient.get().longValue

  /** Run `body`, which makes a copy of the operators, for `stream` */
  def withCurrent[A](stream: Long)(body: => A): A =
    val prev = ambient.get()
    ambient.set(stream)
    try body
    finally ambient.set(prev)

  /** Run `body` for the `i`-th of several copies of the operators in the current stream */
  def nested[A](i: Int)(body: => A): A =
    withCurrent(DrawStream.mix(current + DrawStream.mix(i + 1L)))(body)

end PipelineStream

/** Uniform random numbers (SplitMix64), the same on every platform */
private[engine] class DrawStream(seed: Long):
  private var state = seed

  /** A uniform value of [0, 2^53) */
  def next53(): Long =
    state += DrawStream.Gamma
    DrawStream.mix(state) >>> 11

private[engine] object DrawStream:
  private val Gamma = 0x9e3779b97f4a7c15L

  /** SplitMix64's finalizer */
  def mix(x: Long): Long =
    val a = (x ^ (x >>> 30)) * 0xbf58476d1ce4e5b9L
    val b = (a ^ (a >>> 27)) * 0x94d049bb133111ebL
    b ^ (b >>> 31)

  /** A stream for `seed` in `stream` */
  def apply(seed: Long, stream: Long): DrawStream = new DrawStream(mix(mix(seed + Gamma) + stream))

/**
  * Each row of `child` with a probability of `percentage` percent, in input order. Copies in the
  * parts of a pipeline draw from separate streams ([[PipelineStream]]), so the rows depend on
  * `seed`, the parts, and the rows of each part, and not on how threads interleave
  */
class PercentageSampleOp(val child: Operator, val percentage: Double, val seed: Long)
    extends Operator:
  def schema: Schema                   = child.schema
  override def children: Seq[Operator] = Seq(child)
  override protected def details       = s"(${percentage}%)${Operator.eagerTag(lateGather)}"

  /** Whether the output columns are deferred instead of gathered (`late_gather`) */
  var lateGather: Boolean = true

  /** The same sample over another input */
  def withChild(c: Operator): PercentageSampleOp =
    val s = PercentageSampleOp(c, percentage, seed)
    s.lateGather = lateGather
    s

  private val draws = DrawStream(seed, PipelineStream.current)
  // A row is kept when its draw of [0, 2^53) is below this
  private val below = (percentage / 100.0 * (1L << 53).toDouble).toLong

  protected def nextBatch(): Batch =
    var out: Batch = null
    var b          = child.next()
    while b != null && out == null do
      val n    = b.size
      val idx  = new Array[Int](n)
      var kept = 0
      var i    = 0
      while i < n do
        // Written always and counted when kept: no branch to mispredict
        idx(kept) = i
        if draws.next53() < below then
          kept += 1
        i += 1
      if kept == n then
        out = b
      else if kept > 0 then
        val at = java.util.Arrays.copyOf(idx, kept)
        out =
          if lateGather then
            b.take(at, kept)
          else
            b.gather(at, kept)
      if out == null then
        b = child.next()
    out

end PercentageSampleOp
