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

/**
  * A query vector, prepared for the chunks of its dimension: rotated, and for the cosine metric of
  * unit length. Scores estimate how near a vector is; a higher one is nearer
  */
class VectorQuery private (val metric: VectorMetric, private[index] val rotated: Array[Double]):
  def dimension: Int = rotated.length

object VectorQuery:
  /**
    * None when no vector is nearer to `query` than another, or it can't be compared in floats: an
    * empty one, one with a number that isn't finite or is out of range, or a zero vector for cosine
    */
  def of(query: Array[Double], metric: VectorMetric): Option[VectorQuery] = VectorValues
    .prepared(query, metric)
    .map(VectorQuery(metric, _))

private[index] object VectorValues:
  // Squares and sums of numbers in this range stay finite and exact enough in floats
  private final val MaxMagnitude = 1e15

  /** `v` rotated, and for cosine scaled to unit length; None when an index can't rank it */
  def prepared(v: Array[Double], metric: VectorMetric): Option[Array[Double]] = Option
    .when(v.nonEmpty && v.length <= VectorSegment.MaxDimension)(v.clone())
    .filter(out => scaleToRank(out, metric))
    .map { out =>
      rotationOf(out.length).rotate(out)
      out
    }

  /** Whether `v` can be ranked; scales it to unit length for cosine */
  private def scaleToRank(v: Array[Double], metric: VectorMetric): Boolean =
    var max    = 0.0
    var finite = true
    var i      = 0
    while i < v.length do
      val x = math.abs(v(i))
      if !(x <= Double.MaxValue) then
        finite = false
      else if x > max then
        max = x
      i += 1
    if !finite then
      false
    else if metric != VectorMetric.Cosine then
      max <= MaxMagnitude
    else if max == 0 then
      false
    else
      // By the largest number first, so that no square overflows or vanishes
      var sum = 0.0
      i = 0
      while i < v.length do
        val x = v(i) / max
        v(i) = x
        sum += x * x
        i += 1
      val norm = math.sqrt(sum)
      i = 0
      while i < v.length do
        v(i) /= norm
        i += 1
      true

  end scaleToRank

  /** Whether a vector is NaN away from every query by cosine: it ranks after all others */
  def ranksLast(v: Array[Double], metric: VectorMetric): Boolean =
    metric == VectorMetric.Cosine && v.nonEmpty && !scaleToRank(v.clone(), metric)

  // The rotation of the last dimension asked for: a table's vectors have one
  @volatile
  private var lastRotation: (Int, VectorRotation) = null

  def rotationOf(dimension: Int): VectorRotation =
    val last = lastRotation
    if last != null && last._1 == dimension then
      last._2
    else
      val r = VectorRotation(dimension)
      lastRotation = (dimension, r)
      r

end VectorValues
