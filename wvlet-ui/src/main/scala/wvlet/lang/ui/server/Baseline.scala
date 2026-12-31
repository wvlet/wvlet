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
package wvlet.lang.ui.server

import scala.util.matching.Regex

/** How far a value is from its usual range */
enum Deviation(val cssName: String, val label: String):
  /** Within one MAD of the median, or faster than usual */
  case Usual extends Deviation("ok", "usual")

  /** 1 to 3 MADs slower than the median */
  case Slow extends Deviation("warn", "slower than usual")

  /** More than 3 MADs slower than the median */
  case Anomalous extends Deviation("bad", "far slower than usual")

  /** Too few earlier values to say */
  case Unknown extends Deviation("unknown", "no history yet")

/**
  * The usual range of a recurring value (run times of one query signature or one flow): its median
  * and median absolute deviation (MAD). Median and MAD resist outliers, so one bad run does not
  * widen the band, as the query-signature SLOs of
  * [[https://arxiv.org/abs/2205.08664 "Journey of Migrating Millions of Queries on The Cloud"]] do
  *
  * @param mad
  *   The MAD, raised to at least 5% of the median so that a perfectly steady history still has a
  *   band to compare against
  */
case class Baseline(median: Double, mad: Double, count: Int):
  /** How many MADs `value` is above the median (negative when faster) */
  def distance(value: Double): Double =
    if mad <= 0 then
      0.0
    else
      (value - median) / mad

  /** The deviation of `value`; values faster than usual count as usual */
  def deviation(value: Double): Deviation =
    if !isUsable then
      Deviation.Unknown
    else
      val d = distance(value)
      if d > 3 then
        Deviation.Anomalous
      else if d > 1 then
        Deviation.Slow
      else
        Deviation.Usual

  /** Whether a run time is so far above the usual ones that a person should look */
  def isFarOver(millis: Double): Boolean =
    deviation(millis) == Deviation.Anomalous && millis - median >= ClusterFinding.MinExtraMillis

  /** Whether there are enough earlier values to compare against */
  def isUsable: Boolean = count >= Baseline.MinCount

  /** MAD over median: above 1 the history is too spread out to call a value unusual */
  def isUnstable: Boolean = median > 0 && mad / median > 1

end Baseline

object Baseline:
  /** Fewer earlier values than this give no baseline worth comparing against */
  val MinCount: Int = 3

  /** The median of `xs`, or 0 when empty */
  def median(xs: Seq[Double]): Double =
    if xs.isEmpty then
      0.0
    else
      val s = xs.sorted
      val n = s.size
      if n % 2 == 1 then
        s(n / 2)
      else
        (s(n / 2 - 1) + s(n / 2)) / 2

  /** The baseline of `values`, or None when there are none */
  def of(values: Seq[Double]): Option[Baseline] =
    if values.isEmpty then
      None
    else
      val m   = median(values)
      val mad = median(values.map(v => math.abs(v - m)))
      Some(Baseline(m, mad.max(m * 0.05), values.size))

end Baseline

/**
  * Plan signatures: recurring queries that differ only in literals share one signature, so a
  * thousand runs of an agent's lookup read as one line. Until the server reports signatures from
  * the resolved plan, the UI derives them from the query text
  */
object Signature:
  private val number = """\b\d+(?:\.\d+)?\b""".r
  private val space  = """\s+""".r

  // Strings (group 1), comments (group 2), and quoted names or texts, which are kept. The server cuts
  // long texts, maybe inside of one of these, which then ends with the text
  private val token =
    List(
      """('(?:[^']|'')*(?:'|$))""",
      """(--[^\n]*)""",
      "\"{3}[\\s\\S]*?(?:\"{3}|$)",
      """"(?:[^"\\]|\\.)*(?:"|$)""",
      """`[^`]*(?:`|$)"""
    ).mkString("|").r

  /** The signature of a query text: comments dropped, literals as `?`, whitespace collapsed */
  def of(query: String): String =
    // In one pass, since a quote in a comment opens no string, nor does a `--` in one a comment
    val noStrings = token.replaceAllIn(
      query,
      m =>
        if m.group(1) != null then
          "?"
        else if m.group(2) != null then
          ""
        else
          Regex.quoteReplacement(m.matched)
    )
    val noNumbers = number.replaceAllIn(noStrings, "?")
    space.replaceAllIn(noNumbers, " ").trim

end Signature
