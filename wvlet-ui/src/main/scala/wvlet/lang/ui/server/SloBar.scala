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

import wvlet.uni.dom.RxElement
import wvlet.uni.dom.all.{*, given}
import wvlet.uni.ui.Tooltip

/**
  * A run time drawn against its usual range, shared by every view: a track scaled to a little over
  * twice the median, a shaded band of median ± MAD, a tick at the median, and the run's bar,
  * colored by how far it is from usual. A running bar is striped
  */
object SloBar:
  /** The track spans this many medians */
  val Span: Double = 2.2

  def apply(
      millis: Long,
      baseline: Option[Baseline],
      running: Boolean = false,
      failed: Boolean = false
  ): RxElement =
    val deviation = baseline.map(_.deviation(millis.toDouble)).getOrElse(Deviation.Unknown)
    val max = baseline.map(b => b.median * Span).filter(_ > 0).getOrElse(millis.toDouble.max(1.0))
    def pct(v: Double): String = f"${(v / max * 100).max(0.0).min(100.0)}%.1f%%"
    val tone                   =
      if failed then
        "bad"
      else if running then
        "run"
      else
        deviation.cssName
    val text =
      baseline match
        case Some(b) =>
          s"${Fmt.duration(millis)} · usual ${Fmt.duration(b.median.toLong)} ± ${Fmt.duration(
              b.mad.toLong
            )} over ${b.count} runs · ${deviation.label}" + (
            if b.isUnstable then
              " · run times vary too much to judge"
            else
              ""
          )
        case None =>
          s"${Fmt.duration(millis)} · no earlier runs to compare"
    Tooltip(
      text,
      span(
        cls       -> s"wv-slo wv-slo--${tone}",
        role      -> "img",
        ariaLabel -> text,
        baseline
          .filter(_.count >= Baseline.MinCount)
          .map { b =>
            Seq(
              span(
                cls       -> "wv-slo__band",
                styleAttr -> s"left: ${pct(b.median - b.mad)}; width: ${pct(2 * b.mad)}"
              ),
              span(cls -> "wv-slo__fill", styleAttr   -> s"width: ${pct(millis.toDouble)}"),
              span(cls -> "wv-slo__median", styleAttr -> s"left: ${pct(b.median)}")
            )
          }
          .getOrElse(
            Seq(span(cls -> "wv-slo__fill", styleAttr -> s"width: ${pct(millis.toDouble)}"))
          )
      )
    )

  end apply

end SloBar
