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
import wvlet.uni.rx.Rx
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
    val tone =
      if failed then
        "bad"
      else if running then
        "run"
      else
        baseline.map(_.deviation(millis.toDouble)).getOrElse(Deviation.Unknown).cssName
    bar(Rx.const(millis), baseline, Rx.const(tone))

  /**
    * The bar of something still running. Only its width and text follow `millis`: the elements stay
    * mounted, so an open tooltip survives. With `tint`, the bar turns amber or red once it is past
    * its usual band
    */
  def live(millis: Rx[Long], baseline: Option[Baseline], tint: Boolean = false): RxElement = bar(
    millis,
    baseline,
    if tint then
      millis.map(ms => s"run${lateTone(ms, baseline)}")
    else
      Rx.const("run")
  )

  /** The extra style of a running bar that is already past its usual band */
  def lateTone(millis: Long, baseline: Option[Baseline]): String =
    baseline.map(_.deviation(millis.toDouble)) match
      case Some(d @ (Deviation.Slow | Deviation.Anomalous)) =>
        s" wv-slo--late-${d.cssName}"
      case _ =>
        ""

  /** What the bar says, for its tooltip and screen readers */
  def describe(millis: Long, baseline: Option[Baseline]): String =
    baseline match
      case Some(b) if b.isUsable =>
        s"${Fmt.duration(millis)} · usual ${Fmt.duration(b.median.toLong)} ± ${Fmt.duration(
            b.mad.toLong
          )} over ${b.count} runs · ${b.deviation(millis.toDouble).label}" + (
          if b.isUnstable then
            " · run times vary too much to judge"
          else
            ""
        )
      case Some(b) =>
        s"${Fmt.duration(millis)} · too few earlier runs to compare (${b.count})"
      case None =>
        s"${Fmt.duration(millis)} · no earlier runs to compare"

  private def bar(millis: Rx[Long], baseline: Option[Baseline], tone: Rx[String]): RxElement =
    // Without an earlier run the track is the run itself
    val max                    = baseline.map(_.median * Span).filter(_ > 0)
    def pct(v: Double): String =
      f"${(v / max.getOrElse(v.max(1.0)) * 100).max(0.0).min(100.0)}%.1f%%"
    val text = millis.map(describe(_, baseline))
    val fill = span(
      cls       -> "wv-slo__fill",
      styleAttr -> millis.map(ms => s"width: ${pct(ms.toDouble)}")
    )
    Tooltip(
      text,
      span(
        cls       -> tone.map(t => s"wv-slo wv-slo--${t}"),
        role      -> "img",
        ariaLabel -> text,
        baseline
          .filter(_.isUsable)
          .map { b =>
            Seq(
              span(
                cls       -> "wv-slo__band",
                styleAttr -> s"left: ${pct(b.median - b.mad)}; width: ${pct(2 * b.mad)}"
              ),
              fill,
              span(cls -> "wv-slo__median", styleAttr -> s"left: ${pct(b.median)}")
            )
          }
          .getOrElse(Seq(fill))
      )
    )

  end bar

end SloBar
