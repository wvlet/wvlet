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

import wvlet.lang.api.v1.frontend.ClusterInfo
import wvlet.uni.dom.RxElement
import wvlet.uni.dom.all.{*, given}
import wvlet.uni.rx.Cancelable
import wvlet.uni.ui.Tooltip

import scala.scalajs.js

/**
  * The slim bar above every view: whether the UI is connected, and the server's load (query slots,
  * engine memory, engine threads, queue, heap) as small meters
  */
class LiveStrip(live: LiveData) extends RxElement:

  private def gauge(name: String, used: Long, total: Long, value: String, hint: String): RxElement =
    val pct = Fmt.percent(used, total)
    Tooltip(
      hint,
      span(
        cls -> "wv-gauge",
        span(cls -> "wv-gauge__name", name),
        Widgets.meter(pct, s"${name} ${pct}%"),
        span(cls -> "wv-gauge__value", value)
      )
    )

  private def gauges(c: ClusterInfo): Seq[RxElement] =
    val pool = c.memoryPool
    Seq(
      gauge(
        "slots",
        c.queries.running,
        c.queries.maxRunning,
        s"${c.queries.running}/${c.queries.maxRunning}",
        "Running queries against --max-running-queries"
      ),
      pool.capacityBytes match
        case Some(cap) =>
          gauge(
            "memory",
            pool.reservedBytes,
            cap,
            s"${Fmt.bytes(pool.reservedBytes)} / ${Fmt.bytes(cap)}",
            "Engine memory held by running queries against the memory pool"
          )
        case None =>
          span(cls -> "wv-gauge", span(cls -> "wv-gauge__name", "memory"), "not tracked")
      ,
      gauge(
        "threads",
        c.engineThreads.busy,
        c.engineThreads.threads,
        s"${c.engineThreads.busy}/${c.engineThreads.threads}",
        "Busy engine threads"
      ),
      span(
        cls -> "wv-gauge",
        span(cls -> "wv-gauge__name", "queued"),
        span(cls -> "wv-gauge__value", c.queries.queued.toString)
      ),
      gauge(
        "heap",
        c.heap.usedBytes,
        c.heap.maxBytes,
        s"${Fmt.bytes(c.heap.usedBytes)} / ${Fmt.bytes(c.heap.maxBytes)}",
        "JVM heap in use"
      )
    )

  end gauges

  private var noticeSub: Cancelable                           = Cancelable.empty
  private var noticeTimer: Option[js.timers.SetTimeoutHandle] = None

  override def onMount(node: Any): Unit =
    super.onMount(node)
    noticeSub = live
      .notice
      .run { n =>
        noticeTimer.foreach(js.timers.clearTimeout)
        noticeTimer = n.map(x => js.timers.setTimeout(x.showMillis)(live.notice := None))
      }

  override def beforeUnmount: Unit =
    super.beforeUnmount
    noticeSub.cancel
    noticeTimer.foreach(js.timers.clearTimeout)

  private def notice: RxElement = live
    .notice
    .map(
      _.map { n =>
          span(
            cls -> (
              if n.isFailure then
                "wv-strip__error"
              else
                "wv-strip__notice"
            ),
            n.text
          )
        }
        .getOrElse(span())
    )

  // The server answers, but not to these calls
  private def readErrors: RxElement = live
    .error
    .join(live.queriesError)
    .join(live.runsError)
    .map { case ((offline, q), r) =>
      val shown =
        if offline.isEmpty then
          (q ++ r).toSeq.distinct
        else
          Nil
      span(shown.map(e => span(cls -> "wv-strip__error", e)))
    }

  override def render: RxElement = div(
    cls  -> "wv-strip",
    role -> "status",
    live
      .error
      .join(live.cluster)
      .map {
        case (Some(err), _) =>
          Seq(
            span(
              cls -> "wv-strip__live wv-strip__live--down",
              span(cls -> "wv-strip__dot"),
              "OFFLINE"
            ),
            span(cls -> "wv-strip__error", err)
          )
        case (None, Some(c)) =>
          span(cls -> "wv-strip__live", span(cls -> "wv-strip__dot"), "LIVE") +: gauges(c)
        case (None, None) =>
          Seq(span(cls -> "wv-strip__live wv-strip__live--wait", "connecting…"))
      },
    readErrors,
    notice
  )

end LiveStrip
