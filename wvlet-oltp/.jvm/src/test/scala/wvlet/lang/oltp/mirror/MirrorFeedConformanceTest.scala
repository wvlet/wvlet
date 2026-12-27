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
package wvlet.lang.oltp.mirror

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.oltp.OltpConformance
import wvlet.uni.json.JSON.*
import wvlet.uni.test.UniTest

import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

/**
  * Replays the `mirrorFiles` traces that read through the change feed (`Mirror.feed`, exported by
  * `lake exe oltp-traces`) against a store over a replicated log with an archive. Before each feed
  * attempt, the log is truncated through the trace's `lo` and the archive keeps only versions
  * `archive[0]`+1..`archive[1]`. The store's change feed must give the model's result (`ok`,
  * `expired`, or `gap`), and each cut must land or be rejected as the model decides, leaving its
  * rows and cursor. The subscriber's cuts are copy-on-write; the model's file layout isn't
  * compared.
  */
class MirrorFeedConformanceTest extends UniTest:
  import MirrorFixture.*
  import OltpConformance.*

  private val cases = arr(fixture("mirrorFiles"))
    .map(obj)
    .filter(c => arr(c("attempts")).exists(a => obj(a).contains("feed")))

  private def feedOf(f: => Unit): String =
    try
      f
      "ok"
    catch
      case e: WvletLangException if e.statusCode == StatusCode.VERSION_EXPIRED =>
        "expired"
      case e: WvletLangException if e.statusCode == StatusCode.CORRUPTED_LOG_RECORD =>
        "gap"

  test("should have feed traces with every result") {
    val results = cases.flatMap(c => arr(c("results")).map(obj).flatMap(_.get("feed")).map(str))
    results.toSet shouldBe Set("ok", "expired", "gap")
  }

  test("should read the change feed and apply its cuts as the model does") {
    // Each case has its own store and warehouse
    val pool    = Executors.newFixedThreadPool(4)
    val futures =
      try cases.map(c => pool.submit[Unit](() => replay(c)))
      finally pool.shutdown()
    try futures.foreach { f =>
        try
          f.get(10, TimeUnit.MINUTES)
        catch
          case e: java.util.concurrent.ExecutionException =>
            throw e.getCause
      }
    finally pool.shutdownNow()
  }

  private def replay(c: Map[String, JSONValue]): Unit =
    val name = str(c("name"))
    val s    = ArchivedStore("feed")
    val w    = newWarehouse("feed")
    val sub  = MirrorSubscriber(s.store, w, config)
    try
      arr(c("log")).foreach { ws =>
        commit(
          s.store,
          arr(ws)
            .map(arr)
            .map {
              case List(k, _: JSONNull) =>
                num(k) -> None
              case List(k, v) =>
                num(k) -> Some(num(v))
              case other =>
                fail(s"Unexpected write: ${other}")
            }
        )
      }
      sub.reseed(0) shouldBe true
      arr(c("attempts"))
        .map(obj)
        .zip(arr(c("results")).map(obj))
        .zipWithIndex
        .foreach { case ((a, e), i) =>
          val at     = s"${name} #${i}"
          val landed =
            a.keys.head match
              case "mor" =>
                val List(f, t) = arr(a("mor")).map(num)
                sub.applyBatch(f, t)
              case "reseed" =>
                sub.reseed(num(a("reseed")))
              case "feed" =>
                val fd           = obj(a("feed"))
                val List(lo, hi) = arr(fd("archive")).map(num)
                val f            = num(fd("from"))
                val t            = num(fd("to"))
                s.archiveThrough(num(fd("lo")))
                s.keepArchived(v => v > lo && v <= hi)
                val feed = feedOf(s.store.changes(f, t))
                (at, feed) shouldBe (at, str(e("feed")))
                if feed == "ok" || sub.version.exists(_ >= t) then
                  sub.applyBatch(f, t)
                else
                  (at, feedOf(sub.applyBatch(f, t))) shouldBe (at, feed)
                  false
              case other =>
                fail(s"Unexpected attempt: ${other}")
          val expected = arr(e("rows")).map(r => arr(r).map(num)).map(r => r(0) -> r(1))
          (at, landed) shouldBe (at, e("applied") == JSONBoolean(true))
          w.refresh()
          (at, sub.version) shouldBe (at, Some(num(e("cursor"))))
          (at, rows(w)) shouldBe (at, expected)
        }
    finally
      s.close()
    end try

  end replay

end MirrorFeedConformanceTest
