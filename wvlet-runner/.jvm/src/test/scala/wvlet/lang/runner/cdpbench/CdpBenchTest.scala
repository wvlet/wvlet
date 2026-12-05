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
package wvlet.lang.runner.cdpbench

import wvlet.lang.api.WvletLangException
import wvlet.uni.test.UniTest

/**
  * The cdp-bench tiny fixture (spec/cdp-bench/tiny-v1) through its Flows: each epoch's prep and
  * journey commit at one L-Store version, the incremental and full-recompute arms agree after every
  * epoch, and both match the hand-derived expected state
  */
class CdpBenchTest extends UniTest:
  import CdpBenchArm.*

  private val clock = tinyClock

  private def newRunId(name: String): String =
    s"${name}-${System.nanoTime()}-${scala.util.Random.nextInt(1000000)}"

  private def withArm[A](runId: String, arm: String)(body: CdpBenchArm => A): A =
    val a = CdpBenchArm(arm, newDbPath(runId, arm))
    try body(a)
    finally a.close()

  // Values as text, so the hand-written CSVs compare with engine values of any numeric type
  private def text(rows: Seq[Seq[Any]]): Seq[Seq[String]] = rows.map(_.map(v => String.valueOf(v)))

  private def expected(file: String, epoch: Int): Seq[Seq[String]] = readCsv(
    s"tiny-v1/expected/${file}"
  )._2.filter(_.head == epoch.toString).map(_.tail)

  private def journeyState(a: CdpBenchArm, at: String = ""): Seq[Seq[String]] = text(
    a.rows(s"""from cdp.main.journey_state ${at}
         |select profile_id, state, entered_min, wait_until_min, exited_min
         |order by profile_id""".stripMargin)
  )

  private def cohort(a: CdpBenchArm, at: String = ""): Seq[Seq[String]] = text(
    a.rows(s"from cdp.main.cohort ${at}\nselect profile_id\norder by profile_id")
  )

  private def intents(a: CdpBenchArm): Seq[Seq[String]] = text(
    a.rows("from cdp.main.intents\nselect epoch, profile_id, action\norder by epoch, profile_id")
  )

  private def events(a: CdpBenchArm): Seq[Seq[String]] = text(a.rows("""from cdp.main.events
        |select event_id, profile_id, event_type, event_min, arrival_min, sealed_epoch, is_late
        |order by event_id""".stripMargin))

  // Wide statistics of one epoch, in the column order of expected/stats.csv. Duplicates are the
  // sealed arrivals that weren't accepted: arrivals - (events - 6 snapshot events)
  private def stats(a: CdpBenchArm, epoch: Int): Seq[String] =
    val m =
      a.rows(s"from cdp.main.stats\nwhere epoch = ${epoch}\nselect metric, value")
        .map(r => r(0).toString -> r(1).toString.toLong)
        .toMap
    def v(k: String): Long = m.getOrElse(k, 0L)
    val dups               = v("arrivals_sealed") - (v("events_total") - 6)
    Seq(
      v("events_total"),
      v("arrivals_sealed"),
      dups,
      v("late_events"),
      v("cohort_size"),
      v("waiting"),
      v("converted"),
      v("reminded"),
      v("intents_total")
    ).map(_.toString)

  private def expectedStats(epoch: Int): Seq[String] = expected("stats.csv", epoch).head

  test("run every epoch in both arms, agree after each epoch, and match the expected state") {
    val runId = newRunId("tiny")
    withArm(runId, "incremental") { inc =>
      withArm(runId, "full") { full =>
        inc.init()
        full.init()
        val prepVersions    = Map.newBuilder[Int, Long]
        val journeyVersions = Map.newBuilder[Int, Long]
        journeyVersions += 0 -> inc.head
        clock.foreach { e =>
          for a <- Seq(inc, full) do
            a.offer(e)
          val vInc  = inc.prep(e)
          val vFull = full.prep(e)
          // Sequential epochs: nothing commits between prep and journey, so the journey block
          // starts on the prep version
          inc.head shouldBe vInc
          prepVersions += e.epoch -> vInc
          val jInc = inc.journey(e)
          full.journey(e)
          jInc shouldBe vInc + 1
          journeyVersions += e.epoch -> jInc

          // The arms agree after every epoch
          events(inc) shouldBe events(full)
          cohort(inc) shouldBe cohort(full)
          journeyState(inc) shouldBe journeyState(full)
          intents(inc) shouldBe intents(full)
          stats(inc, e.epoch) shouldBe stats(full, e.epoch)

          // ... and match the independently derived expected state
          cohort(inc) shouldBe expected("cohort.csv", e.epoch)
          journeyState(inc) shouldBe expected("journey_state.csv", e.epoch)
          stats(inc, e.epoch) shouldBe expectedStats(e.epoch)
          vFull shouldBe full.head - 1
        }
        intents(inc) shouldBe readCsv("tiny-v1/expected/intents.csv")._2

        // Every epoch's committed outputs stay readable at their versions: the journey of epoch
        // b read the cohort of Vprep(b) and the journey state of Vjourney(b - 1)
        val vPrep    = prepVersions.result()
        val vJourney = journeyVersions.result()
        clock.foreach { e =>
          cohort(inc, s"at version ${vPrep(e.epoch)}") shouldBe expected("cohort.csv", e.epoch)
          journeyState(inc, s"at version ${vPrep(e.epoch)}") shouldBe
            journeyState(inc, s"at version ${vJourney(e.epoch - 1)}")
          journeyState(inc, s"at version ${vJourney(e.epoch)}") shouldBe
            expected("journey_state.csv", e.epoch)
        }
        // The journey state changed only at the init and journey versions
        text(inc.rows("show versions in cdp.main.journey_state").map(r => Seq(r.head)))
          .map(_.head.toLong)
          .sorted shouldBe vJourney.values.toSeq.sorted

        val path = writeMetrics(runId, inc.metrics.toSeq ++ full.metrics.toSeq)
        info(s"cdp-bench step metrics: ${path}")
      }
    }
  }

  test("an empty tick expires waits and emits intents") {
    withArm(newRunId("empty-tick"), "incremental") { inc =>
      inc.init()
      clock
        .take(3)
        .foreach { e =>
          inc.offer(e)
          inc.prep(e)
          inc.journey(e)
        }
      // Epoch 3 lands no arrivals
      text(inc.rows("from cdp.main.landing\nwhere arrival_min > 60\nagg _.count as n")) shouldBe
        Seq(Seq("0"))
      journeyState(inc) shouldBe expected("journey_state.csv", 3)
      intents(inc) shouldBe Seq(Seq("3", "p3", "reminder"), Seq("3", "p6", "reminder"))
    }
  }

  test("refuse a replayed epoch without publishing anything") {
    withArm(newRunId("replay"), "incremental") { inc =>
      inc.init()
      val e = clock.head
      inc.offer(e)
      inc.prep(e)
      inc.journey(e)
      val before = inc.head
      val state  = journeyState(inc)
      intercept[WvletLangException] {
        inc.prep(e)
      }
      intercept[WvletLangException] {
        inc.journey(e)
      }
      inc.head shouldBe before
      journeyState(inc) shouldBe state
      inc.metrics.takeRight(2).map(_.status) shouldBe Seq("rejected", "rejected")
    }
  }

  test("publish none of a journey's writes when a verification fails") {
    withArm(newRunId("failed-audit"), "incremental") { inc =>
      inc.init()
      clock
        .take(2)
        .foreach { e =>
          inc.offer(e)
          inc.prep(e)
          inc.journey(e)
        }
      val e3 = clock(2)
      inc.offer(e3)
      val vPrep  = inc.prep(e3)
      val state  = journeyState(inc)
      val before = intents(inc)
      // An audit that the epoch's output can't pass: the flow's writes are discarded
      val err = intercept[WvletLangException] {
        inc.journey(e3, extraAudit = "from cdp.main.intents\ntest _.size should be 0")
      }
      err.getMessage shouldContain "should be 0"
      inc.head shouldBe vPrep
      journeyState(inc) shouldBe state
      intents(inc) shouldBe before
      text(inc.rows("from cdp.main.stats\nwhere epoch = 3\nagg _.count as n")) shouldBe
        Seq(Seq("0"))

      // The same epoch then runs and commits once the audit passes
      inc.journey(e3) shouldBe vPrep + 1
      journeyState(inc) shouldBe expected("journey_state.csv", 3)
    }
  }

end CdpBenchTest
