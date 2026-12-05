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

import java.nio.file.Files
import java.nio.file.Paths

/**
  * The cdp-bench tiny fixture (spec/cdp-bench/tiny-v2) through its Flows: each epoch's prep and
  * journey commit at one L-Store version, the incremental and full-recompute arms agree after every
  * epoch, and both match the hand-derived expected state
  */
class CdpBenchTest extends UniTest:
  import CdpBenchArm.*

  private val clock = tinyRun.clock

  private def newRunId(name: String): String =
    s"${name}-${System.nanoTime()}-${scala.util.Random.nextInt(1000000)}"

  private def withArm[A](runId: String, arm: String, run: CdpRun = tinyRun)(
      body: CdpBenchArm => A
  ): A =
    val a = CdpBenchArm(arm, newDbPath(runId, arm), run)
    try body(a)
    finally a.close()

  // Values as text, so the hand-written CSVs compare with engine values of any numeric type
  private def text(rows: Seq[Seq[Any]]): Seq[Seq[String]] = rows.map(_.map(v => String.valueOf(v)))

  private def expected(file: String, epoch: Int): Seq[Seq[String]] = readCsv(
    s"tiny-v2/expected/${file}"
  )._2.filter(_.head == epoch.toString).map(_.tail)

  // Expected journey state with its times as epoch seconds; an empty exit time is -1
  private def expectedState(epoch: Int): Seq[Seq[String]] = expected("journey_state.csv", epoch)
    .map { case Seq(id, state, entered, waitUntil, exited) =>
      Seq(
        id,
        state,
        epochSec(entered).toString,
        epochSec(waitUntil).toString,
        if exited.isEmpty then
          "-1"
        else
          epochSec(exited).toString
      )
    }

  private def journeyState(a: CdpBenchArm, at: String = ""): Seq[Seq[String]] = text(
    a.rows(s"""from cdp.main.journey_state ${at}
         |select customer_id, state, entered_sec, wait_until_sec, exited_sec
         |order by customer_id""".stripMargin)
  )

  private def cohort(a: CdpBenchArm, at: String = ""): Seq[Seq[String]] = text(
    a.rows(s"from cdp.main.cohort ${at}\nselect customer_id\norder by customer_id")
  )

  private def intents(a: CdpBenchArm): Seq[Seq[String]] = text(
    a.rows("from cdp.main.intents\nselect epoch, customer_id, action\norder by epoch, customer_id")
  )

  private def events(a: CdpBenchArm): Seq[Seq[String]] = text(a.rows("""from cdp.main.events
        |select event_id, customer_id, event_type, event_sec, arrival_sec, sealed_epoch, is_late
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

  // Every epoch in both arms: they agree after each epoch and match the expected state
  private def runAndCheck(run: CdpRun, runId: String): Unit =
    withArm(runId, "incremental", run) { inc =>
      withArm(runId, "full", run) { full =>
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
          journeyState(inc) shouldBe expectedState(e.epoch)
          stats(inc, e.epoch) shouldBe expectedStats(e.epoch)
          vFull shouldBe full.head - 1
        }
        intents(inc) shouldBe readCsv("tiny-v2/expected/intents.csv")._2

        // Every epoch's committed outputs stay readable at their versions: the journey of epoch
        // b read the cohort of Vprep(b) and the journey state of Vjourney(b - 1)
        val vPrep    = prepVersions.result()
        val vJourney = journeyVersions.result()
        clock.foreach { e =>
          cohort(inc, s"at version ${vPrep(e.epoch)}") shouldBe expected("cohort.csv", e.epoch)
          journeyState(inc, s"at version ${vPrep(e.epoch)}") shouldBe
            journeyState(inc, s"at version ${vJourney(e.epoch - 1)}")
          journeyState(inc, s"at version ${vJourney(e.epoch)}") shouldBe expectedState(e.epoch)
        }
        // The journey state changed only at the init and journey versions
        text(inc.rows("show versions in cdp.main.journey_state").map(r => Seq(r.head)))
          .map(_.head.toLong)
          .sorted shouldBe vJourney.values.toSeq.sorted

        val path = writeMetrics(runId, run, inc.metrics.toSeq ++ full.metrics.toSeq)
        info(s"cdp-bench step metrics: ${path}")
      }
    }

  test("run every epoch in both arms, agree after each epoch, and match the expected state") {
    runAndCheck(tinyRun, newRunId("tiny"))
  }

  test("bind a Parquet copy of the tiny fixture to the same raw tables") {
    val runId = newRunId("tiny-parquet")
    val dir   = Paths.get("target", "cdp-bench", runId, "tiny-v2-parquet")
    Files.createDirectories(dir)
    withArm(s"${runId}-convert", "incremental") { a =>
      Seq("customers", "snapshot_events", "stream_events").foreach { t =>
        a.execute(s"from '${tinyRun.dataDir}/${t}.csv' save to '${dir}/${t}.parquet'")
      }
    }
    // A Parquet folder needs a manifest naming the fixture
    intercept[WvletLangException] {
      checkFixture(tinyRun.withDataDir(dir.toString))
    }.getMessage shouldContain "manifest.json"
    Files.writeString(dir.resolve("manifest.json"), s"""{ "fixture_id": "${tinyRun.fixtureId}" }""")
    dataFile(dir.toString, "customers").toString shouldContain ".parquet"
    runAndCheck(tinyRun.withDataDir(dir.toString), runId)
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
      text(
        inc.rows(s"from cdp.main.landing\nwhere arrival_sec > ${clock(1).cutoff}\nagg _.count as n")
      ) shouldBe Seq(Seq("0"))
      journeyState(inc) shouldBe expectedState(3)
      intents(inc) shouldBe Seq(Seq("3", "c003", "reminder"), Seq("3", "c006", "reminder"))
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
      journeyState(inc) shouldBe expectedState(3)
    }
  }

  test("count anonymous carts as events but keep them out of the known-customer cohort") {
    withArm(newRunId("anonymous"), "incremental") { inc =>
      inc.init()
      val e = clock.head
      inc.offer(e)
      inc.prep(e)
      text(
        inc.rows("from cdp.main.events\nwhere customer_id is null\nselect event_id, event_type")
      ) shouldBe Seq(Seq("e112", "add_to_cart"))
      cohort(inc) shouldBe expected("cohort.csv", 1)
    }
  }

  test("apply the cohort window and journey wait given as run parameters") {
    val run = tinyRun.withWindowSec(30 * 60).withWaitSec(30 * 60)
    withArm(newRunId("window-30m"), "incremental", run) { inc =>
      withArm(newRunId("window-30m"), "full", run) { full =>
        for a <- Seq(inc, full) do
          a.init()
        run
          .clock
          .take(2)
          .foreach { e =>
            for a <- Seq(inc, full) do
              a.offer(e)
              a.prep(e)
              a.journey(e)
            journeyState(inc) shouldBe journeyState(full)
          }
        def t(hhmm: String): String = epochSec(s"2026-03-02 ${hhmm}:00").toString
        // The 30-minute window drops c006's snapshot cart; c001 converts and c003 is reminded
        // when their 30-minute wait ends at 10:00
        cohort(inc) shouldBe Seq(Seq("c004"))
        journeyState(inc) shouldBe
          Seq(
            Seq("c001", "converted", t("09:30"), t("10:00"), t("10:00")),
            Seq("c003", "reminded", t("09:30"), t("10:00"), t("10:00")),
            Seq("c004", "waiting", t("10:00"), t("10:30"), "-1")
          )
        intents(inc) shouldBe Seq(Seq("2", "c003", "reminder"))
      }
    }
  }

end CdpBenchTest
