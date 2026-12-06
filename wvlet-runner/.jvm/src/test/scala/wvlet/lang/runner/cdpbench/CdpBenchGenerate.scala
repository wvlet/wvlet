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

import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path

/**
  * Generates a cdp-bench dataset when `WVLET_CDP_BENCH_SF` is set; does nothing otherwise.
  *
  * {{{
  * WVLET_CDP_BENCH_SF=1 ./sbt "runnerJVM/testOnly *CdpBenchGenerate"
  * }}}
  *
  *   - `WVLET_CDP_BENCH_SF`: the scale factor (1 = 1M people, about 10M historical events)
  *   - `WVLET_CDP_BENCH_SEED`: the seed (default 1)
  *   - `WVLET_CDP_BENCH_RATE`: behavioural events arriving per day (default: the history's rate)
  *   - `WVLET_CDP_BENCH_HORIZON_DAYS`: the horizon (default 7)
  *   - `WVLET_CDP_BENCH_OOO_GROUP`: the out-of-order group size (default 1)
  *   - `WVLET_CDP_BENCH_DELAYED_SHARE`, `WVLET_CDP_BENCH_DELAY_SEC`: delayed events and their extra
  *     delay (default 0.005 and 21600)
  *   - `WVLET_CDP_BENCH_TAIL_SHARE`: events arriving one to three days late (default 0.001)
  *   - `WVLET_CDP_BENCH_DELETION_RATE`: deletion requests per known customer and week (default
  *     0.001)
  *   - `WVLET_CDP_BENCH_ROOT`: the folder that holds datasets (default `target`); the dataset goes
  *     to `<root>/cdp-bench-sf<n>`
  *
  * A folder whose manifest names the same fixture is reused; one naming another fixture is refused.
  */
class CdpBenchGenerate extends UniTest:

  test("generate a cdp-bench dataset") {
    if sys.env.get("WVLET_CDP_BENCH_SF").isEmpty then
      ignore("Set WVLET_CDP_BENCH_SF=<scale factor> (e.g. 1) to generate a cdp-bench dataset")
    else
      CdpBenchGenerate.ensureDataset(CdpBenchGenerate.paramsFromEnv(CdpGenParams(1.0)), info(_))
  }

end CdpBenchGenerate

object CdpBenchGenerate:
  /** Dataset parameters from the `WVLET_CDP_BENCH_*` variables, over `default` */
  def paramsFromEnv(default: CdpGenParams): CdpGenParams =
    var params = sys
      .env
      .get("WVLET_CDP_BENCH_SF")
      .map(sf => CdpGenParams(sf.toDouble))
      .getOrElse(default)
    sys.env.get("WVLET_CDP_BENCH_SEED").foreach(s => params = params.withSeed(s.toLong))
    sys
      .env
      .get("WVLET_CDP_BENCH_RATE")
      .foreach(r => params = params.withStreamEventsPerDay(r.toLong))
    sys
      .env
      .get("WVLET_CDP_BENCH_HORIZON_DAYS")
      .foreach(d => params = params.withHorizonDays(d.toInt))
    sys
      .env
      .get("WVLET_CDP_BENCH_OOO_GROUP")
      .foreach(g => params = params.withOutOfOrderGroup(g.toInt))
    sys
      .env
      .get("WVLET_CDP_BENCH_DELAYED_SHARE")
      .foreach(d => params = params.withDelayedShare(d.toDouble))
    sys.env.get("WVLET_CDP_BENCH_DELAY_SEC").foreach(d => params = params.withDelaySec(d.toLong))
    sys
      .env
      .get("WVLET_CDP_BENCH_TAIL_SHARE")
      .foreach(t => params = params.withTailShare(t.toDouble))
    sys
      .env
      .get("WVLET_CDP_BENCH_DELETION_RATE")
      .foreach(r => params = params.withDeletionRate(r.toDouble))
    params

  end paramsFromEnv

  /**
    * The dataset folder of `params` under `WVLET_CDP_BENCH_ROOT` (default `target`), generated when
    * missing. A folder whose manifest names another fixture is refused
    */
  def ensureDataset(params: CdpGenParams, log: String => Unit): Path =
    val dir = params.dataDirIn(sys.env.getOrElse("WVLET_CDP_BENCH_ROOT", "target"))
    if Files.exists(dir) then
      CdpBenchArm.checkFixture(
        CdpBenchArm.generatedRun(dir, 86400L, 3600L, 3600L).withFixtureId(params.fixtureId)
      )
      log(s"${params.fixtureId} already exists at ${dir}")
    else
      val t0 = System.nanoTime()
      val m  = CdpDataset.write(params, dir)
      val s  = (System.nanoTime() - t0) / 1e9
      log(f"Generated ${m.fixtureId} at ${dir} in ${s}%.1f s")
      m.rows.foreach((t, n) => log(f"  ${t}%-18s ${n}%,d rows"))
      m.observed.foreach((k, v) => log(f"  ${k}%-28s ${v}%.4f"))
    dir

end CdpBenchGenerate
