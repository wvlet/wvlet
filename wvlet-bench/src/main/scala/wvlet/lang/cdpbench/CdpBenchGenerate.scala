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
package wvlet.lang.cdpbench

import java.nio.file.Files
import java.nio.file.Path

/**
  * Writes cdp-bench datasets: `cdp-bench generate --sf 1` writes `<root>/cdp-bench-sf1/`. A folder
  * whose manifest names the same fixture is reused; one naming another fixture is refused.
  */
object CdpBenchGenerate:
  /**
    * The dataset folder of `params` under `root`, generated when missing. A folder whose manifest
    * names another fixture is refused
    */
  def ensureDataset(params: CdpGenParams, root: String, log: String => Unit): Path =
    val dir = params.dataDirIn(root)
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
