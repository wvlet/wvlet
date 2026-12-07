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

/**
  * Reports what a unification pass cap loses on generated identity graphs when
  * `WVLET_CDP_BENCH_UNIFY_SF` is set (a comma list of scale factors); does nothing otherwise.
  *
  * {{{
  * WVLET_CDP_BENCH_UNIFY_SF=0.01,0.1 WVLET_CDP_BENCH_UNIFY_HUBS=0,1000 \
  *   ./sbt "runnerJVM/testOnly *CdpUnifyReport"
  * }}}
  *
  *   - `WVLET_CDP_BENCH_UNIFY_HUBS`: dirty-data hubs to add (a device and a placeholder email, each
  *     shared by that many customers); default 0
  *   - `WVLET_CDP_BENCH_UNIFY_MAX_CAP`: the largest cap to report (default 12)
  *
  * Prints one line per scale, hubs, and cap: passes run, edges the last pass added, unconverged
  * identity edges, and split persons, after the graph's shape
  */
class CdpUnifyReport extends UniTest:
  test("report unification pass caps on generated graphs") {
    sys.env.get("WVLET_CDP_BENCH_UNIFY_SF") match
      case None =>
        info("WVLET_CDP_BENCH_UNIFY_SF is not set; skipping")
      case Some(scales) =>
        val hubs = sys.env.getOrElse("WVLET_CDP_BENCH_UNIFY_HUBS", "0").split(",").map(_.trim.toInt)
        val maxCap = sys.env.get("WVLET_CDP_BENCH_UNIFY_MAX_CAP").map(_.toInt).getOrElse(12)
        scales
          .split(",")
          .map(_.trim.toDouble)
          .foreach { sf =>
            val p    = CdpGenParams(scaleFactor = sf)
            val rows = CdpGen(p).generate(0, p.people)
            hubs.foreach { h =>
              val (g, edges)    = CdpUnifyModel.graph(rows, hubs = h)
              val (stats, caps) = CdpUnifyModel.report(g, edges, maxCap)
              println(s"sf=${sf} people=${p.people} hubs=${h} ${stats}")
              caps.foreach(c => println(s"  sf=${sf} hubs=${h} ${c}"))
            }
          }
  }

end CdpUnifyReport
