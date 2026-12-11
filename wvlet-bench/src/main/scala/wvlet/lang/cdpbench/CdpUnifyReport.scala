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

/**
  * Reports what a unification pass cap loses on generated identity graphs: one line per scale,
  * hubs, and cap, with passes run, edges the last pass added, unconverged identity edges, and split
  * persons, after the graph's shape.
  *
  * {{{
  * cdp-bench unify-report --sf 0.01,0.1 --hubs 0,1000
  * }}}
  */
object CdpUnifyReport:
  /**
    * Report caps up to `maxCap` for each scale factor in `scales`, adding `hubs` dirty-data hubs (a
    * device and a placeholder email, each shared by that many customers)
    */
  def run(scales: Seq[Double], hubs: Seq[Int], maxCap: Int, log: String => Unit): Unit = scales
    .foreach { sf =>
      val p    = CdpGenParams(scaleFactor = sf)
      val rows = CdpGen(p).generate(0, p.people)
      hubs.foreach { h =>
        val (g, edges)    = CdpUnifyModel.graph(rows, hubs = h)
        val (stats, caps) = CdpUnifyModel.report(g, edges, maxCap)
        log(s"sf=${sf} people=${p.people} hubs=${h} ${stats}")
        caps.foreach(c => log(s"  sf=${sf} hubs=${h} ${c}"))
      }
    }

end CdpUnifyReport
