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
package wvlet.lang.engine.dispatch

import wvlet.uni.test.UniTest

/**
  * Whether the policy stays near the best engine of each query, on simulated engines whose times it
  * learns only from the runs it chose
  */
class DispatchSimulationTest extends UniTest:
  private val seeds = 1 to 5
  private val four  = SimulatedEngine.four

  private val workloads = Seq(
    SimulatedWorkload("steady engines"),
    SimulatedWorkload("noise", noise = 0.3),
    SimulatedWorkload("growing data", growth = 20),
    SimulatedWorkload("wrong statistics", statisticsError = 1.5),
    SimulatedWorkload("a rule that misjudges engines", ruleError = 0.7),
    SimulatedWorkload("rare long runs", longRuns = 0.03),
    SimulatedWorkload("sudden changes", change = true),
    SimulatedWorkload("one template in most queries", skew = 2),
    SimulatedWorkload("too little memory", memoryLimit = 20e9, growth = 3),
    SimulatedWorkload("four engines", engines = four),
    SimulatedWorkload(
      "growth, noise, skew, and wrong statistics",
      noise = 0.2,
      statisticsError = 0.7,
      growth = 10,
      skew = 1.3
    ),
    SimulatedWorkload(
      "the same on four engines",
      noise = 0.2,
      statisticsError = 0.7,
      growth = 10,
      skew = 1.3,
      engines = four
    )
  )

  // Far beyond the others
  private val all = SimulatedWorkload(
    "everything at once",
    noise = 0.2,
    statisticsError = 1,
    growth = 5,
    longRuns = 0.02,
    change = true,
    memoryLimit = 50e9,
    engines = four
  )

  private def run(w: SimulatedWorkload, options: DispatchOptions): Seq[SimulationResult] = seeds
    .map(DispatchSimulation.run(w, _, DispatchPolicy(options)))

  private def overBest(rs: Seq[SimulationResult]): Double =
    rs.map(_.chosen).sum / rs.map(_.best).sum

  private def report(w: SimulatedWorkload, rs: Seq[SimulationResult]): Unit = debug(
    f"${w.name}: ${overBest(rs)}%.3f times the best (at most ${rs.map(_.overBest).max}%.3f), " +
      f"${rs.map(_.overSingle).max}%.3f times the best single engine at most, ${rs
          .map(_.regressions)
          .sum} regressions, ${rs.map(_.failures).sum} failures"
  )

  workloads.foreach { w =>
    test(s"should stay within 10% of the best engine with ${w.name}") {
      val rs = run(w, DispatchOptions(trials = true))
      report(w, rs)
      overBest(rs) <= 1.1 shouldBe true
      rs.forall(_.overSingle < 1) shouldBe true
      rs.map(_.repeatedFailures).sum shouldBe 0
      // An engine that isn't used may change without the policy seeing it
      val allowed =
        if w.change then
          0.015
        else
          0.005
      rs.map(_.regressions).sum <= w.queries * seeds.size * allowed shouldBe true
    }
  }

  test("should beat every single engine with everything at once") {
    val rs = run(all, DispatchOptions(trials = true))
    report(all, rs)
    overBest(rs) <= 1.2 shouldBe true
    rs.forall(_.overSingle < 1) shouldBe true
    rs.map(_.repeatedFailures).sum shouldBe 0
  }

  test("should run on the default engine without trials, except after it failed") {
    (workloads :+ all).foreach { w =>
      val rs     = run(w, DispatchOptions())
      val single = rs.map(_.single(w.engines.head.engine)).sum
      if w.memoryLimit == Double.MaxValue then
        rs.map(_.chosen).sum shouldBe single
      else
        // Avoiding it costs time for an input that would have fit, and saves more in total
        rs.map(_.chosen).sum < single shouldBe true
      rs.map(_.regressions).sum shouldBe 0
      rs.map(_.repeatedFailures).sum shouldBe 0
    }
  }

end DispatchSimulationTest
