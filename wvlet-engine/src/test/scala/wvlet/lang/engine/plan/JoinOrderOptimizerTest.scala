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
package wvlet.lang.engine.plan

import wvlet.uni.test.UniTest

class JoinOrderOptimizerTest extends UniTest:
  import JoinEnumeratorTest.*

  // A fact table (1) with two dimensions, and a condition over both dimensions
  private val graph = JoinGraph(
    (0 to 2).map(i => Leaf(i): Tree),
    IndexedSeq(10.0, 1e6, 100.0),
    List(
      JoinEdge("e1", Set(0, 1), Some(JoinEdge.Sides("l1", Set(1), "r1", Set(0)))),
      JoinEdge("e2", Set(1, 2), Some(JoinEdge.Sides("l2", Set(1), "r2", Set(2)))),
      JoinEdge("f3", Set(0, 2), None)
    )
  )

  private def plan(options: OptimizerOptions): Tree =
    val (tree, remaining) = JoinOrderOptimizer(options).plan(graph, TreeSearch)
    remaining shouldBe Nil
    tree

  /** The input whose rows go through every join, down the probe sides */
  private def probed(t: Tree): Tree =
    t match
      case Join(l, r, _, buildLeft) =>
        probed(
          if buildLeft then
            r
          else
            l
        )
      case Filtered(c, _) =>
        probed(c)
      case leaf =>
        leaf

  test("should join every input once and place every condition once") {
    val tree = plan(OptimizerOptions())
    leaves(tree).sorted shouldBe List(0, 1, 2)
    conds(tree).sorted shouldBe List("e1", "e2", "f3")
    validate(tree, graph)
  }

  test("should start from the largest input and probe with it") {
    probed(plan(OptimizerOptions())) shouldBe Leaf(1)
  }

  test("should join in written order without reorder_joins") {
    val tree = plan(OptimizerOptions().withDisabled(Optimization.ReorderJoins))
    // Starts from the first input; the fact table is connected to it by an equality
    leaves(tree) shouldBe List(0, 1, 2)
  }

  test("should add the inputs of a star in written order without reorder_joins") {
    // Both joins are estimated at 1000 rows, and the search prefers the smaller dimension
    val star = JoinGraph(
      (0 to 2).map(i => Leaf(i): Tree),
      IndexedSeq(1000.0, 1000.0, 10.0),
      List(
        JoinEdge("e1", Set(0, 1), Some(JoinEdge.Sides("l1", Set(0), "r1", Set(1)))),
        JoinEdge("e2", Set(0, 2), Some(JoinEdge.Sides("l2", Set(0), "r2", Set(2))))
      )
    )
    def order(options: OptimizerOptions): List[Int] = leaves(
      JoinOrderOptimizer(options).greedyPlan(star, TreeSearch)._1
    )
    order(OptimizerOptions()) shouldBe List(0, 2, 1)
    order(OptimizerOptions().withDisabled(Optimization.ReorderJoins)) shouldBe List(0, 1, 2)
  }

end JoinOrderOptimizerTest
