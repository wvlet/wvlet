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
package wvlet.lang.engine.runtime

import wvlet.lang.engine.expr.*
import wvlet.lang.engine.vector.*
import wvlet.uni.test.UniTest

class RenewColumnIdsTest extends UniTest:
  private val a      = Column(ColumnId(0), "a", PType.Int64)
  private val b      = Column(ColumnId(1), "b", PType.Int64)
  private val values = RuntimePlan.Values(
    IndexedSeq(a),
    Batch(Array(Vec.fromValues(PType.Int64, Seq(1L))), 1)
  )

  private val equalsFive: JoinCondition =
    val e = Compare(CmpOp.Eq, BExpr.ref(a).expr, Const(5L, PType.Int64))
    JoinCondition(BExpr(e), Map(e.id -> 1))

  private def renew(p: RuntimePlan): RuntimePlan =
    var next = 10
    RenewColumnIds(
      p,
      () =>
        next += 1
        ColumnId(next)
    )._1

  test("should give every column a new id, and read it in the expressions above") {
    val project = RuntimePlan.Project(values, IndexedSeq(BExpr.ref(a)), IndexedSeq(b))
    renew(project) shouldMatch { case RuntimePlan.Project(v: RuntimePlan.Values, exprs, columns) =>
      v.columns.map(_.id) shouldBe IndexedSeq(ColumnId(11))
      exprs shouldBe IndexedSeq(BExpr.ref(v.columns.head))
      columns.map(_.id) shouldBe IndexedSeq(ColumnId(12))
    }
  }

  test("should keep the literal counts of conditions, which row estimates read") {
    renew(RuntimePlan.Filter(values, equalsFive.cond, equalsFive.literalCounts)) shouldMatch {
      case RuntimePlan.Filter(_, cond, counts) =>
        JoinCondition(cond, counts).literals shouldBe Some(1)
    }
    renew(RuntimePlan.InnerJoins(IndexedSeq(values), IndexedSeq(equalsFive))) shouldMatch {
      case RuntimePlan.InnerJoins(_, conds) =>
        conds.map(_.literals) shouldBe IndexedSeq(Some(1))
    }
  }

end RenewColumnIdsTest
