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
package wvlet.lang.engine.gpu

import wvlet.lang.engine.expr.ColRef
import wvlet.lang.engine.runtime.*
import wvlet.lang.engine.vector.*
import wvlet.uni.test.UniTest

/** How an aggregation over streamed ranges is split, which needs no device */
class PartialAggTest extends UniTest:
  private def sumType(t: PType): PType =
    val input  = Column(ColumnId(0), "v", t)
    val values = RuntimePlan.Values(
      IndexedSeq(input),
      Batch(Array(Vec.fromValues(t, Seq(null))), 1)
    )
    val avg = AggregateCall("avg", Seq(BExpr.ref(input)), false, None, PType.Float64)
    val agg: RuntimePlan.Aggregate = RuntimePlan.Aggregate(
      values,
      IndexedSeq.empty,
      IndexedSeq(avg),
      IndexedSeq(Column(ColumnId(1), "a", PType.Float64))
    )
    val split = PartialAgg(agg)
    split.merge.columns.map(_.ptype) shouldBe split.partial.columns.map(_.ptype)
    split.partial.calls.head.name shouldBe "sum"
    split.partial.columns.head.ptype

  test("should sum the integers of an average as doubles, which can't overflow") {
    sumType(PType.Int32) shouldBe PType.Float64
    sumType(PType.Int64) shouldBe PType.Float64
    sumType(PType.Float64) shouldBe PType.Float64
    sumType(PType.Decimal(15, 2)) shouldBe PType.Decimal(38, 2)
  }

end PartialAggTest
