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

import ai.rapids.cudf.ColumnVector
import ai.rapids.cudf.DType
import wvlet.lang.engine.expr.*
import wvlet.lang.engine.vector.PType
import wvlet.uni.test.UniTest

/** Checks `coalesce` on the GPU, over each kind of argument. Needs a CUDA device to evaluate */
class GpuCoalesceTest extends UniTest:
  private val a    = ColRef(0, PType.Int64, "a")
  private val b    = ColRef(1, PType.Int32, "b")
  private val s    = ColRef(2, PType.Str, "s")
  private val d    = ColRef(3, PType.decimal(15, 2), "d")
  private val nul  = Const(null, PType.Null)
  private val long = PType.Int64

  private val cases: Seq[(String, Coalesce, Seq[Any])] = Seq(
    ("a constant", Coalesce(Seq(a, Const(1L, long)), long), Seq(10L, 1L, 1L, 40L)),
    ("a column, cast", Coalesce(Seq(a, b), long), Seq(10L, 2L, null, 40L)),
    ("three arguments", Coalesce(Seq(a, b, Const(0, PType.Int32)), long), Seq(10L, 2L, 0L, 40L)),
    ("a NULL first", Coalesce(Seq(nul, a), long), Seq(10L, null, null, 40L)),
    ("a NULL last", Coalesce(Seq(a, nul), long), Seq(10L, null, null, 40L)),
    ("only NULLs", Coalesce(Seq(nul, nul), long), Seq(null, null, null, null)),
    ("a constant first", Coalesce(Seq(Const(7L, long), a), long), Seq(7L, 7L, 7L, 7L)),
    ("one argument", Coalesce(Seq(a), long), Seq(10L, null, null, 40L)),
    ("strings", Coalesce(Seq(s, Const("-", PType.Str)), PType.Str), Seq("x", "-", "", "-")),
    (
      "decimals at a larger scale",
      Coalesce(Seq(d, Const(1, PType.Int32)), PType.decimal(17, 4)),
      Seq("1.2500", "1.0000", "-3.0000", "1.0000")
    )
  )

  private def show(cv: ColumnVector): Seq[String] =
    val h = cv.copyToHost()
    try (0 until cv.getRowCount.toInt).map { i =>
        if h.isNull(i) then
          "null"
        else if cv.getType == DType.STRING then
          h.getJavaString(i)
        else if cv.getType.isDecimalType then
          h.getBigDecimal(i).toString
        else
          h.getLong(i).toString
      }
    finally h.close()

  test("should support coalesce unless the feature is off or a cast is inexact") {
    cases.foreach { (name, c, _) =>
      (name, GpuExprs.supports(c)(using GpuConfig())) shouldBe (name, true)
    }
    val off = GpuConfig().withDisabled(Set(GpuFeature.CoalesceNulls))
    GpuExprs.supports(cases.head._2)(using off) shouldBe false
    // Rounding to fewer decimal places differs from the CPU engine
    val rounds = Coalesce(Seq(d, Const(1, PType.Int32)), PType.decimal(15, 1))
    GpuExprs.supports(rounds)(using GpuConfig()) shouldBe false
  }

  test("should take the first value that is not NULL") {
    if !GpuRuntime.isAvailable then
      skip("No CUDA device")
    val cols = IndexedSeq(
      ColumnVector.fromBoxedLongs(10L, null, null, 40L),
      ColumnVector.fromBoxedInts(1, 2, null, 4),
      ColumnVector.fromStrings("x", null, "", null),
      ColumnVector.decimalFromBoxedLongs(-2, 125L, null, -300L, null)
    )
    try cases.foreach { (name, c, expected) =>
        val cv = GpuExprs.evalColumn(c, c.ptype, cols, 4)
        try
          (name, cv.getType) shouldBe (name, GpuTypes.dtype(c.ptype))
          (name, show(cv)) shouldBe (name, expected.map(v => String.valueOf(v)))
        finally
          cv.close()
      }
    finally cols.foreach(_.close())
  }

end GpuCoalesceTest
