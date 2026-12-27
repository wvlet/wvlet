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
package wvlet.lang.engine.expr

import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.vector.*
import wvlet.uni.test.UniTest

/** The distance kernels on every platform; EngineVectorDistanceTest compares them with DuckDB */
class VectorDistanceTest extends UniTest:
  private val listType = PType.ListT(PType.Float64)

  private def lists(rows: Any*): Vec = ObjVec(
    listType,
    rows.map(_.asInstanceOf[AnyRef]).toArray,
    rows.map(_ == null).toArray
  )

  private def floats(xs: Float*): FlatDoubles =
    // A range inside a shared array
    FlatFloatList(Array(9f) ++ xs ++ Array(9f), 1, xs.size)

  private def doubles(xs: Double*): FlatDoubles = FlatDoubleList(
    Array(9.0, 9.0) ++ xs ++ Array(9.0),
    2,
    xs.size
  )

  test("compute the same for flat and boxed lists of every length") {
    for n <- 0 to 9 do
      val a     = (0 until n).map(i => i * 0.5 - 1)
      val b     = (0 until n).map(i => 2.0 - i * 0.25)
      val forms = Seq(
        (floats(a.map(_.toFloat)*), floats(b.map(_.toFloat)*)),
        (floats(a.map(_.toFloat)*), doubles(b*)),
        (doubles(a*), floats(b.map(_.toFloat)*)),
        (doubles(a*), doubles(b*)),
        (a.toVector, b.toList)
      )
      val l  = lists(forms.map(_._1)*)
      val r  = lists(forms.map(_._2)*)
      val ip = VectorDistance.InnerProduct.eval(l, r, forms.size)
      val l2 = VectorDistance.Euclidean.eval(l, r, forms.size)
      forms
        .indices
        .foreach { i =>
          ip.get(i) shouldBe a.zip(b).map(_ * _).sum
          l2.get(i) shouldBe math.sqrt(a.zip(b).map((x, y) => (x - y) * (x - y)).sum)
        }
  }

  test("read a list shared by rows once per run of rows, NULLs between them") {
    val q   = doubles(1, 0)
    val got = VectorDistance
      .CosineDistance
      .eval(
        lists(floats(2, 0), null, floats(0, 3), floats(-1, 0), Vector()),
        lists(q, q, q, null, Vector()),
        5
      )
    (0 until 5).map(got.get) shouldBe Seq(0.0, null, 1.0, null, null)
  }

  test("stay exact for a vector and itself, and beyond the range of squares") {
    def similarity(a: FlatDoubles, b: FlatDoubles) = VectorDistance
      .CosineSimilarity(Array(a, b))
      .asInstanceOf[Double]
    similarity(doubles(0.1, 0.2, 0.3), doubles(0.1, 0.2, 0.3)) shouldBe 1.0
    math.abs(similarity(doubles(1e200, 2e200), doubles(1e-200, 2e-200)) - 1.0) < 1e-12 shouldBe true
    similarity(doubles(0, 0), doubles(1, 0)).isNaN shouldBe true
  }

  test("reject NULL elements and different dimensions") {
    val k = VectorDistance.Euclidean
    intercept[WvletLangException](k(Array(doubles(1), Vector(null)))).getMessage shouldContain
      "the right vector contains a NULL element"
    intercept[WvletLangException](k(Array(doubles(1), doubles(1, 2)))).getMessage shouldContain
      "but got 1 and 2"
  }

  test("hold a range as a Seq of doubles") {
    val f = floats(1, 2.5f)
    f shouldBe Vector(1.0, 2.5)
    f.hashCode shouldBe Vector(1.0, 2.5).hashCode
    f.toString shouldBe Vector(1.0, 2.5).toString
    f.detached shouldBe f
    f.detached.asInstanceOf[FlatFloatList].data.length shouldBe 2
    intercept[IndexOutOfBoundsException](f(2))
  }

end VectorDistanceTest
