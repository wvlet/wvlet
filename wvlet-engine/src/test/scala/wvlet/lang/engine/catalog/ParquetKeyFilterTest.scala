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
package wvlet.lang.engine.catalog

import wvlet.uni.cloud.parquet.ParquetFilter
import wvlet.uni.cloud.parquet.ParquetFilter.*
import wvlet.uni.test.UniTest

/** Filters on partition keys, decided by a file's values */
class ParquetKeyFilterTest extends UniTest:
  private val p = col("p")
  private val x = col("x")

  // For a file of partition p = `v`: "all" of its rows pass, "none" do, or the filter left for them
  private def decided(f: ParquetFilter, v: Any): Any =
    ParquetFolder.decideKeys(f, c => Option.when(c == "p")(v)) match
      case None =>
        "none"
      case Some(None) =>
        "all"
      case Some(Some(rest)) =>
        rest

  test("should decide a list of literals on a partition key") {
    val f = OneOf("p", Seq(1L, 2L))
    decided(f, 2L) shouldBe "all"
    decided(f, 3L) shouldBe "none"
    decided(f, null) shouldBe "none"
    decided(OneOf("p", Nil), 1L) shouldBe "none"
    decided(OneOf("p", Seq("a", "b")), "b") shouldBe "all"
    decided(OneOf("x", Seq(1L)), 1L) shouldBe OneOf("x", Seq(1L))
  }

  test("should keep a null key out of a comparison and of its negation") {
    Seq(p === 1L, p.isIn(1L, 2L), OneOf("p", Seq(1L, 2L))).foreach { f =>
      s"${f}: ${decided(!f, 1L)}" shouldBe s"${f}: none"
      s"${f}: ${decided(!f, 3L)}" shouldBe s"${f}: all"
      s"${f}: ${decided(!f, null)}" shouldBe s"${f}: none"
      s"${f}: ${decided(!(!f), null)}" shouldBe s"${f}: none"
      s"${f}: ${decided(!(!f), 1L)}" shouldBe s"${f}: all"
    }
    decided(!IsNull("p"), null) shouldBe "none"
    decided(!IsNotNull("p"), null) shouldBe "all"
  }

  test("should negate a filter on a partition key and a file column") {
    val both = !(p === 1L && x === 5L)
    decided(both, 1L) shouldBe !(x === 5L)
    decided(both, 2L) shouldBe "all"
    decided(both, null) shouldBe !(x === 5L)
    val either = !(p === 1L || x === 5L)
    decided(either, 1L) shouldBe "none"
    decided(either, 2L) shouldBe !(x === 5L)
    decided(either, null) shouldBe "none"
  }

  test("should rename the columns of every kind of filter") {
    val f = !(p === 1L && OneOf("x", Seq("a"))) || p.isIn(3L)
    ParquetFolder.renamed(f, c => s"${c}_1").columnNames shouldBe Seq("p_1", "x_1")
  }

end ParquetKeyFilterTest
