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
package wvlet.lang.engine.exec

import wvlet.lang.engine.catalog.KeyFilter
import wvlet.lang.engine.plan.ScanFilters
import wvlet.lang.engine.vector.*
import wvlet.uni.cloud.parquet.ParquetFilter
import wvlet.uni.cloud.parquet.ParquetFilter.col
import wvlet.uni.test.UniTest

class RuntimeFilterTest extends UniTest:
  private def filterOf(keys: Vec, rows: Array[Int]): Option[ParquetFilter] =
    val f = RuntimeFilter(0, "k", (lo, hi) => ScanFilters.range("k", PType.Int64, lo, hi))
    f.set(keys, rows, rows.length)
    f.filter

  test("should set the range of the build keys at the given rows") {
    val keys = LongVec(PType.Int64, Array(7L, -3L, 100L, 42L), null)
    filterOf(keys, Array(0, 1, 3)) shouldBe Some(col("k") >= -3L && col("k") <= 42L)
  }

  test("should read int keys as longs") {
    val keys = IntVec(PType.Int32, Array(5, 2, 9), null)
    filterOf(keys, Array(0, 1, 2)) shouldBe Some(col("k") >= 2L && col("k") <= 9L)
  }

  test("should set no filter for an empty build or keys of other types") {
    filterOf(LongVec(PType.Int64, Array(1L), null), Array.empty) shouldBe None
    filterOf(StrVec(Array("a"), null), Array(0)) shouldBe None
  }

  private def stringKeysOf(keys: StrVec, rows: Array[Int]): Option[IndexedSeq[String]] =
    val f = RuntimeFilter(0, "s", (_, _) => None)
    f.set(keys, rows, rows.length)
    f.filter shouldBe None
    f.rowFilter shouldBe null
    f.stringKeys

  test("should set the distinct string build keys at the given rows in ascending order") {
    val keys = StrVec(Array("b", "東京", "a'", "b", "skipped"), null)
    stringKeysOf(keys, Array(0, 1, 2, 3)) shouldBe Some(IndexedSeq("a'", "b", "東京"))
  }

  test("should set no string keys for an empty build or a NULL key") {
    stringKeysOf(StrVec(Array("a"), null), Array.empty) shouldBe None
    // A build whose NULL keys match NULLs passes its NULL rows too
    stringKeysOf(StrVec(Array("a", null), Array(false, true)), Array(0, 1)) shouldBe None
  }

  test("should set no string keys past the key count or byte limit") {
    val n    = KeyFilter.MaxKeys + 1
    val many = StrVec(Array.tabulate(n)(_.toString), null)
    stringKeysOf(many, Array.range(0, n - 1)).map(_.size) shouldBe Some(KeyFilter.MaxKeys)
    stringKeysOf(many, Array.range(0, n)) shouldBe None
    // 4 keys of 3-byte characters with quotes and separators: 4 * (3 * len + 4) bytes
    val len  = (KeyFilter.MaxStringBytes / 4 - 4) / 3
    val wide = StrVec(Array.tabulate(5)(i => s"${i}" + "あ" * (len - 1)), null)
    stringKeysOf(wide, Array.range(0, 4)).map(_.size) shouldBe Some(4)
    stringKeysOf(wide, Array.range(0, 5)) shouldBe None
  }

end RuntimeFilterTest
