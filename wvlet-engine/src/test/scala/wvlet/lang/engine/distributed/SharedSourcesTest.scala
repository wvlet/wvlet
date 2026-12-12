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
package wvlet.lang.engine.distributed

import wvlet.lang.engine.catalog.SourceDescriptor
import wvlet.lang.engine.runtime.*
import wvlet.lang.engine.vector.PType
import wvlet.uni.test.UniTest

class SharedSourcesTest extends UniTest:
  private def parquet(path: String): SourceDescriptor.Parquet = SourceDescriptor.Parquet(
    "t",
    path,
    None,
    footerCache = true,
    declaredKeys = Seq.empty,
    folderFiles = true,
    datasetFiles = false,
    partitionRowFilters = true,
    icebergRowGroups = true
  )

  test("should share one source per descriptor across tasks") {
    val sources = SharedSources()
    val a       = sources.open("q1", parquet("/data/a"))
    sources.open("q1", parquet("/data/a")) shouldBeTheSameInstanceAs a
    (sources.open("q1", parquet("/data/b")) eq a) shouldBe false
    (sources.open("q1", parquet("/data/a").copy(folderFiles = false)) eq a) shouldBe false
  }

  test("should open a descriptor again for another query, and after its query ended") {
    val sources = SharedSources()
    val a       = sources.open("q1", parquet("/data/a"))
    (sources.open("q2", parquet("/data/a")) eq a) shouldBe false
    sources.drop("q1")
    (sources.open("q1", parquet("/data/a")) eq a) shouldBe false
  }

  test("should open a descriptor again once it was evicted") {
    val sources = SharedSources(maxEntries = 2)
    val a       = sources.open("q1", parquet("/data/a"))
    sources.open("q1", parquet("/data/b"))
    sources.open("q1", parquet("/data/a")) shouldBeTheSameInstanceAs a
    sources.open("q1", parquet("/data/c"))
    // b was the least recently used
    sources.open("q1", parquet("/data/a")) shouldBeTheSameInstanceAs a
    sources.open("q1", parquet("/data/b"))
    (sources.open("q1", parquet("/data/c")) eq a) shouldBe false
  }

  test("should decode a fragment's Parquet sources through the given opener") {
    val sources                = SharedSources()
    val d                      = parquet("spec/tpch/data/nation.parquet")
    val columns                = IndexedSeq(Column(ColumnId(0), "n_nationkey", PType.Int64))
    val plan                   = RuntimePlan.Scan(SourceDescriptor.open(d), columns)
    val bytes                  = FragmentCodec.encode(plan)
    def source(p: RuntimePlan) =
      p match
        case s: RuntimePlan.Scan =>
          s.source
        case other =>
          fail(s"Not a scan: ${other}")
    val first = source(FragmentCodec.decode(bytes, parquet = sources.open("q1", _)))
    source(FragmentCodec.decode(bytes, parquet = sources.open("q1", _))) shouldBeTheSameInstanceAs
      first
    (source(FragmentCodec.decode(bytes)) eq first) shouldBe false
  }

end SharedSourcesTest
