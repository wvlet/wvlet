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

import wvlet.lang.engine.catalog.ParquetSource
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.SourceDescriptor
import wvlet.uni.test.UniTest

/** A shared folder's row groups selected once per scan (`distributed_shared_scan_splits`) */
class SharedScanSplitsTest extends UniTest:
  private val folder: SourceDescriptor.Parquet = SourceDescriptor.Parquet(
    "purchaselog",
    "spec/cdp_behavior/data/purchaselog",
    None,
    footerCache = true,
    declaredKeys = Seq.empty,
    folderFiles = true,
    datasetFiles = false,
    partitionRowFilters = true,
    icebergRowGroups = true
  )

  // Each part's rows, and the rows the parts read
  private def parts(shared: Boolean, parallelFooters: Boolean = false): (IndexedSeq[Long], Long) =
    val source = SharedSources(sharedPlanning = shared, parallelFooters = parallelFooters).open(
      "q1",
      folder
    )
    val splits = source.scanSplits(ScanSpec()).get
    try (splits.rows, splits.parts.map(p => p().map(_.size.toLong).sum).sum)
    finally splits.close()

  private def keptSelections(sources: SharedSources): Int =
    sources.open("q1", folder) match
      case s: ParquetSource =>
        s.keptSelections
      case other =>
        fail(s"Not a Parquet source: ${other}")

  test("should select the same row groups once for the tasks sharing a folder") {
    val (rows, read) = parts(shared = true)
    parts(shared = false) shouldBe (rows, read)
    rows.size > 1 shouldBe true
    read shouldBe rows.sum
    // Tasks of one query take their shares of the same parts
    val sources                           = SharedSources(sharedPlanning = true)
    val all: IndexedSeq[IndexedSeq[Long]] = (0 until 3).map { i =>
      SlicedSource(sources.open("q1", folder), i, 3, None).scanSplits(ScanSpec()).get.rows
    }
    all.flatten.sum shouldBe rows.sum[Long]
    keptSelections(sources) shouldBe 1
    val apart = SharedSources(sharedPlanning = false)
    apart.open("q1", folder).scanSplits(ScanSpec()).get.close()
    keptSelections(apart) shouldBe 0
  }

  test("should read the same parts and row count with a folder's footers read in parallel") {
    parts(shared = false, parallelFooters = true) shouldBe parts(shared = false)
    def rows(parallelFooters: Boolean) =
      SharedSources(parallelFooters = parallelFooters).open("q1", folder).estimatedRows
    rows(parallelFooters = true) shouldBe rows(parallelFooters = false)
    rows(parallelFooters = true).isDefined shouldBe true
  }

end SharedScanSplitsTest
