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
package wvlet.lang.engine.catalog.lstore

import wvlet.lang.engine.catalog.DataFileWriter
import wvlet.lang.engine.catalog.ParquetSource
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.vector.*
import wvlet.uni.test.UniTest

/** The row groups of a warehouse's data files (`warehouse_row_group_rows`) */
class LogRowGroupsTest extends UniTest:
  private val schema = Schema(IndexedSeq(Field("id", PType.Int64)))

  private def batch(from: Int, until: Int): Batch = Batch(
    Array(LongVec(PType.Int64, Array.range(from, until).map(_.toLong), null)),
    until - from
  )

  // The rows of each row group of the one data file of a table of `batches`
  private def groupsOf(batches: Seq[Batch], rowGroupRows: Option[Int]): Seq[Long] =
    val root = s"target/engine-lstore-row-groups/${System.nanoTime()}"
    val w    = new LogWarehouse(root, LogWarehouse.openOrCreate(root), rowGroupRows = rowGroupRows)
    w.replace("t", schema, batches)
    w.refresh()
    val table = w.table("t").asInstanceOf[LogTable]
    val ids   = table
      .scan(ScanSpec())
      .flatMap(b => (0 until b.size).map(b.column(0).get(_).asInstanceOf[Long]))
    ids.sameElements(Iterator.range(0, batches.map(_.size).sum).map(_.toLong)) shouldBe true
    val f = ParquetSource("f", table.logFiles.head.path).openForScan(ScanSpec())
    try f.rowGroups.map(_.numRows)
    finally f.close()

  test("end row groups at about the row limit, within a batch and across batches") {
    def check(groups: Seq[Long], rows: Long, limit: Int): Unit =
      groups.sum shouldBe rows
      groups
        .init
        .foreach { n =>
          if n < limit / 2 || n > limit * 2L then
            fail(s"Row groups of ${groups} rows, not of about ${limit}")
        }
      (groups.size > 1) shouldBe true
    val limit = 500000
    val rows  = 5 * limit
    check(groupsOf(Seq(batch(0, rows)), Some(limit)), rows, limit)
    val batches = (0 until rows by 50000).map(i => batch(i, i + 50000))
    check(groupsOf(batches, Some(limit)), rows, limit)
    val n = DataFileWriter.RowGroupRows
    check(groupsOf(Seq(batch(0, 3 * n)), None), 3L * n, n)
  }

  test("write one row group for few rows, or with warehouse_row_group_rows off") {
    groupsOf(Seq(batch(0, 0), batch(0, 10)), None) shouldBe Seq(10L)
    val n = 3 * DataFileWriter.RowGroupRows
    sys.props(OptimizerOptions.PropertyName) = "warehouse_row_group_rows"
    try groupsOf(Seq(batch(0, n)), None) shouldBe Seq(n.toLong)
    finally sys.props.remove(OptimizerOptions.PropertyName)
  }

end LogRowGroupsTest
