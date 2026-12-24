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
  private val limit = DataFileWriter.RowGroupRows

  // Rows `from` until `until` of an increasing column, and of `flags` columns of two values
  private def batch(from: Int, until: Int, flags: Int = 0): Batch = Batch(
    Array.tabulate[Vec](flags + 1) { c =>
      LongVec(
        PType.Int64,
        Array.tabulate(until - from) { i =>
          if c == 0 then
            (from + i).toLong
          else
            ((from + i) / 7 % 2).toLong
        },
        null
      )
    },
    until - from
  )

  // The rows of each row group of the one data file of a table of `batches`
  private def groupsOf(batches: Seq[Batch]): Seq[Long] =
    val root   = s"target/engine-lstore-row-groups/${System.nanoTime()}"
    val schema = Schema(
      batches.head.columns.indices.map(c => Field(s"c${c}", PType.Int64)).toIndexedSeq
    )
    val w = new LogWarehouse(root, LogWarehouse.openOrCreate(root))
    w.replace("t", schema, batches)
    w.refresh()
    val table = w.table("t").asInstanceOf[LogTable]
    val ids   = table
      .scan(ScanSpec(columns = Some(Seq("c0"))))
      .flatMap(b => (0 until b.size).map(b.column(0).get(_).asInstanceOf[Long]))
    ids.sameElements(Iterator.range(0, batches.map(_.size).sum).map(_.toLong)) shouldBe true
    val f = ParquetSource("f", table.logFiles.head.path).openForScan(ScanSpec())
    try f.rowGroups.map(_.numRows)
    finally f.close()

  // `most`: how many times the limit a row group may have
  private def checkGroups(groups: Seq[Long], rows: Long, most: Double = 2.0): Unit =
    groups.sum shouldBe rows
    (groups.size > 1) shouldBe true
    groups
      .init
      .foreach { n =>
        if n < limit / 2 || n > limit * most then
          fail(s"Row groups of ${groups} rows, not of about ${limit}")
      }

  test("end row groups at about the row limit") {
    val rows = 4 * limit
    checkGroups(groupsOf(Seq(batch(0, rows))), rows)
    // As operators yield them
    checkGroups(groupsOf((0 until rows by 4096).map(i => batch(i, i + 4096))), rows)
  }

  test("end row groups at about the row limit with columns of few values") {
    // Their open pages, which uni counts unencoded, are most of the bytes, so the rows vary more
    val rows = 6 * limit
    checkGroups(groupsOf((0 until rows by 65536).map(i => batch(i, i + 65536, 8))), rows, 3.0)
  }

  test("write one row group for few rows, or with warehouse_row_group_rows off") {
    groupsOf(Seq(batch(0, 0), batch(0, 10))) shouldBe Seq(10L)
    val n = 3 * limit
    sys.props(OptimizerOptions.PropertyName) = "warehouse_row_group_rows"
    try groupsOf(Seq(batch(0, n))) shouldBe Seq(n.toLong)
    finally sys.props.remove(OptimizerOptions.PropertyName)
  }

end LogRowGroupsTest
