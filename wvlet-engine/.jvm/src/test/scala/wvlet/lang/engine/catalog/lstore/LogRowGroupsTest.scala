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
import wvlet.lang.engine.catalog.IcebergWriter
import wvlet.lang.engine.catalog.ParquetSource
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.vector.*
import wvlet.lang.lstore.MemoryObjectStore
import wvlet.uni.test.UniTest

/** The row groups of a warehouse's data files (`warehouse_row_group_rows`) */
class LogRowGroupsTest extends UniTest:
  private val limit = DataFileWriter.RowGroupRows

  // More bytes per row than the smallest row group has at the limit
  private val longs = 4

  // Rows `from` until `until` of `longs` increasing columns, and of `flags` columns of two values
  private def batch(from: Int, until: Int, flags: Int = 0): Batch = Batch(
    Array.tabulate[Vec](longs + flags) { c =>
      LongVec(
        PType.Int64,
        Array.tabulate(until - from) { i =>
          if c < longs then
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
  private def groupsOf(
      batches: Seq[Batch],
      folder: String = "target/engine-lstore-row-groups"
  ): Seq[Long] =
    val root   = s"${folder}/${System.nanoTime()}"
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

  private def checkGroups(groups: Seq[Long], rows: Long): Unit =
    groups.sum shouldBe rows
    (groups.size > 1) shouldBe true
    groups
      .init
      .foreach { n =>
        if n < limit * 0.75 || n > limit * 1.5 then
          fail(s"Row groups of ${groups} rows, not of about ${limit}")
      }

  test("end row groups at about the row limit") {
    val rows = 4 * limit
    checkGroups(groupsOf(Seq(batch(0, rows))), rows)
    // As operators yield them
    checkGroups(groupsOf((0 until rows by 4096).map(i => batch(i, i + 4096))), rows)
  }

  test("end row groups at about the row limit with columns of few values") {
    val rows = 6 * limit
    checkGroups(groupsOf((0 until rows by 65536).map(i => batch(i, i + 65536, 8))), rows)
  }

  test("write larger row groups on an object store") {
    LogDatabases.setStore("s3://row-groups", MemoryObjectStore())
    val n = 3 * limit
    groupsOf(Seq(batch(0, n)), "s3://row-groups/db") shouldBe Seq(n.toLong)
  }

  test("write one row group for few rows, or with warehouse_row_group_rows off") {
    groupsOf(Seq(batch(0, 0), batch(0, 10))) shouldBe Seq(10L)
    val n = 3 * limit
    sys.props(OptimizerOptions.PropertyName) = "warehouse_row_group_rows"
    try groupsOf(Seq(batch(0, n))) shouldBe Seq(n.toLong)
    finally sys.props.remove(OptimizerOptions.PropertyName)
  }

  test("write small row groups for long lists only") {
    val schema = Schema(IndexedSeq(Field("v", PType.ListT(PType.Float64))))
    val random = scala.util.Random(1)

    def groupBytes(length: Int, rows: Int, limit: Int = limit): Seq[Long] =
      // Mostly NULL, as in a table with few embeddings yet
      val lists =
        Array.tabulate[AnyRef](rows)(i =>
          if i % 5 != 0 then
            null
          else
            Seq.fill(length)(random.nextDouble())
        )
      val nulls = lists.map(_ == null)
      val b     = Batch(Array[Vec](ObjVec(PType.ListT(PType.Float64), lists, nulls)), rows)
      val out   = java.io.ByteArrayOutputStream()
      DataFileWriter.writeParquet(out, schema, Iterator(b.slice(0, 1), b), Seq(1, 2), limit)
      val f = wvlet.uni.cloud.parquet.Parquet.open(out.toByteArray)
      try
        f.numRows shouldBe rows + 1L
        f.rowGroups.map(_.columns.map(_.totalCompressedSize).sum)
      finally
        f.close()

    val max    = DataFileWriter.LongListRowGroupBytes
    val rows   = (max * 5 / 2 / (512 * 8)).toInt * 5
    val groups = groupBytes(512, rows)
    groups.size shouldBe 3
    groups.foreach(b => (b < max * 5 / 4) shouldBe true)
    groupBytes(64, rows * 2).size shouldBe 1
    // With warehouse_row_group_rows off
    groupBytes(512, rows, Int.MaxValue).size shouldBe 1
  }

  test("end row groups at the same size in every kind of file") {
    val max = DataFileWriter.MaxRowGroupBytes
    DataFileWriter.writeOptionsOf(Map("compression" -> "zstd")).rowGroupSize shouldBe max
    for replaced <- Seq(None, Some(Nil), Some(Seq("a.parquet"))) do
      IcebergWriter.openReplace(replaced)(_.writeOptions.rowGroupSize) shouldBe max
  }

  test("know the range of a floating-point column over the files") {
    val root            = s"target/engine-lstore-row-groups/${System.nanoTime()}"
    val schema          = Schema(IndexedSeq(Field("x", PType.Float64), Field("y", PType.Float64)))
    def of(xs: Double*) = DoubleVec(xs.toArray, null)
    def table: LogTable = w.table("t").asInstanceOf[LogTable]
    lazy val w          = new LogWarehouse(root, LogWarehouse.openOrCreate(root))
    w.replace("t", schema, Seq(Batch(Array[Vec](of(1.5, -2.5), of(1.0, 2.0)), 2)))
    w.append("t", schema, Seq(Batch(Array[Vec](of(7.0), of(Double.NaN)), 1)))
    // Only NULLs in x
    w.append("t", schema, Seq(Batch(Array[Vec](DoubleVec(Array(0.0), Array(true)), of(3.0)), 1)))
    w.refresh()
    table.realRange("x") shouldBe Some((-2.5, 7.0))
    // A file with a NaN has no statistics
    table.realRange("y") shouldBe None
    table.columnRange("x") shouldBe None
  }

  test("write rows of any size with any row limit") {
    val schema = Schema(IndexedSeq(Field("s", PType.Str)))
    val large  = "x" * 20000
    val b      = Batch(Array[Vec](StrVec(Array.fill(1024)(large), null)), 1024)
    for limit <- Seq(1, 100000) do
      val out = java.io.ByteArrayOutputStream()
      DataFileWriter.writeParquet(out, schema, Iterator.fill(20)(b), Seq(1), limit)
      val f = wvlet.uni.cloud.parquet.Parquet.open(out.toByteArray)
      try f.numRows shouldBe 20 * 1024L
      finally f.close()
  }

end LogRowGroupsTest
