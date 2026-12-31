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

import wvlet.lang.engine.vector.PType
import wvlet.lang.lstore.LogValue.*
import wvlet.uni.cloud.parquet.Parquet
import wvlet.uni.test.UniTest

class PartitionSetsTest extends UniTest:
  private val columns = Seq(0 -> PType.Int64, 1 -> PType.Str, 2 -> PType.Float64, 3 -> PType.Bool)

  private def file(i: Int): DataFile = DataFile(
    s"data/f${i}.parquet",
    10L + i,
    100L + i,
    Seq(
      ColumnStats(0, LongValue(i * 10L), LongValue(i * 10L + 9), 0),
      ColumnStats(1, StringValue(s"a${i}"), NullValue, 2),
      ColumnStats(2, DoubleValue(i.toDouble), DoubleValue(i + 0.5), 1)
    )
  )

  test("should read back the entries it writes, with their row numbers") {
    val files = (0 until 5).map(file)
    val bytes = PartitionSets.encode("1.0.0", 2, columns, files)
    PartitionSets.decode(bytes, 2) shouldBe
      files.zipWithIndex.map((f, n) => n -> PartitionRow(f, 2))
  }

  test("should merge the statistics of its files into the pointer") {
    val files = (0 until 3).map(file)
    val p     = PartitionSets.pointer(
      "partition_sets/t/1.parquet",
      Array[Byte](1, 2),
      columns.map(_._1),
      files
    )
    p.count shouldBe 3
    p.rows shouldBe 33L
    p.stats shouldBe
      Seq(
        ColumnStats(0, LongValue(0), LongValue(29), 0),
        ColumnStats(1, StringValue("a0"), NullValue, 6),
        ColumnStats(2, DoubleValue(0.0), DoubleValue(2.5), 3)
      )
    PartitionSets.merge(Seq(0), Nil) shouldBe Nil
  }

  test("should skip row groups whose statistics can't match, keeping row numbers") {
    val files = (0 until 200).map(file)
    val bytes = PartitionSets.encode("1.0.0", 1, columns, files, rowGroupSize = Some(1024))
    val all   = PartitionSets.decode(bytes, 1)
    all.size shouldBe 200
    val predicate = Seq(ColumnRange(0, LongValue(1500), LongValue(1519)))
    PartitionSets.decode(bytes, 1, predicate).map(_._1) shouldBe Seq(150, 151)
    // The same without the pages of the first row group, which only a read of it notices
    val groups  = Parquet.open(bytes).rowGroups
    val damaged = bytes.clone()
    (4 until groups(1).columns.map(_.startOffset).min.toInt).foreach(damaged(_) = 0)
    intercept[Exception](PartitionSets.decode(damaged, 1))
    PartitionSets.decode(damaged, 1, predicate).map(_._1) shouldBe Seq(150, 151)
  }

  test("should check the footer and checksum against the pointer") {
    val files = (0 until 2).map(file)
    val bytes = PartitionSets.encode("1.0.0", 1, columns, files)
    val p     = PartitionSets.pointer("partition_sets/t/1.parquet", bytes, columns.map(_._1), files)
    PartitionSets.check(bytes, p, "1.0.0", 1, columns) shouldBe None
    PartitionSets.check(bytes, p, "2.0.0", 1, columns).get shouldContain "is of table 1.0.0"
    PartitionSets.check(bytes, p, "1.0.0", 2, columns).get shouldContain "schema version 1"
    PartitionSets.check(bytes, p.copy(count = 3), "1.0.0", 1, columns).get shouldContain "2 rows"
    PartitionSets.check(bytes, p.copy(checksum = 0), "1.0.0", 1, columns).get shouldContain
      "checksum"
    PartitionSets.check(bytes, p, "1.0.0", 1, columns :+ (4 -> PType.Int64)).get shouldContain
      "no column c4_min"
  }

  test("should encode an AttachPartitionSet pointer in the log") {
    val op = CatalogOp.AttachPartitionSet(
      LogId(3, 0, 1),
      2,
      PartitionSet(
        "partition_sets/3.0.1/x.parquet",
        4,
        40,
        123L,
        Seq(ColumnStats(0, LongValue(1), NullValue, 0))
      )
    )
    CatalogCodec.decode(CatalogCodec.encode(op)) shouldBe op
    op.opName shouldBe "attach_partition_set"
  }

end PartitionSetsTest
