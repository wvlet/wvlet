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

import wvlet.lang.engine.vector.*
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

class SourceDescriptorTest extends UniTest:
  private def reopened(s: TableSource): TableSource =
    val d = s.descriptor.getOrElse(fail(s"No descriptor of ${s.name}"))
    val o = SourceDescriptor.open(d)
    o.descriptor shouldBe Some(d)
    o

  test("should open a local Parquet source with its reading flags") {
    val s = ParquetSource(
      "t",
      "data/t",
      footerCache = true,
      declaredKeys = Seq(Seq("id")),
      folderFiles = false,
      partitionRowFilters = false,
      binaryAsString = true
    )
    val o = reopened(s).asInstanceOf[ParquetSource]
    o.footerCache shouldBe true
    o.folderFiles shouldBe false
    o.partitionRowFilters shouldBe false
    o.binaryAsString shouldBe true
    o.declaredKeys shouldBe Seq(Seq("id"))
    reopened(ParquetSource.ofFiles("t", "data/t", IndexedSeq("data/t/a.parquet")))
  }

  test("should keep each reading flag of a Parquet source apart from the others") {
    def flags(s: ParquetSource) = Seq(
      s.folderFiles,
      s.datasetFiles,
      s.partitionRowFilters,
      s.icebergRowGroups
    )
    Seq(
      ParquetSource("t", "data/t", folderFiles = false),
      ParquetSource("t", "data/t", datasetFiles = false),
      ParquetSource("t", "data/t", partitionRowFilters = false),
      ParquetSource("t", "data/t", icebergRowGroups = false)
    ).zipWithIndex
      .foreach { (s, off) =>
        val expected = Seq.tabulate(4)(_ != off)
        flags(s) shouldBe expected
        flags(reopened(s).asInstanceOf[ParquetSource]) shouldBe expected
        flags(s.reopened) shouldBe expected
      }
  }

  test("should open local text files and generated tables") {
    reopened(JsonSource("p", "spec/basic/person.json"))
    reopened(CsvSource("p", "spec/basic/people.csv"))
    reopened(CsvSource("p", "spec/basic/people.csv", texts = Seq(CsvText("age", "t"))))
    BenchmarkCatalogs.find("tpch.tiny.nation").foreach(reopened)
  }

  test("should hold absolute paths") {
    val relative = SourceDescriptor.absolute("data/t.parquet")
    relative.endsWith("/data/t.parquet") shouldBe true
    IOPath.parse(relative).isAbsolute shouldBe true
    SourceDescriptor.absolute("/data/t.parquet") shouldBe "/data/t.parquet"
    ParquetSource("t", "data/t.parquet")
      .descriptor
      .map(_.asInstanceOf[SourceDescriptor.Parquet].path) shouldBe Some(relative)
  }

  test("should open generated tables of known benchmark catalogs only") {
    BenchmarkCatalogs.table("TPCH", 0.01, "Nation").map(_.key) shouldBe
      BenchmarkCatalogs.find("tpch.tiny.nation").map(_.key)
    BenchmarkCatalogs.table("foo", 0.01, "nation") shouldBe None
  }

  test("should have no descriptor for data a path doesn't identify") {
    ParquetSource("t", "s3://bucket/t.parquet").descriptor shouldBe None
    JsonSource("p", "p.json", held = Some("[]".getBytes)).descriptor shouldBe None
    CsvSource("p", "p.csv", beforeRows = (_, _) => ()).descriptor shouldBe None
    MemTable("m", Schema(IndexedSeq(Field("x", PType.Int64))), Nil).descriptor shouldBe None
  }

end SourceDescriptorTest
