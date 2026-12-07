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
import wvlet.uni.test.UniTest

class SourceDescriptorTest extends UniTest:
  private def reopened(s: TableSource): TableSource =
    val d = s.descriptor.getOrElse(fail(s"No descriptor of ${s.name}"))
    val o = SourceDescriptor.open(d)
    o.key shouldBe s.key
    o.descriptor shouldBe Some(d)
    o

  test("should open a local Parquet source with its reading flags") {
    val s = ParquetSource(
      "t",
      "data/t",
      footerCache = true,
      declaredKeys = Seq(Seq("id")),
      folderFiles = false,
      partitionRowFilters = false
    )
    val o = reopened(s).asInstanceOf[ParquetSource]
    o.footerCache shouldBe true
    o.folderFiles shouldBe false
    o.partitionRowFilters shouldBe false
    o.declaredKeys shouldBe Seq(Seq("id"))
    reopened(ParquetSource.ofFiles("t", "data/t", IndexedSeq("data/t/a.parquet")))
  }

  test("should open local text files and generated tables") {
    reopened(JsonSource("p", "spec/basic/person.json"))
    reopened(CsvSource("p", "spec/basic/people.csv"))
    BenchmarkCatalogs.find("tpch.tiny.nation").foreach(reopened)
  }

  test("should have no descriptor for data a path doesn't identify") {
    ParquetSource("t", "s3://bucket/t.parquet").descriptor shouldBe None
    JsonSource("p", "p.json", held = Some("[]".getBytes)).descriptor shouldBe None
    CsvSource("p", "p.csv", beforeRows = (_, _) => ()).descriptor shouldBe None
    MemTable("m", Schema(IndexedSeq(Field("x", PType.Int64))), Nil).descriptor shouldBe None
  }

end SourceDescriptorTest
