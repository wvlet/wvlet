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

import wvlet.uni.test.UniTest

class AvroWriterTest extends UniTest:
  private val schema = AvroType.Record(
    "r",
    Seq(AvroField("a", AvroType.LongT, 1), AvroField("b", AvroType.StringT, 2))
  )

  private def write(rows: Seq[Seq[Any]]): Array[Byte] = AvroWriter.write(
    schema,
    Seq("k" -> "v"),
    rows
  )

  test("should write equal files for equal records, so racing exports of a version match") {
    val rows = Seq(Seq(1L, "x"), Seq(2L, "y"))
    write(rows).toSeq shouldBe write(rows).toSeq
    write(Seq.empty).toSeq shouldBe write(Seq.empty).toSeq
  }

  test("should end each block with the file's sync marker") {
    val bytes = write(Seq(Seq(1L, "x")))
    val other = write(Seq(Seq(2L, "x")))
    bytes.takeRight(16).toSeq shouldNotBe other.takeRight(16).toSeq
    // The marker also ends the header, which is all of a file without records
    val header = write(Seq.empty).length
    bytes.slice(header - 16, header).toSeq shouldBe bytes.takeRight(16).toSeq
  }
