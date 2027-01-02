/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package wvlet.lang.engine

import wvlet.lang.engine.catalog.*
import wvlet.lang.engine.generated.DuckDB
import wvlet.lang.engine.vector.*
import wvlet.uni.test.UniTest

/** Binary columns of a Parquet file that DuckDB writes, with and without `binaryAsString` */
class ParquetBinaryColumnTest extends UniTest:
  private lazy val file: String =
    val path = s"target/parquet-binary/${System.nanoTime()}.parquet"
    java.nio.file.Files.createDirectories(java.nio.file.Path.of(path).getParent)
    val conn = DuckDB.connect()
    try
      val s = conn.createStatement()
      s.execute(
        s"copy (select 'ab'::blob as b, {'x': 'q'::blob} as s, ['z'::blob] as l union all " +
          s"select '\\xFF'::blob, {'x': null}, []) to '${path}'"
      )
    finally
      conn.close()
    path

  private def row(source: ParquetSource, i: Int): Seq[Any] =
    source.scan(ScanSpec()).next().row(i).toSeq

  private def blob(s: String): Blob = Blob.wrap(s.getBytes("UTF-8"))

  test("should read bytes without a string annotation as binary") {
    val s = ParquetSource("t", file)
    s.schema.types.take(2) shouldBe
      IndexedSeq(PType.BinaryT, PType.StructT(List("x" -> PType.BinaryT)))
    row(s, 0) shouldBe Seq(blob("ab"), Map("x" -> blob("q")), Seq(blob("z")))
    row(s, 1) shouldBe Seq(Blob.wrap(Array(0xff.toByte)), Map("x" -> null), Nil)
    // Their statistics are bytes, which a text filter must not be compared with
    s.canFilterOn("b") shouldBe false
    s.canRowFilterOn("b") shouldBe false
  }

  test("should read them as text with binaryAsString") {
    val s = ParquetSource("t", file, binaryAsString = true)
    s.schema.types.take(2) shouldBe IndexedSeq(PType.Str, PType.StructT(List("x" -> PType.Str)))
    row(s, 0) shouldBe Seq("ab", Map("x" -> "q"), Seq("z"))
    s.canRowFilterOn("b") shouldBe true
  }

end ParquetBinaryColumnTest
