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

import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.ReaderFuzzTest
import wvlet.uni.cloud.parquet.ByteSource
import wvlet.uni.cloud.parquet.ParquetException
import wvlet.uni.json.JSONParseException

import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.Paths
import scala.jdk.CollectionConverters.*

/** JSON, CSV, and Parquet files that a query reads */
class DataFilesFuzzTest extends ReaderFuzzTest:

  private def read(source: TextSource): Unit =
    val columns = source.schema.fields.indices.toSeq
    source
      .scan(ScanSpec())
      .foreach(b => (0 until b.size).foreach(i => columns.foreach(c => b.column(c).get(i))))

  // The file is on disk, so that it is read in parts
  private def withFile(name: String, bytes: Array[Byte])(body: String => Unit): Unit =
    val f = Files.write(folder.resolve(s"${Thread.currentThread().threadId}-${name}"), bytes)
    body(f.toString)

  private lazy val folder = Files.createDirectories(Paths.get("target/fuzz-files"))

  test("should end any JSON file in rows or an error") {
    val seeds = Seq(
      """{"a": 1, "b": "x", "c": [1, 2.5], "d": {"e": null}}
        |{"a": 2.5, "b": null, "c": [], "f": true}
        |{"a": 99999999999999999999, "b": "\u00e9\n"}""".stripMargin,
      """[{"a": 1}, {"a": "x"}]""",
      """{"a": {"b": [[1], [2, 3]]}}"""
    ).map(_.getBytes("UTF-8"))
    fuzz("json-file")
      .withSeedBytes(seeds*)
      .withExpectedCases {
        case _: WvletLangException =>
        case _: JSONParseException =>
      } { b =>
        withFile("x.json", b) { path =>
          bounded(b)(read(JsonSource("t", path, partBytes = 40)))
          bounded(b)(read(JsonSource("t", path, partBytes = 40, fromBytes = false)))
        }
      }
  }

  test("should end any CSV file in rows or an error") {
    val seeds = Seq(
      "a,b,c\n1,x,2024-01-01\n2,\"y,\"\"z\",\n,,\n",
      "a,a\r\n1.5,true\r\n99999999999999999999,\"line\nbreak\"\r\n"
    ).map(_.getBytes("UTF-8"))
    fuzz("csv-file").withSeedBytes(seeds*) { b =>
      withFile("x.csv", b)(path => bounded(b)(read(CsvSource("t", path, partBytes = 40))))
    }
  }

  test("should end any Parquet footer in a file or an error") {
    val folder = Files.walk(Path.of("spec/lstore/1.0-vector-indexes/db"))
    val files  =
      try folder
          .iterator()
          .asScala
          .filter(p => p.toString.endsWith(".parquet") && Files.size(p) < 4000)
          .toVector
          .sorted
          .take(6)
          .map(Files.readAllBytes)
      finally folder.close()
    files.nonEmpty shouldBe true
    files.foreach(f => ParquetFooterReader.open(ByteSource.ofBytes(f)))
    fuzz("parquet-footer")
      .withMaxLength(8192)
      .withSeedBytes(files*)
      .withExpectedCases {
        case _: WvletLangException =>
        case _: ParquetException   =>
      }(b => bounded(b)(ParquetFooterReader.open(ByteSource.ofBytes(b))))
  }

end DataFilesFuzzTest
