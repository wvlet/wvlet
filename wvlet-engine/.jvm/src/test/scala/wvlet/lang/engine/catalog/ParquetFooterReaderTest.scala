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

import wvlet.uni.cloud.parquet.ByteSource
import wvlet.uni.cloud.parquet.Parquet
import wvlet.uni.cloud.parquet.ParquetFile
import wvlet.uni.cloud.parquet.format.FileMetaData
import wvlet.uni.cloud.parquet.format.Statistics
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.Paths
import java.sql.DriverManager
import scala.jdk.CollectionConverters.*
import scala.util.Random
import scala.util.Try

/** What a footer holds, as text: its arrays compare by reference */
object FooterText:
  def text(m: FileMetaData): String =
    def hex(b: Option[Array[Byte]]): String    = b.map(_.toVector.mkString(",")).toString
    def stats(s: Option[Statistics]): Seq[Any] = s
      .toSeq
      .flatMap { s =>
        Seq(hex(s.min), hex(s.max), s.copy(min = None, max = None))
      }
    val groups = m
      .rowGroups
      .map { g =>
        val chunks = g
          .columns
          .map(c =>
            (c.path.toVector, c.encodings.toVector, stats(c.statistics)).toString +
              c.copy(path = Nil, encodings = Nil, statistics = None)
          )
        s"${chunks.mkString("\n")} ${g.totalByteSize} ${g.numRows} ${g.ordinal} ${g
            .sortingColumns
            .toVector}"
      }
    s"${m.copy(rowGroups = Vector.empty)}\n${groups.mkString("\n")}"

end FooterText

class ParquetFooterReaderTest extends UniTest:
  import FooterText.text

  private def parquetFiles(root: String): Seq[Path] =
    val s = Files.walk(Paths.get(root))
    try
      s.iterator()
        .asScala
        .filter(p => p.toString.endsWith(".parquet") && Files.isRegularFile(p))
        .toVector
        .sorted
    finally s.close()

  // The footer's bytes with the 8 bytes of its length and the magic after it
  private def footerOf(file: Array[Byte]): (Int, Int) =
    val n   = file.length
    val len = (0 until 4).map(i => (file(n - 8 + i) & 0xff) << (8 * i)).reduce(_ | _)
    (n - 8 - len, len)

  private def uniText(file: Array[Byte]): Try[String] = Try {
    val f = Parquet.open(file)
    try text(f.metadata)
    finally f.close()
  }

  test("should decode the footers of every Parquet file under spec as uni does") {
    val files = parquetFiles("spec")
    (files.size > 20) shouldBe true
    val decoded = files.count { p =>
      val bytes      = Files.readAllBytes(p)
      val (off, len) = footerOf(bytes)
      val direct     = ParquetFooterReader.decode(bytes, off, len)
      direct.foreach(m => text(m) shouldBe uniText(bytes).get)
      if direct.isEmpty then
        debug(s"${p} is left to uni")
      direct.isDefined
    }
    // Real writers' files don't fall back
    decoded shouldBe files.size
  }

  test("should open a damaged footer as uni does, or leave it to uni") {
    val rnd   = Random(20261222)
    val files = parquetFiles("spec/tpch/data").map(Files.readAllBytes).filter(_.length < 300000)
    files.nonEmpty shouldBe true
    for i <- 0 until 3000 do
      val bytes      = files(i % files.size).clone()
      val (off, len) = footerOf(bytes)
      (0 to rnd.nextInt(3)).foreach(_ => bytes(off + rnd.nextInt(len)) = rnd.nextInt(256).toByte)
      Try(ParquetFooterReader.decode(bytes, off, len))
        .toOption
        .flatten
        .foreach(m => Try(text(m)).toOption shouldBe uniText(bytes).toOption)
  }

  test("should leave the wrong decimal bounds of old Arrow C++ versions to uni") {
    val file = Files.createTempDirectory("wvlet-footer").resolve("d.parquet")
    val c    = DriverManager.getConnection("jdbc:duckdb:")
    try c
        .createStatement()
        .execute(s"copy (select 1.27::decimal(38, 2) as d) to '${file}' (format parquet)")
    finally c.close()
    val bytes                   = Files.readAllBytes(file)
    def decoded(b: Array[Byte]) =
      val (off, len) = footerOf(b)
      ParquetFooterReader.decode(b, off, len)
    def hasBounds(m: FileMetaData) = m
      .rowGroups
      .head
      .columns
      .head
      .statistics
      .exists(_.min.isDefined)
    val m = decoded(bytes).get
    hasBounds(m) shouldBe true
    // The same file, written by another version
    val writer = m.createdBy.get
    val at     = String(bytes, "ISO-8859-1").lastIndexOf(writer)
    val old    = bytes.clone()
    "parquet-cpp version 1.5.1".padTo(writer.length, ' ').getBytes("UTF-8").copyToArray(old, at)
    decoded(old) shouldBe None
    val f = ParquetFooterReader.open(ByteSource.ofBytes(old))
    try
      f.metadata.createdBy.get shouldContain "parquet-cpp version 1.5.1"
      hasBounds(f.metadata) shouldBe false
    finally
      f.close()
  }

  test("should fail to read chunks past the end of a cut file with uni's error") {
    val file       = Files.readAllBytes(parquetFiles("spec/tpch/data").head)
    val (off, len) = footerOf(file)
    // The footer without most of the data before it
    val cut                                   = file.take(4) ++ file.drop(off)
    def failure(open: => ParquetFile): String =
      val f = open
      try intercept[Exception](f.readRowGroup(0)).getMessage
      finally f.close()
    val e = failure(ParquetFooterReader.open(ByteSource.ofBytes(cut)))
    e shouldContain "invalid range"
    e shouldBe failure(Parquet.open(cut))
  }

  test("should fail on a file that isn't Parquet with uni's error") {
    val bytes = "not a parquet file, only text".getBytes("UTF-8")
    val e     = intercept[Exception](ParquetFooterReader.open(ByteSource.ofBytes(bytes)))
    e.getMessage shouldBe uniText(bytes).failed.get.getMessage
  }

end ParquetFooterReaderTest
