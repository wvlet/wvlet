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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.catalog.FooterText
import wvlet.uni.cloud.parquet.Parquet
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.Paths
import java.sql.DriverManager
import scala.collection.mutable
import scala.jdk.CollectionConverters.*

class FooterIndexTest extends UniTest:
  private val dir = Files.createDirectories(
    Paths.get("target/engine-footer-index", System.nanoTime().toString)
  )

  // Files under spec without a footer that the index can hold
  private val notIndexed = Set.empty[String]

  private def footerOf(path: String, file: Array[Byte]): Option[IndexedFooter] =
    val n   = file.length
    val len = (0 until 4).map(i => (file(n - 8 + i) & 0xff) << (8 * i)).reduce(_ | _)
    FooterIndex.footerOf(path, n, file.slice(n - 8 - len, n - 8))

  private def textOf(file: Array[Byte]): String =
    val f = Parquet.open(file)
    try FooterText.text(f.metadata)
    finally f.close()

  // Opens `bytes`, recording the offset and length of each read
  private def open(
      bytes: Array[Byte],
      reads: mutable.Buffer[(Long, Int)] = mutable.Buffer.empty
  ): FooterIndex =
    FooterIndex
      .open("test") { (offset, length) =>
        reads.synchronized(reads += offset -> length)
        Some(bytes.slice(offset.toInt, math.min(bytes.length.toLong, offset + length).toInt))
      }
      .get

  // Files of 16 columns and many row groups, as a large table has
  private lazy val wide: IndexedSeq[Array[Byte]] =
    val c = DriverManager.getConnection("jdbc:duckdb:")
    try
      (0 until 4).map { k =>
        val p    = dir.resolve(s"wide-${k}.parquet")
        val cols = (0 until 16)
          .map(i => s"(i * ${i + 7919} + ${k}) % 100003 as c${i}")
          .mkString(", ")
        c.createStatement()
          .execute(
            s"copy (select ${cols} from range(400000) t(i)) to '${p}' (format parquet, row_group_size 2048)"
          )
        try Files.readAllBytes(p)
        finally Files.delete(p)
      }
    finally
      c.close()
      Files.delete(dir)

  test("should give back the footers of every Parquet file under spec") {
    val s     = Files.walk(Paths.get("spec"))
    val files =
      try
        s.iterator()
          .asScala
          .filter(p => p.toString.endsWith(".parquet") && Files.isRegularFile(p))
          .toVector
          .sorted
      finally s.close()
    val (skipped, indexed) = files.partitionMap { p =>
      val bytes = Files.readAllBytes(p)
      scala.util.Try(footerOf(p.toString, bytes)).toOption.flatten match
        case Some(f) =>
          Right((f, textOf(bytes)))
        case None =>
          Left(p.toString)
    }
    skipped.filterNot(notIndexed) shouldBe Nil
    val index = open(FooterIndex.encode(indexed.map(_._1)))
    index.files.toMap shouldBe indexed.map((f, _) => f.path -> f.size).toMap
    indexed.foreach((f, expected) =>
      index.footer(f.path, f.size).map(FooterText.text) shouldBe Some(expected)
    )
    index.footer(indexed.head._1.path, indexed.head._1.size + 1) shouldBe None
    index.footer("data/none.parquet", 1) shouldBe None
  }

  test("should read only the blocks of the columns that a query needs, in few requests") {
    // Enough files that the blocks of other columns are worth skipping
    val copies  = 16
    val footers =
      for
        k      <- 0 until copies
        (b, i) <- wide.zipWithIndex
      yield footerOf(f"data/t/x-${k * wide.size + i}%03d.parquet", b).get
    val bytes = FooterIndex.encode(footers)
    val raw   =
      wide
        .map(b => (0 until 4).map(i => (b(b.length - 8 + i) & 0xff) << (8 * i)).reduce(_ | _))
        .sum * copies
    info(s"index: ${bytes.length} bytes, raw footers: ${raw} bytes")
    bytes.length < raw / 2 shouldBe true
    val reads = mutable.Buffer.empty[(Long, Int)]
    val index = open(bytes, reads)
    index.load(_ => Seq(9, 10, 12, 13))
    val loaded = reads.size
    info(s"read ${index.bytesRead} bytes in ${loaded} requests")
    loaded <= 4 shouldBe true
    index.bytesRead < bytes.length / 2 shouldBe true
    val g = index.footer(footers(2).path, footers(2).size).get.rowGroups.last
    Seq(9, 10, 12, 13).foreach(i =>
      g.columns(i).dataPageOffset shouldBe footers(2).rowGroups.last.columns(i).dataPageOffset
    )
    reads.size shouldBe loaded
    // Another column is read when it is asked for
    g.columns(15).numValues shouldBe footers(2).rowGroups.last.columns(15).numValues
    reads.size shouldBe loaded + 1
  }

  test("should find damaged bytes wherever they are") {
    val f     = footerOf("data/t/x-0.parquet", wide.head).get
    val bytes = FooterIndex.encode(Seq(f))
    Seq(0, 5, 20, bytes.length / 2, bytes.length - 1).foreach { at =>
      val bad = bytes.clone()
      bad(at) = (bad(at) ^ 1).toByte
      val e = intercept[WvletLangException] {
        FooterText.text(open(bad).footer(f.path, f.size).get)
      }
      e.statusCode shouldBe StatusCode.CORRUPTED_LOG_RECORD
    }
    intercept[WvletLangException](
      FooterText.text(open(bytes.dropRight(1)).footer(f.path, f.size).get)
    )
    FooterIndex.open("none")((_, _) => None) shouldBe None
  }

end FooterIndexTest
