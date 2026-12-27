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

import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.ReaderFuzzTest
import wvlet.lang.lstore.LogBatchCodec
import wvlet.lang.lstore.LogBranches
import wvlet.lang.lstore.MemoryLogStorage
import wvlet.lang.lstore.index.TextSegment
import wvlet.lang.lstore.index.VectorSegment
import wvlet.uni.cloud.parquet.ParquetException

import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.Paths
import scala.collection.immutable.ArraySeq
import scala.jdk.CollectionConverters.*

/** The files of an L-Store database. The changed files are those of the golden databases */
class LogFilesFuzzTest extends ReaderFuzzTest:

  private val database = Paths.get("spec/lstore/1.0-vector-indexes/db")

  private lazy val files: Seq[(String, Array[Byte])] =
    val s = Files.walk(database)
    try s
        .iterator()
        .asScala
        .filter(p => Files.isRegularFile(p) && Files.size(p) < 4000)
        .map(p => database.relativize(p).toString -> Files.readAllBytes(p))
        .toVector
        .sortBy(_._1)
    finally s.close()

  /** Up to `n` files under `folder`, of different sizes */
  private def filesOf(folder: String, n: Int = 12): Seq[Array[Byte]] =
    val found = files.filter(_._1.startsWith(folder)).map(_._2).sortBy(_.length)
    if found.isEmpty then
      fail(s"No file in ${folder}")
    found.indices.by(math.max(1, found.size / n)).map(found)

  // The number of the reader, then the file, whose checksum is made right
  private def fuzzFiles(target: String)(readers: (Array[Byte] => Any, Seq[Array[Byte]])*)(
      prepare: Array[Byte] => Array[Byte]
  ): Unit =
    readers.foreach((read, files) => files.foreach(f => read(prepare(f))))
    val seeds =
      for
        ((_, files), i) <- readers.zipWithIndex
        f               <- files
      yield i.toByte +: f
    fuzz(target).withSeedBytes(seeds*) { b =>
      if b.nonEmpty then
        val file = prepare(b.drop(1))
        bounded(file)(readers((b(0) & 0xff) % readers.size)._1(file))
    }

  private def loadSegment(bytes: Array[Byte]): Unit =
    val ref   = SegmentRef("s", PartitionSets.checksum(bytes), 1)
    val state = RootState(0, 0, 0, 0, ref, Map.empty, Nil)
    CatalogSegments.restore(CatalogSegments.load(state, _ => Some(bytes)), CatalogRelations())

  private def loadCommits(bytes: Array[Byte]): Unit = CatalogSegments.chunkRows(
    SegmentRef("s", PartitionSets.checksum(bytes), 1),
    _ => Some(bytes)
  )

  private def succeeds(read: Array[Byte] => Any)(b: Array[Byte]): Boolean =
    try
      read(b)
      true
    catch
      case _: WvletLangException =>
        false

  test("should end any log record, root, or segment in a value or an error") {
    val segments  = files.filter(_._1.startsWith("segments/")).map(_._2)
    val relations = segments.filter(succeeds(loadSegment))
    val commits   = segments.filter(succeeds(loadCommits))
    val indexes   = segments.filter(succeeds(FileIndex.decode))
    indexes.nonEmpty shouldBe true
    relations.nonEmpty shouldBe true
    commits.nonEmpty shouldBe true
    fuzzFiles("lstore-records")(
      (
        (b: Array[Byte]) =>
          LogBatchCodec
            .decode(b)
            .transactions
            .foreach { tx =>
              tx.operations.foreach(CatalogCodec.decode)
              tx.conditions.foreach(CatalogCodec.decode)
            },
        filesOf("log", 40)
      ),
      (CatalogRoots.decode, filesOf("roots/0")),
      (loadSegment, relations.take(12)),
      (loadCommits, commits.take(8)),
      (FileIndex.decode, indexes.take(8))
    )(sealedBytes)
  }

  test("should reject a value nested too deeply in a log record") {
    // An array that holds an array, and so on
    val head =
      LogBatchCodec.magic ++ Array[Byte](1, 0xa0.toByte, 0xa0.toByte, 0) ++
        Array(0x91, 0x95, 0xa0, 0xa0, 0x80, 0x90, 0x91, 0x92, 1).map(_.toByte)
    val e = intercept[WvletLangException] {
      LogBatchCodec.decode(
        sealedBytes(head ++ Array.fill(1000000)(0x91.toByte) ++ new Array[Byte](5))
      )
    }
    e.getMessage shouldContain "nests deeper"
  }

  test("should end any JSON record in a value or an error") {
    fuzzFiles("lstore-json")(
      (LogProtocol.decode(_, 1), filesOf("protocol")),
      (LogSubscriptions.decode, filesOf("subscriptions")),
      (StagedMerges.decode, filesOf("merges")),
      (WorkspaceMark.decode, filesOf("gc_marks")),
      (
        RetentionRecord.decode,
        files
          .collect {
            case (p, b) if p.startsWith("retention/0") =>
              b
          }
          .take(8)
      ),
      (
        IcebergExport.Exported.decode,
        files
          .collect {
            case (p, b) if p.endsWith("export.json") =>
              b
          }
          .take(4)
      ),
      (
        (b: Array[Byte]) =>
          val s = MemoryLogStorage()
          s.put("branches/dev/branch.json", b)
          LogBranches.read(s, "dev")
        ,
        files.collect {
          case (p, b) if p.startsWith("branches/dev/") && p.endsWith("branch.json") =>
            b
        }
      )
    )(identity)
  }

  test("should end any partition set in rows or an error") {
    val sets = files.filter(_._1.startsWith("partition_sets/")).map(_._2).take(10)
    // Loads the codecs, which takes memory once
    sets.foreach(PartitionSets.decode(_, 0))
    fuzz("lstore-partition-sets")
      .withMaxLength(8192)
      .withSeedBytes(sets*)
      .withExpectedCases {
        case _: WvletLangException =>
        case _: ParquetException   =>
      } { b =>
        bounded(b)(PartitionSets.decode(b, 0))
      }
  }

  test("should end any part of a footer index in a value or an error") {
    fuzz("lstore-footer-index")
      .withSeedBytes(footerParts*)
      .withExpectedCases {
        case _: IndexOutOfBoundsException | _: IllegalArgumentException | _: WvletLangException |
            _: ParquetException =>
      } { b =>
        if b.length > 2 then
          val rowGroups = (b(1) & 0xff) << (b(0) & 0x18)
          val in        = FooterIndex.Input(b, 2)
          bounded(b) {
            if (b(0) & 1) == 0 then
              FooterIndex.FileTable.decode(in, rowGroups)
            else
              val t = FooterIndex.ChunkTable.decode(in, rowGroups)
              (0 until math.min(rowGroups, 10)).foreach(t.chunk)
          }
      }
  }

  test("should not take memory for data files whose paths repeat a long one") {
    val file  = IndexedFooter("a" * (1 << 16), 1, ArraySeq.empty, IndexedSeq.empty)
    val out   = FooterIndex.FileTable.encode(IndexedSeq.fill(2000)(file))
    val bytes = out.toByteArray
    bounded(bytes)(
      intercept[IndexOutOfBoundsException](
        FooterIndex.FileTable.decode(FooterIndex.Input(bytes), 0)
      ).getMessage shouldContain "too long"
    )
  }

  // The parts of a real index, after a byte of their kind and one of their row groups
  private def footerParts: Seq[Array[Byte]] =
    val data    = Files.walk(Path.of("spec/tpch/data"))
    val footers =
      try data
          .iterator()
          .asScala
          .filter(_.toString.endsWith(".parquet"))
          .toVector
          .sorted
          .map(Files.readAllBytes)
          .filter(_.length < 1000000)
          .take(3)
          .flatMap { b =>
            val n   = b.length
            val len = (0 until 4).map(i => (b(n - 8 + i) & 0xff) << (8 * i)).reduce(_ | _)
            FooterIndex.footerOf("data/t/x-0.parquet", n, b.slice(n - 8 - len, n - 8))
          }
      finally data.close()
    footers.nonEmpty shouldBe true
    footers.flatMap { f =>
      val n = f.rowGroups.size.toByte
      (Array[Byte](0, n) ++ FooterIndex.FileTable.encode(IndexedSeq(f)).toByteArray) +:
        (0 until math.min(3, f.rowGroups.head.columns.size)).map(c =>
          Array[Byte](1, n) ++
            FooterIndex.ChunkTable.encode(f.rowGroups.map(_.columns(c))).toByteArray
        )
    }

  test("should end any index file in an index or an error") {
    val all = files.filter(_._1.startsWith("indexes/")).map(_._2)
    all.nonEmpty shouldBe true
    fuzz("lstore-index-files").withSeedBytes(all.take(12)*) { b =>
      bounded(b) {
        val s = MemoryLogStorage()
        s.put("indexes/x", b)
        TextSegment.read(s, "indexes/x").foreach(_.verify())
      }
      bounded(b) {
        val s = MemoryLogStorage()
        s.put("indexes/x", b)
        VectorSegment.read(s, "indexes/x").foreach(_.verify())
      }
      bounded(b)(FooterIndex.ofBytes("x", b))
    }
  }

end LogFilesFuzzTest
