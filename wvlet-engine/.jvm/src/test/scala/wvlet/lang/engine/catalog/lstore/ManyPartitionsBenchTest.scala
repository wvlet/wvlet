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

import wvlet.lang.engine.catalog.lstore.CatalogOp.*
import wvlet.lang.engine.vector.PType
import wvlet.lang.lstore.CommitResult
import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.LogValue.*
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

/**
  * Open time, heap, lookup, and drop of one table with many data files, listed in partition sets,
  * one file per commit, or one file per commit at random among another table's commits (`mixed`,
  * whose file ids compress worst). Catalog entries only: no data file exists. Runs only with the
  * marker file `target/many-partitions-bench`, whose `key=value` lines set `sets`, `inline`, and
  * `mixed` (file counts, comma separated) and `set_files` (files per partition set, default 10000).
  * Writes `target/many-partitions-bench.txt`
  */
class ManyPartitionsBenchTest extends UniTest:
  private val marker  = IOPath.parse("target/many-partitions-bench")
  private val columns = Seq(0 -> PType.Int64, 1 -> PType.Int64)

  // Column 0 ascends with the file number, as a time does
  private def file(i: Long): DataFile = DataFile(
    f"data/1.0.0/${i}%026d-0.parquet",
    1000,
    1L << 20,
    Seq(
      ColumnStats(0, LongValue(i * 10), LongValue(i * 10 + 9), 0),
      ColumnStats(1, LongValue(i % 97), LongValue(i % 97 + 1000), 0)
    ),
    Some(i & 0xffffffffL)
  )

  private def timed[A](body: => A): (A, Double) =
    val start = System.nanoTime()
    val a     = body
    (a, (System.nanoTime() - start) / 1e6)

  private def heapMB(): Double =
    (1 to 3).foreach { _ =>
      System.gc()
      Thread.sleep(100)
    }
    val rt = Runtime.getRuntime
    (rt.totalMemory() - rt.freeMemory()) / 1e6

  private def bytesUnder(storage: LogStorage, prefix: String): Long =
    storage.listInfo(prefix).flatMap(_._2).map(_.size).sum

  private def seqOf(r: CommitResult): Long =
    r match
      case CommitResult.Committed(seq) =>
        seq
      case other =>
        fail(s"not committed: ${other}")

  test("should report the cost of a table with many partitions") {
    if !FileSystem.exists(marker) then
      skip("Create target/many-partitions-bench to run")
    val conf =
      String(FileSystem.readBytes(marker), "UTF-8")
        .linesIterator
        .filter(_.contains('='))
        .map(l => l.takeWhile(_ != '=').trim -> l.dropWhile(_ != '=').drop(1).trim)
        .toMap
    def counts(key: String) =
      conf.getOrElse(key, "").split(",").map(_.trim).filter(_.nonEmpty).map(_.toLong).toSeq
    val setFiles = counts("set_files").headOption.getOrElse(10000L)
    val out      = StringBuilder()
    for
      (kind, ns) <- Seq("sets", "inline", "mixed").map(k => k -> counts(k))
      n          <- ns
    do
      val storage = LogDatabases.storage(
        s"target/many-partitions/${kind}-${n}-${System.nanoTime()}"
      )
      val catalog = LogCatalog.create(storage)
      seqOf(
        catalog.commit(
          Seq(CreateTable("t", Seq(ColumnDef("time", "long"), ColumnDef("k", "long"))))
        )
      )
      val t = catalog.latest.tableId("t").get
      seqOf(catalog.commit(Seq(CreateTable("u", Seq(ColumnDef("time", "long"))))))
      val u   = catalog.latest.tableId("u").get
      val rnd = scala.util.Random(1)

      val (_, writeMs) = timed {
        if kind == "sets" then
          (0L until n by setFiles).foreach { from =>
            val files = (from until (from + setFiles).min(n)).map(file)
            val bytes = PartitionSets.encode(t.toString, 1, columns, files)
            val path  = s"partition_sets/${t}/${from}.parquet"
            storage.putIfAbsent(path, bytes)
            seqOf(
              catalog.commit(
                Seq(AttachPartitionSet(t, 1, PartitionSets.pointer(path, bytes, Seq(0, 1), files)))
              )
            )
          }
        else
          (0L until n)
            .grouped(5000)
            .foreach { is =>
              catalog
                .commitAll(
                  is.flatMap { i =>
                    val other =
                      if kind == "mixed" then
                        Seq.fill(rnd.nextInt(3))(AddFiles(u, 1, Seq(DataFile("data/u", 1, 1))))
                      else
                        Nil
                    (other :+ AddFiles(t, 1, Seq(file(i)))).map(op => catalog.transaction(Seq(op)))
                  }
                )
                .foreach(seqOf)
            }
      }
      val logBytes       = bytesUnder(storage, "log/")
      val (_, compactMs) = timed(catalog.compact())

      val before           = heapMB()
      val (opened, openMs) = timed(LogCatalog.open(storage))
      val heap             = heapMB() - before
      val at               = LongValue(n * 5)
      val (hit, lookupMs)  = timed(opened.latest.files(t, Seq(ColumnRange(0, at, at))))
      hit.map(_._2.file.path) shouldBe Seq(file(n / 2).path)
      val (_, again) = timed(opened.latest.files(t, Seq(ColumnRange(0, at, at))))
      // One day of a merge: replace 100 neighbouring files by one
      val retired = opened
        .latest
        .files(t, Seq(ColumnRange(0, LongValue(0), LongValue(999))))
        .map(_._1)
      retired.size shouldBe 100
      val (_, mergeMs) = timed(
        seqOf(opened.commit(Seq(RetireFiles(t, retired), AddFiles(t, 1, Seq(file(n))))))
      )
      val (_, againMs) = timed(opened.compact())
      val beforeDrop   = bytesUnder(storage, "log/")
      val (_, dropMs)  = timed(seqOf(opened.commit(Seq(DropTable(t)))))
      val dropBytes    = bytesUnder(storage, "log/") - beforeDrop
      opened.latest.tableId("t") shouldBe None
      def mb(b: Long) = b / 1e6
      out ++=
        f"${kind}%-6s ${n}%9d files: write ${writeMs / 1000}%7.1f s, log ${mb(
            logBytes
          )}%7.1f MB, sets ${mb(bytesUnder(storage, "partition_sets/"))}%7.1f MB, segments ${mb(
            bytesUnder(storage, "segments/")
          )}%7.1f MB, compact ${compactMs /
            1000}%6.1f s, open ${openMs}%8.0f ms, heap ${heap}%7.1f MB, lookup ${lookupMs}%6.1f / ${again}%6.1f ms, merge ${mergeMs}%6.1f ms, compact again ${againMs}%7.0f ms, drop ${dropMs}%6.1f ms ${dropBytes}%d bytes\n"
      FileSystem.writeString(IOPath.parse("target/many-partitions-bench.txt"), out.toString)
    end for
    info(out.toString)
  }

end ManyPartitionsBenchTest
