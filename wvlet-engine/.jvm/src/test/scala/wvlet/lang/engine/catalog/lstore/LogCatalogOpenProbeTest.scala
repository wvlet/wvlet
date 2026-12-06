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
import wvlet.lang.lstore.LocalLogStorage
import wvlet.lang.lstore.LogValue.*
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

/**
  * Open time and heap of a catalog as its log grows: replaying the log, from a full root, and after
  * expiry truncated the log and wrote a root pruned under its horizon. Runs only with the marker
  * file `target/lstore-open-probe` holding the commit counts (e.g. `1000,10000`), and writes the
  * numbers to `target/lstore-open-probe.txt`
  */
class LogCatalogOpenProbeTest extends UniTest:
  private val marker = IOPath.parse("target/lstore-open-probe")

  private def heap(): Long =
    val rt = Runtime.getRuntime
    for _ <- 1 to 3 do
      System.gc()
    rt.totalMemory() - rt.freeMemory()

  private def timed[A](body: => A): (A, Long) =
    val start = System.nanoTime()
    val a     = body
    (a, (System.nanoTime() - start) / 1000000)

  private def stats(i: Int): Seq[ColumnStats] = (0 until 20).map(c =>
    ColumnStats(c, LongValue(i * 100L + c), LongValue(i * 100L + c + 99), 0)
  )

  test("should report open time and heap as the log grows") {
    if !FileSystem.exists(marker) then
      skip("Create target/lstore-open-probe with commit counts to run")
    val counts = String(FileSystem.readBytes(marker), "UTF-8").trim.split(",").map(_.trim.toInt)
    val out    = StringBuilder()
    // append: every commit adds a file that stays live. replace: every commit retires the table's
    // files and adds one (`save to`), so truncation prunes all but the last versions' files
    for
      workload <- Seq("append", "replace");
      n        <- counts
    do
      val root = s"target/lstore-open-probe-db/${workload}-${n}-${System.nanoTime()}"
      FileSystem.createDirectoryIfNotExists(IOPath.parse(root))
      val storage = LocalLogStorage(root)
      val c       = LogCatalog.create(storage)
      c.commit(Seq(CreateTable("t", (0 until 20).map(i => ColumnDef(s"c${i}", "long")))))
      val t             = c.latest.tableId("t").get
      def write(i: Int) =
        val add = AddFiles(t, 1, Seq(DataFile(s"data/t/f${i}.parquet", 10, 1000, stats(i))))
        if workload == "replace" then
          c.commit(Seq(RetireAll(t), add))
        else
          c.commit(Seq(add))
      for i <- 1 to n do
        write(i)
      val (_, compactMs) = timed(c.compact())
      def logBytes       =
        storage.list("log/", limit = Int.MaxValue).flatMap(storage.info).map(_.size).sum
      // The files of the latest root
      def rootBytes =
        c.root
          .toSeq
          .flatMap(r =>
            r.full.toSeq.flatMap(_.segments.map(_.path)) ++
              r.tables.values.flatMap(_.sets.map(_.set.path))
          )
          .distinct
          .flatMap(storage.info)
          .map(_.size)
          .sum
      val (beforeLog, beforeRoot) = (logBytes, rootBytes)
      // A few writes after the root, as a reader finds the log
      for i <- n + 1 to n + 10 do
        write(i)
      def measure(label: String, maxRoot: Long, log: Long, rootSize: Long, extra: String) =
        val base             = heap()
        val (opened, openMs) = timed(LogCatalog.open(storage, maxRootSeq = maxRoot))
        val used             = heap() - base
        out ++=
          f"${workload}%-7s commits ${n}%7d ${label}%-9s open ${openMs}%6d ms heap ${used / 1024 /
              1024}%5d MB log ${log / 1024}%7d KB root ${rootSize / 1024}%7d KB${extra}" +
            s" head ${opened.head}\n"
      measure("replay", 0L, beforeLog, beforeRoot, f" compact ${compactMs}%5d ms")
      measure("full root", Long.MaxValue, beforeLog, beforeRoot, "")
      // Expire keeping the last 10 versions, past the grace period: truncation and a pruned root
      val (e, expireMs) = timed(
        c.expire(Some(RetentionPolicy(0, 10)), System.currentTimeMillis() + 4L * 24 * 3600 * 1000)
      )
      measure(
        "truncated",
        Long.MaxValue,
        logBytes,
        rootBytes,
        f" expire ${expireMs}%5d ms batches deleted ${e.logBatches}"
      )
    end for
    FileSystem.writeBytes(
      IOPath.parse("target/lstore-open-probe.txt"),
      out.result().getBytes("UTF-8")
    )
    info(out.result())
  }

end LogCatalogOpenProbeTest
