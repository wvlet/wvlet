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
import wvlet.lang.lstore.LogFileInfo
import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.LogValue.*
import wvlet.uni.test.UniTest

import java.util.concurrent.atomic.AtomicInteger

/**
  * What a root costs on a large catalog when small commits come before it: the time, requests, and
  * bytes of each of 8 roots in a row, beside the time of the commits between them. Catalog entries
  * only: no data file exists. Runs with `WVLET_ROOT_COST_BENCH=<tables>x<files per table>x<tables
  * that the commits go around>,...`; the commits between two roots are `WVLET_ROOT_COST_COMMITS`
  * (256), and each request takes `WVLET_ROOT_COST_DELAY_MS` more (0), as on an object store
  */
class RootCostBenchTest extends UniTest:
  private def file(i: Long): DataFile = DataFile(
    f"data/1.0.0/${i}%026d-0.parquet",
    1000,
    1L << 20,
    (0 until 8).map(c => ColumnStats(c, LongValue(i * 10 + c), LongValue(i * 10 + 9 + c), 0)),
    Some(i & 0xffffffffL)
  )

  private class SlowStorage(inner: LogStorage, delayMillis: Long) extends LogStorage:
    val requests = AtomicInteger(0)

    private def request[A](body: => A): A =
      requests.incrementAndGet()
      if delayMillis > 0 then
        Thread.sleep(delayMillis)
      body

    override def read(path: String): Option[Array[Byte]]                = request(inner.read(path))
    override def putIfAbsent(path: String, bytes: Array[Byte]): Boolean = request(
      inner.putIfAbsent(path, bytes)
    )

    override def list(prefix: String, after: Option[String], limit: Int): Seq[String] = request(
      inner.list(prefix, after, limit)
    )

    override def put(path: String, bytes: Array[Byte]): Unit = request(inner.put(path, bytes))
    override def delete(path: String): Unit                  = request(inner.delete(path))
    override def info(path: String): Option[LogFileInfo]     = request(inner.info(path))
    override def listInfo(prefix: String): Seq[(String, Option[LogFileInfo])] = inner.listInfo(
      prefix
    )

  end SlowStorage

  private def bytesUnder(storage: LogStorage, prefix: String): Long =
    storage.listInfo(prefix).flatMap(_._2).map(_.size).sum

  private def timed(body: => Any): Double =
    val start = System.nanoTime()
    body
    (System.nanoTime() - start) / 1e6

  test("should report the cost of a root on large catalogs") {
    val sizes = sys
      .env
      .getOrElse("WVLET_ROOT_COST_BENCH", skip("WVLET_ROOT_COST_BENCH isn't set"))
      .split(",")
      .map(_.trim.split("x").map(_.toInt))
    val commits = sys.env.get("WVLET_ROOT_COST_COMMITS").fold(256)(_.toInt)
    val delay   = sys.env.get("WVLET_ROOT_COST_DELAY_MS").fold(0L)(_.toLong)
    sizes.foreach { case Array(tables, files, hot) =>
      val storage = LogDatabases.storage(
        s"target/root-cost/${tables}x${files}-${System.nanoTime()}"
      )
      val loader  = LogCatalog.create(storage)
      val columns = (0 until 8).map(c => ColumnDef(s"c${c}", "long"))
      (0 until tables)
        .grouped(1000)
        .foreach(ts => loader.commit(ts.map(i => CreateTable(s"t${i}", columns))))
      val ids     = (0 until tables).map(i => loader.latest.tableId(s"t${i}").get)
      val setSize = 1000
      ids.foreach { t =>
        (0 until files by setSize).foreach { from =>
          val fs = (from until (from + setSize).min(files)).map(i => file(i.toLong))
          if fs.size < 100 then
            loader.commit(Seq(AddFiles(t, 1, fs)))
          else
            val bytes = PartitionSets.encode(t.toString, 1, (0 until 8).map(_ -> PType.Int64), fs)
            val path  = s"partition_sets/${t}/${from}.parquet"
            storage.putIfAbsent(path, bytes)
            loader.commit(
              Seq(AttachPartitionSet(t, 1, PartitionSets.pointer(path, bytes, 0 until 8, fs)))
            )
        }
      }
      loader.compact()
      val slow    = SlowStorage(storage, delay)
      val catalog = LogCatalog.open(slow)
      def size    =
        bytesUnder(storage, "segments/") + bytesUnder(storage, "partition_sets/") +
          bytesUnder(storage, "roots/")
      val rounds = (1 to 8).map { r =>
        val commitMs = timed(
          (0 until commits).foreach(i =>
            catalog.commit(Seq(AddFiles(ids(i % hot), 1, Seq(file(files + r * 1000L + i)))))
          )
        )
        val before   = size
        val asked    = slow.requests.get
        val rootMs   = timed(catalog.compact())
        val requests = slow.requests.get - asked
        (commitMs / commits, rootMs, size - before, requests)
      }
      // The first two rounds warm up
      val rs                      = rounds.drop(2)
      def median(xs: Seq[Double]) = xs.sorted.apply(xs.size / 2)
      val root                    = median(rs.map(_._2))
      val line                    =
        f"tables=${tables} files_per_table=${files} hot=${hot} delay=${delay} commits=${commits} " +
          f"commit_ms=${median(rs.map(_._1))}%.2f root_ms=${root}%.1f max_root_ms=${rs
              .map(_._2)
              .max}%.1f root_ms_per_commit=${root / commits}%.3f root_kb=${median(
              rs.map(_._3 / 1e3)
            )}%.0f requests=${median(rs.map(_._4.toDouble))}%.0f"
      info(line)
    }
  }

end RootCostBenchTest
