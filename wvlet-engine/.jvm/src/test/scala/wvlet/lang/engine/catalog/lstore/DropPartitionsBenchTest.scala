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
import wvlet.lang.lstore.LogValue.*
import wvlet.lang.lstore.MemoryObjectStore
import wvlet.lang.lstore.ObjectLogStorage
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.test.UniTest

import java.util.concurrent.ConcurrentLinkedQueue
import scala.jdk.CollectionConverters.*

/**
  * Drops one table of many files next to ten others, and measures the cleanup of its catalog
  * entries while another client commits one file per transaction to the other tables. The data
  * files don't exist, so no data file is deleted. The object store is in memory with simulated
  * request latency. Runs only with the marker file `target/drop-partitions-bench`, whose
  * `key=value` lines set `cases` (`dropped:other` file counts, comma separated), `set_files`,
  * `idle_ms`, `get_ms`, `put_ms`, `delete_ms`, and `list_ms`; `trace=1` adds who sent the requests.
  * Writes `target/drop-partitions-bench.txt`
  */
class DropPartitionsBenchTest extends UniTest:
  private val marker  = IOPath.parse("target/drop-partitions-bench")
  private val columns = Seq(0 -> PType.Int64, 1 -> PType.Int64)

  private lazy val conf: Map[String, String] =
    String(FileSystem.readBytes(marker), "UTF-8")
      .linesIterator
      .filter(_.contains('='))
      .map(l => l.takeWhile(_ != '=').trim -> l.dropWhile(_ != '=').drop(1).trim)
      .toMap

  private def num(key: String, default: Long): Long = conf.get(key).fold(default)(_.toLong)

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

  @volatile
  private var slow = false

  // Requests by name, folder, and sender, and how often each partition set was read
  private val traced = java.util.concurrent.ConcurrentHashMap[String, Integer]()
  private val reads  = java.util.concurrent.ConcurrentHashMap[String, Integer]()

  private def trace(name: String, uri: String): Unit =
    val path   = uri.stripPrefix("s3://bucket/db/")
    val folder = path.takeWhile(_ != '/')
    if folder == "partition_sets" && name == "get" then
      reads.merge(path, 1, _ + _)
    val frames = Thread
      .currentThread()
      .getStackTrace
      .map(f => s"${f.getClassName.split('.').last}.${f.getMethodName}")
      .filter(f =>
        Seq("CatalogExpiry", "CatalogOrphans", "CatalogTruncation", "CatalogRoots", "Committer")
          .exists(f.startsWith)
      )
    traced.merge(s"${name} ${folder} <- ${frames.take(3).mkString(" < ")}", 1, _ + _)

  private def newStore() =
    new MemoryObjectStore(beforeRequest =
      (name, uri) =>
        if slow then
          trace(name, uri.toString)
          Thread.sleep(
            name match
              case "delete" =>
                num("delete_ms", 20)
              case "list" =>
                num("list_ms", 40)
              case n if n.startsWith("put") =>
                num("put_ms", 25)
              case _ =>
                num("get_ms", 15)
          )
    )

  private def committed(r: CommitResult): Unit =
    r.isInstanceOf[CommitResult.Committed] shouldBe true

  test("should report what dropping a table with many partitions costs") {
    if !FileSystem.exists(marker) then
      skip("Create target/drop-partitions-bench to run")
    val out = StringBuilder()
    for c <- conf("cases").split(",") do
      val Array(dropped, other) = c.trim.split(":").map(_.toLong)
      slow = false
      val store   = newStore()
      val storage =
        new ObjectLogStorage(store, ObjectUri.parse("s3://bucket/db"), LogCatalog.parallelCalls)
      val catalog = LogCatalog.create(storage)
      val tables  = (0 to 10).map { i =>
        committed(
          catalog.commit(
            Seq(CreateTable(s"t${i}", Seq(ColumnDef("time", "long"), ColumnDef("k", "long"))))
          )
        )
        catalog.latest.tableId(s"t${i}").get
      }
      // Table 0 is dropped; the ten others share the other files
      var next = 0L
      for (t, i) <- tables.zipWithIndex do
        val n =
          if i == 0 then
            dropped
          else
            other / 10
        (0L until n by num("set_files", 10000)).foreach { from =>
          val size  = (n - from).min(num("set_files", 10000))
          val files = (next until next + size).map(file)
          val bytes = PartitionSets.encode(t.toString, 1, columns, files)
          val path  = s"partition_sets/${t}/${from}.parquet"
          storage.putIfAbsent(path, bytes)
          committed(
            catalog.commit(
              Seq(AttachPartitionSet(t, 1, PartitionSets.pointer(path, bytes, Seq(0, 1), files)))
            )
          )
          next += size
        }
      catalog.compact()
      def sets(t: LogId): Int = store.keys.count(_.contains(s"/partition_sets/${t}/"))
      val setsBefore          = sets(tables(0))
      val live                =
        store.keys.filter(k => tables.tail.exists(t => k.contains(s"/partition_sets/${t}/"))).toSet
      // Later passes rely on what an earlier one checked
      if conf.contains("warm") then
        catalog.expire(Some(RetentionPolicy(days = 3.0, versions = 1, droppedDays = 3.0)))
      slow = true

      val latencies = ConcurrentLinkedQueue[(Long, Double)]()
      @volatile
      var stopped = false
      val writer  = Thread(() =>
        var i = 1L << 40
        while !stopped do
          val start = System.nanoTime()
          val r     = catalog.commit(Seq(AddFiles(tables(1 + (i % 10).toInt), 1, Seq(file(i)))))
          if r.isInstanceOf[CommitResult.Committed] then
            latencies.add(start -> (System.nanoTime() - start) / 1e6)
          i += 1
      )
      writer.setDaemon(true)
      writer.start()
      out ++=
        f"dropped ${dropped}%8d, other ${other}%8d (${setsBefore} and ${live
            .size} partition sets)\n"

      def phase(name: String)(body: => Unit): Unit =
        latencies.clear()
        traced.clear()
        reads.clear()
        store.resetRequests()
        val start = System.nanoTime()
        body
        val ms   = (System.nanoTime() - start) / 1e6
        val reqs = store.requests.toSeq.sortBy(_._1).map((k, v) => s"${k} ${v}").mkString(", ")
        val l    = latencies.asScala.toSeq.map(_._2).sorted
        def p(q: Double) =
          if l.isEmpty then
            Double.NaN
          else
            l(((l.size - 1) * q).round.toInt)
        out ++=
          f"  ${name}%-8s ${ms}%8.0f ms; writer: ${l.size}%4d commits, p50 ${p(0.5)}%6.0f, p99 ${p(
              0.99
            )}%6.0f, max ${p(1)}%6.0f ms; requests with the writer's: ${reqs}\n"
        if conf.contains("trace") then
          val times = reads.values.asScala.toSeq.map(_.intValue)
          out ++=
            s"    ${reads.size} partition sets read, ${times.sum} times, at most ${times
                .maxOption
                .getOrElse(0)} each\n"
          traced
            .asScala
            .toSeq
            .sortBy(-_._2)
            .take(25)
            .foreach((k, n) => out ++= f"    ${n}%6d ${k}\n")
        FileSystem.writeString(IOPath.parse("target/drop-partitions-bench.txt"), out.toString)
      end phase

      phase("idle")(Thread.sleep(num("idle_ms", 4000)))
      phase("drop")(committed(catalog.commit(Seq(DropTable(tables(0))))))
      phase("compact")(catalog.compact())
      phase("expire")(
        catalog.expire(
          Some(RetentionPolicy(days = 3.0, versions = 1, droppedDays = 3.0)),
          System.currentTimeMillis() + 10L * 24 * 3600 * 1000
        )
      )
      stopped = true
      writer.join()
      slow = false
      sets(tables(0)) shouldBe 0
      // Compaction adds sets for the writer's files, and no live set may be gone
      (live -- store.keys) shouldBe Set.empty
      LogCatalog.open(storage).latest.tableId("t0") shouldBe None
    end for
    info(out.toString)
  }

end DropPartitionsBenchTest
