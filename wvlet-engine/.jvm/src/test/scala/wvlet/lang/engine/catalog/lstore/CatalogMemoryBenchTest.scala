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

import wvlet.lang.engine.vector.*
import wvlet.lang.lstore.MemoryObjectStore
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

/**
  * Reports the heap that a process which only follows a database keeps after many commits of
  * another one. Runs only with the marker file `target/catalog-memory-bench`, which holds the
  * numbers of commits, comma separated. Writes `target/catalog-memory-bench.txt`
  */
class CatalogMemoryBenchTest extends UniTest:
  private val marker = IOPath.parse("target/catalog-memory-bench")
  private val schema = Schema(IndexedSeq(Field("id", PType.Int64)))

  private def row(i: Int): Seq[Batch] = Seq(
    Batch(Array(LongVec(PType.Int64, Array(i.toLong), null)), 1)
  )

  // A root per 512 KB of log, so that few commits show what stays
  private def warehouse(c: LogCatalog, root: String): LogWarehouse =
    new LogWarehouse(root, c, compactionBytes = 512L * 1024)

  private def usedAfterGc(): Long =
    (0 until 3).foreach { _ =>
      System.gc()
      Thread.sleep(100)
    }
    val r = Runtime.getRuntime
    r.totalMemory() - r.freeMemory()

  private def rowsOf(w: LogWarehouse): Int =
    val r = w.catalog.relations
    Seq(r.partitions, r.tombstones, r.commits, r.changes).map(_.entries.map(_._2.size).sum).sum

  // The database's registry keeps the writer reachable, so only the follower's heap is measured
  private def report(name: String, commits: Int)(commit: (LogWarehouse, Int) => Unit): String =
    val root = s"s3://catalog-memory-${System.nanoTime()}/db"
    LogDatabases.setStore(root.stripSuffix("/db"), MemoryObjectStore())
    val writer   = warehouse(LogWarehouse.create(root), root)
    var follower = warehouse(LogWarehouse.openOrCreate(root), root)
    writer.replace("t", schema, row(0))
    for i <- 1 to commits do
      commit(writer, i)
      // As the runner does after each statement
      writer.compactIfDue()
      if i % 100 == 0 then
        follower.refresh()
    val rows = rowsOf(follower)
    val used = usedAfterGc()
    follower = null
    val held = used - usedAfterGc()
    f"${name}%-8s ${commits}%7d commits: ${rows}%7d rows, ${held / 1e3}%7.0f KB"

  end report

  test("should report the heap kept per commit") {
    if !FileSystem.exists(marker) then
      skip("Create target/catalog-memory-bench to run")
    val lines = FileSystem
      .readString(marker)
      .trim
      .split(",")
      .toSeq
      .map(_.trim.toInt)
      .flatMap { n =>
        Seq(
          report("replace", n)((w, i) => w.replace("t", schema, row(i))),
          report("append", n) { (w, i) =>
            w.append("t", schema, row(i))
            if i % 100 == 0 then
              w.rewriteFiles("t")
          }
        )
      }
    FileSystem.writeString(
      IOPath.parse("target/catalog-memory-bench.txt"),
      lines.mkString("", "\n", "\n")
    )
    info(lines.mkString("\n"))
  }

end CatalogMemoryBenchTest
