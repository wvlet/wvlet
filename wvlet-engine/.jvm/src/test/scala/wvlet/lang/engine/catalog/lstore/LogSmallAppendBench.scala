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

import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.vector.*
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path

/**
  * Single-row appends to an L-Store table with the automatic rewrite on and off: live files, data
  * bytes written, automatic expiries, open, planning, and scan time, and storage before and after
  * expiry. Each append makes the calls `TableWriter.register` makes after a write (rewrite when on,
  * catalog compaction, expiry), with retention of 0 days and 1 version. Run with
  * `WVLET_LSTORE_APPEND_BENCH=1000,10000`; the result lines go to `target/lstore-append-bench.txt`
  */
class LogSmallAppendBench extends UniTest:
  private val schema = Schema(IndexedSeq(Field("id", PType.Int64), Field("name", PType.Str)))

  private def row(i: Long): Seq[Batch] = Seq(
    Batch(Array(Vec.fromValues(PType.Int64, Seq(i)), Vec.fromValues(PType.Str, Seq(s"n${i}"))), 1)
  )

  private def bytesUnder(root: String, sub: String): Long =
    val p = Path.of(root, sub)
    if !Files.exists(p) then
      0L
    else
      val s = Files.walk(p)
      try s.filter(Files.isRegularFile(_)).mapToLong(Files.size(_)).sum()
      finally s.close()

  private def filesUnder(root: String, sub: String): Long =
    val p = Path.of(root, sub)
    if !Files.exists(p) then
      0L
    else
      val s = Files.walk(p)
      try s.filter(Files.isRegularFile(_)).count()
      finally s.close()

  private def ms(start: Long): Double = (System.nanoTime() - start) / 1e6

  private def median(xs: Seq[Double]): Double = xs.sorted.apply(xs.size / 2)

  private def run(n: Int, rewrite: Boolean): String =
    val root = s"target/lstore-append-bench/${n}-${rewrite}-${System.nanoTime()}"
    val w    = new LogWarehouse(root, LogWarehouse.openOrCreate(root))
    w.replace("t", schema, row(0), Map.empty)
    w.refresh()
    w.setRetention(None, Some(0.0), Some(1))
    w.refresh()
    var rewrites   = 0
    var rewriteMs  = 0.0
    var written    = 0L
    var expiries   = 0
    var expiryMs   = 0.0
    def live       = w.catalog.latest.files(w.catalog.latest.tableId("t").get).toMap
    val appendFrom = System.nanoTime()
    (1 until n).foreach { i =>
      val before = live
      w.append("t", schema, row(i))
      w.refresh()
      if rewrite then
        val s = System.nanoTime()
        if w.rewriteIfDue("t").exists(_.version.isDefined) then
          rewrites += 1
          rewriteMs += ms(s)
      written +=
        live
          .collect {
            case (f, r) if !before.contains(f) =>
              r.file.bytes
          }
          .sum
      w.compactIfDue()
      val e = System.nanoTime()
      if w.expireIfDue().isDefined then
        expiries += 1
        expiryMs += ms(e)
    }
    val appendMs = ms(appendFrom)
    w.refresh()
    val view      = w.catalog.latest
    val liveFiles = view.files(view.tableId("t").get).size
    val dataBytes = bytesUnder(root, "data")
    val dataFiles = filesUnder(root, "data")
    val allBytes  = bytesUnder(root, "")
    // A fresh process: open (root + tail), table (catalog statistics), and a full scan, 5 times
    val runs = (1 to 5).map { _ =>
      val o0    = System.nanoTime()
      val other = new LogWarehouse(root, LogWarehouse.open(root))
      val open  = ms(o0)
      val p0    = System.nanoTime()
      val t     = other.table("t")
      t.schema
      val plan = ms(p0)
      val s0   = System.nanoTime()
      val rows = t.scan(ScanSpec()).map(_.size.toLong).sum
      val scan = ms(s0)
      assert(rows == n, s"${rows} rows, expected ${n}")
      (open, plan, scan)
    }
    val e0      = System.nanoTime()
    val expired = w.expireNow()
    val expMs   = ms(e0)
    val after   = (bytesUnder(root, "data"), filesUnder(root, "data"), bytesUnder(root, ""))
    f"appends=${n} rewrite=${rewrite} live_files=${liveFiles} rewrites=${rewrites} " +
      f"append_ms_avg=${appendMs / (n - 1)}%.2f rewrite_ms_total=${rewriteMs}%.0f " +
      f"data_bytes_written=${written} auto_expiries=${expiries} auto_expiry_ms=${expiryMs}%.0f " +
      f"open_ms=${median(runs.map(_._1))}%.1f plan_ms=${median(runs.map(_._2))}%.1f " +
      f"scan_ms=${median(runs.map(_._3))}%.1f " +
      f"data_files=${dataFiles} data_bytes=${dataBytes} db_bytes=${allBytes} " +
      f"expire_now_ms=${expMs}%.0f data_files_after_expire=${after._2} " +
      f"data_bytes_after_expire=${after._1} db_bytes_after_expire=${after._3}"

  end run

  test("measure single-row appends with the automatic rewrite on and off") {
    val sizes =
      sys.env.get("WVLET_LSTORE_APPEND_BENCH") match
        case Some(v) =>
          v.split(",").map(_.trim.toInt).toSeq
        case None =>
          skip("WVLET_LSTORE_APPEND_BENCH isn't set")
    val out = Path.of("target/lstore-append-bench.txt")
    sizes.foreach { n =>
      Seq(true, false).foreach { rewrite =>
        val line = run(n, rewrite)
        Files.writeString(
          out,
          line + "\n",
          java.nio.file.StandardOpenOption.CREATE,
          java.nio.file.StandardOpenOption.APPEND
        )
      }
    }
  }

end LogSmallAppendBench
