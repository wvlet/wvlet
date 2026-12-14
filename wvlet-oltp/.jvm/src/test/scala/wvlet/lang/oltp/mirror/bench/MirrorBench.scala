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
package wvlet.lang.oltp.mirror.bench

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.engine.catalog.lstore.RewriteOptions
import wvlet.lang.engine.vector.Field
import wvlet.lang.engine.vector.PType
import wvlet.lang.engine.vector.Schema
import wvlet.lang.oltp.Bytes
import wvlet.lang.oltp.OltpConfig
import wvlet.lang.oltp.OltpStore
import wvlet.lang.oltp.mirror.MirrorConfig
import wvlet.lang.oltp.mirror.MirrorSubscriber
import wvlet.lang.oltp.mirror.MirrorTable
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.log.LogSupport

import java.util.concurrent.ConcurrentSkipListMap
import java.util.concurrent.ThreadLocalRandom
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicLong
import scala.collection.mutable.ArrayBuffer

/**
  * The batch subscription benchmark (plans/2026-12-13-oltp-m3-lstore-mirror.md): `clients` threads
  * update random rows of a `records`-row table in an OLTP store (YCSB-A's update half), while one
  * subscriber cuts every `cutMillis` into an L-Store database on local disk. Reports the OLTP
  * commit rate, the cuts' time and versions, L-Store commits per cut, and the lag of each OLTP
  * commit: the time from its commit until a cut makes it visible in L-Store. Cuts are merge-on-read
  * unless `--cow`; a table whose delete files hold more than `--compact-at` of its rows (`none`:
  * never) is compacted on the subscriber's thread, or after the cut with `--inline-compaction`,
  * timed apart from the cut (a background compaction that commits during a cut counts toward its
  * L-Store commits). It reports the live delete files after each cut, and at the end a full scan's
  * time, then compacts every delete file in and scans again.
  *
  * `./sbt "oltpJVM/Test/runMain wvlet.lang.oltp.mirror.bench.MirrorBench --clients=16"`
  */
object MirrorBench extends LogSupport:
  case class Options(
      clients: Int = 16,
      seconds: Int = 30,
      records: Int = 100000,
      cutMillis: Int = 1000,
      dir: Option[String] = None,
      copyOnWrite: Boolean = false,
      compactAt: Option[Double] = Some(0.2),
      inlineCompaction: Boolean = false
  )

  def parse(args: Seq[String]): Options =
    args.foldLeft(Options()) { (o, arg) =>
      arg.stripPrefix("--").split("=", 2) match
        case Array("clients", v) =>
          o.copy(clients = v.toInt)
        case Array("seconds", v) =>
          o.copy(seconds = v.toInt)
        case Array("records", v) =>
          o.copy(records = v.toInt)
        case Array("cut-millis", v) =>
          o.copy(cutMillis = v.toInt)
        case Array("dir", v) =>
          o.copy(dir = Some(v))
        case Array("cow") =>
          o.copy(copyOnWrite = true)
        case Array("inline-compaction") =>
          o.copy(inlineCompaction = true)
        case Array("compact-at", "none") =>
          o.copy(compactAt = None)
        case Array("compact-at", v) =>
          o.copy(compactAt = Some(v.toDouble))
        case _ =>
          throw IllegalArgumentException(s"Unknown option: ${arg}")
    }

  case class Result(
      options: Options,
      commits: Long,
      commitsPerSecond: Double,
      cuts: Int,
      lstoreCommitsPerCut: Double,
      versionsPerCut: Double,
      cutMillisP50: Long,
      cutMillisP99: Long,
      lagMillisP50: Long,
      lagMillisP99: Long,
      lagMillisMax: Long,
      compactions: Int,
      compactMillisP50: Long,
      compactMillisMax: Long,
      liveDeleteFilesP50: Long,
      liveDeleteFilesMax: Long,
      deleteFiles: Int,
      scanMillis: Long,
      compactedScanMillis: Long
  ):
    def report: String =
      val o    = options
      val mode =
        if o.copyOnWrite then
          "copy-on-write"
        else
          "merge-on-read"
      Seq(
        s"clients=${o.clients} seconds=${o.seconds} records=${o.records} cut-millis=${o
            .cutMillis} " + s"${mode} compact-at=${o.compactAt.getOrElse("none")} " +
          s"compaction=${
              if o.inlineCompaction then
                "inline"
              else
                "background"
            }",
        f"oltp commits=${commits} commits/s=${commitsPerSecond}%.0f",
        f"cuts=${cuts} lstore-commits/cut=${lstoreCommitsPerCut}%.2f " +
          f"versions/cut=${versionsPerCut}%.0f",
        s"  cut: p50=${cutMillisP50}ms p99=${cutMillisP99}ms",
        s"  lag: p50=${lagMillisP50}ms p99=${lagMillisP99}ms max=${lagMillisMax}ms",
        s"compactions=${compactions} p50=${compactMillisP50}ms max=${compactMillisMax}ms",
        s"live delete files after a cut: p50=${liveDeleteFilesP50} max=${liveDeleteFilesMax}",
        s"full scan: ${scanMillis}ms with ${deleteFiles} delete files, " +
          s"${compactedScanMillis}ms after compacting them"
      ).mkString("\n")

  end Result

  private val schema = Schema(IndexedSeq(Field("k", PType.Int64), Field("v", PType.Int64)))
  private val prefix = Bytes("user/")

  val table: MirrorTable = MirrorTable(
    "usertable",
    prefix,
    schema,
    "k",
    pk => Bytes.readLong(pk, 0),
    (pk, v) => IndexedSeq(Bytes.readLong(pk, 0), Bytes.readLong(v, 0))
  )

  private def percentile(sorted: IndexedSeq[Long], p: Double): Long =
    if sorted.isEmpty then
      0L
    else
      sorted(((sorted.size - 1) * p).round.toInt)

  def run(o: Options): Result =
    val root = o
      .dir
      .getOrElse {
        val base = IOPath.of("target", "oltp-mirror-bench")
        FileSystem.createDirectoryIfNotExists(base)
        FileSystem.createTempDirectory("lstore", Some(base)).toString
      }
    val store  = OltpStore.inMemory(OltpConfig())
    val w      = new LogWarehouse(root, LogWarehouse.openOrCreate(root))
    val config = MirrorConfig("bench", Seq(table))
      .withCopyOnWrite(o.copyOnWrite)
      .copy(compactAt = o.compactAt)
    val compacts = ArrayBuffer.empty[Long]
    // Inline, cuts don't compact, so the bench times compactions apart
    val sub =
      if o.inlineCompaction then
        MirrorSubscriber(store, w, config.noCompactAt())
      else
        MirrorSubscriber(store, w, config)
    val compactor = MirrorSubscriber(store, w, config.withBackgroundCompaction(false))
    sub.onBackgroundCompaction = (_, millis) => compacts.synchronized(compacts += millis)
    try
      // Load, then the first cut seeds the mirror
      (0 until o.records)
        .grouped(1000)
        .foreach { ks =>
          val tx = store.begin()
          ks.foreach(k => tx.put(prefix ++ Bytes.ofLong(k), Bytes.ofLong(0)))
          tx.commit()
        }
      sub.cut()

      // Commit time of each version
      val committedAt = ConcurrentSkipListMap[Long, Long]()
      val running     = AtomicBoolean(true)
      val commits     = AtomicLong(0)
      val start       = System.nanoTime()
      val writers     = (0 until o.clients).map { _ =>
        val t = Thread(() =>
          val rnd = ThreadLocalRandom.current()
          while running.get() do
            val k  = rnd.nextLong(o.records)
            val tx = store.begin()
            tx.put(prefix ++ Bytes.ofLong(k), Bytes.ofLong(rnd.nextLong()))
            try
              val v = tx.commit()
              committedAt.put(v, System.nanoTime())
              commits.incrementAndGet()
            catch
              case e: WvletLangException if e.statusCode == StatusCode.COMMIT_CONFLICT =>
                ()
        )
        t.setDaemon(true)
        t.start()
        t
      }

      val cutMillis = ArrayBuffer.empty[Long]
      val versions  = ArrayBuffer.empty[Long]
      val lstore    = ArrayBuffer.empty[Long]
      val lags      = ArrayBuffer.empty[Long]
      val live      = ArrayBuffer.empty[Long]
      var cursor    = sub.version.getOrElse(0L)
      val end       = start + o.seconds * 1000000000L
      while System.nanoTime() < end do
        Thread.sleep(o.cutMillis)
        val head = w.catalog.head
        val t0   = System.nanoTime()
        sub
          .cut()
          .foreach { v =>
            val t1 = System.nanoTime()
            cutMillis += (t1 - t0) / 1000000
            versions += v - cursor
            lstore += w.catalog.head - head
            committedAt.headMap(v, true).values().forEach(c => lags += (t1 - c) / 1000000)
            committedAt.headMap(v, true).clear()
            cursor = v
            live += liveDeleteFiles(w)
            if o.inlineCompaction then
              val c0 = System.nanoTime()
              if compactor.compactIfDue().nonEmpty then
                compacts += (System.nanoTime() - c0) / 1000000
          }
      running.set(false)
      writers.foreach(_.join())
      sub.awaitCompaction()
      val elapsed = (System.nanoTime() - start) / 1e9
      w.refresh()
      val deletes = liveDeleteFiles(w)
      val scan    = scanMillis(w, o.records)
      w.rewriteFiles(table.name, RewriteOptions().withDeleteCoverage(0.0))
      w.refresh()
      val compactedScan = scanMillis(w, o.records)
      val cps           = compacts.synchronized(compacts.toIndexedSeq.sorted)
      val lds           = live.toIndexedSeq.sorted
      val cs            = cutMillis.toIndexedSeq.sorted
      val ls            = lags.toIndexedSeq.sorted
      Result(
        o,
        commits.get(),
        commits.get() / elapsed,
        cs.size,
        if lstore.isEmpty then
          0.0
        else
          lstore.sum.toDouble / lstore.size
        ,
        if versions.isEmpty then
          0.0
        else
          versions.sum.toDouble / versions.size
        ,
        percentile(cs, 0.5),
        percentile(cs, 0.99),
        percentile(ls, 0.5),
        percentile(ls, 0.99),
        ls.lastOption.getOrElse(0L),
        cps.size,
        percentile(cps, 0.5),
        cps.lastOption.getOrElse(0L),
        percentile(lds, 0.5),
        lds.lastOption.getOrElse(0L),
        deletes,
        scan,
        compactedScan
      )
    finally
      sub.close()
      store.close()
    end try

  end run

  private def liveDeleteFiles(w: LogWarehouse): Int =
    val view = w.catalog.latest
    view.tableNamed(table.name).toSeq.map((id, _) => view.deleteFiles(id).size).sum

  // The best of 3 full scans of the mirrored table, which must hold every record
  private def scanMillis(w: LogWarehouse, records: Int): Long = (0 until 3)
    .map { _ =>
      val t0   = System.nanoTime()
      val rows = w.table(table.name).scan(ScanSpec()).map(_.size.toLong).sum
      require(rows == records, s"The mirror holds ${rows} rows, not ${records}")
      (System.nanoTime() - t0) / 1000000
    }
    .min

  def main(args: Array[String]): Unit = println(run(parse(args.toSeq)).report)

end MirrorBench
