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
import wvlet.lang.lstore.CommitBackoff
import wvlet.lang.lstore.CommitResult
import wvlet.lang.lstore.MemoryObjectStore
import wvlet.lang.lstore.ObjectLogStorage
import wvlet.lang.lstore.LogValue.*
import wvlet.uni.cloud.AwsCredentialsProvider
import wvlet.uni.cloud.storage.ObjectStore
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.cloud.storage.S3Config
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest
import wvlet.uni.util.ULID

import java.util.concurrent.ConcurrentLinkedQueue
import scala.jdk.CollectionConverters.*

/**
  * Request latency, commit latency, group-commit throughput, contention between independent
  * writers, open time as the log grows, and expiry and garbage collection time of a database on an
  * object store. Runs only with the marker file `target/lstore-object-probe`, whose `key=value`
  * lines choose the store:
  *   - `store=memory` with `latency=put:25,get:15,...` (milliseconds per request name of
  *     [[MemoryObjectStore]]): an in-memory store with injected latency
  *   - `store=s3://bucket/prefix` (or `gs://`, `az://`), with `profile` and `region` for S3: a real
  *     bucket; each run writes under a new folder of the prefix and deletes it at the end
  *   - `commits` (per client, default 50), `clients` (default `1,8,64`), `logs` (default
  *     `100,1000`), `writers` (threads building each log, default 16; 1 makes one batch per
  *     commit), `catalogs` (independent catalogs racing on one log, as separate processes would,
  *     default `4,16`), `backoffs` (the racing committers' [[CommitBackoff]]s to compare, `;`
  *     separated `jitter,window` milliseconds or `none`, default the default backoff)
  *
  * Writes the numbers to `target/lstore-object-probe.txt`
  */
class ObjectStoreProbeTest extends UniTest:
  private val marker = IOPath.parse("target/lstore-object-probe")

  private def millis(nanos: Long): Double = nanos / 1e6

  private def percentile(sorted: IndexedSeq[Long], p: Double): Double = millis(
    sorted(((sorted.size - 1) * p).round.toInt)
  )

  private def timed[A](body: => A): (A, Double) =
    val start = System.nanoTime()
    val a     = body
    (a, millis(System.nanoTime() - start))

  private def stats(i: Int): Seq[ColumnStats] = (0 until 5).map(c =>
    ColumnStats(c, LongValue(i * 100L + c), LongValue(i * 100L + c + 99), 0)
  )

  test("should report commit, open, and expiry times on an object store") {
    if !FileSystem.exists(marker) then
      skip("Create target/lstore-object-probe to run")
    val conf =
      String(FileSystem.readBytes(marker), "UTF-8")
        .linesIterator
        .map(_.trim)
        .filter(l => l.nonEmpty && !l.startsWith("#") && l.contains('='))
        .map(l => l.substring(0, l.indexOf('=')).trim -> l.substring(l.indexOf('=') + 1).trim)
        .toMap
    def ints(key: String, default: String) =
      conf.getOrElse(key, default).split(",").map(_.trim.toInt).toSeq
    val commits = ints("commits", "50").head
    val clients = ints("clients", "1,8,64")
    val logs    = ints("logs", "100,1000")
    val run     = ULID.newULIDString.toLowerCase

    val (store, base, label) =
      conf.getOrElse("store", "memory") match
        case "memory" =>
          val latency =
            conf
              .getOrElse("latency", "")
              .split(",")
              .filter(_.contains(':'))
              .map { kv =>
                val Array(k, v) = kv.split(":")
                k.trim -> v.trim.toLong
              }
              .toMap
          val s = MemoryObjectStore(beforeRequest =
            (call, _) => latency.get(call).filter(_ > 0).foreach(Thread.sleep)
          )
          (s, s"s3://probe/${run}", s"memory ${conf.getOrElse("latency", "no latency")}")
        case uri =>
          val u              = ObjectUri.parse(uri)
          val s: ObjectStore =
            u.scheme match
              case "gs" =>
                ObjectStore.gcs()
              case "az" =>
                ObjectStore.azure()
              case _ =>
                val c =
                  conf
                    .get("profile")
                    .fold(S3Config.default)(p =>
                      S3Config.default.withCredentials(AwsCredentialsProvider.profile(p))
                    )
                ObjectStore.s3(conf.get("region").fold(c)(c.withRegion))
          (s, u.resolve(run).toString, s"${uri} (run ${run})")

    def storage(name: String) = ObjectLogStorage(
      store,
      s"${base}/${name}",
      LogCatalog.parallelCalls
    )

    val out = StringBuilder()
    out ++= s"store: ${label}\n"
    // The requests of a step, on the in-memory store
    def counted[A](body: => A): (A, String) =
      store match
        case m: MemoryObjectStore =>
          m.resetRequests()
          val a = body
          (a, m.requests.toSeq.sorted.map((k, v) => s"${k} ${v}").mkString(" [", ", ", "]"))
        case _ =>
          (body, "")

    try
      // The latency of each request kind, so the steps below read as round trips
      locally {
        val s                              = storage("requests")
        val n                              = 20
        val payload                        = Array.fill[Byte](1024)(1)
        def p50(body: Int => Unit): Double =
          val ts = (0 until n).map(i => timed(body(i))._2).sorted
          ts(n / 2)
        val put   = p50(i => s.put(s"r/p${i}", payload))
        val cput  = p50(i => s.putIfAbsent(s"r/c${i}", payload))
        val taken = p50(i => s.putIfAbsent(s"r/c${i}", payload))
        val get   = p50(i => s.read(s"r/p${i}"))
        val head  = p50(i => s.info(s"r/p${i}"))
        val list  = p50(_ => s.list("r/", limit = Int.MaxValue))
        val del   = p50(i => s.delete(s"r/p${i}"))
        out ++= f"request p50 (ms, 1 KB): put ${put}%.1f, conditional put ${cput}%.1f " +
          f"(taken ${taken}%.1f), get ${get}%.1f, head ${head}%.1f, list ${list}%.1f, " +
          f"delete ${del}%.1f\n"
      }

      // Commit latency and throughput: each client appends one file per commit to its own table
      for n <- clients do
        val c      = LogCatalog.create(storage(s"commit-${n}"))
        val tables = (0 until n).map { i =>
          c.commit(Seq(CreateTable(s"t${i}", (0 until 5).map(j => ColumnDef(s"c${j}", "long")))))
          c.latest.tableId(s"t${i}").get
        }
        val latencies = ConcurrentLinkedQueue[Long]()
        val start     = System.nanoTime()
        val threads   = tables
          .zipWithIndex
          .map { (t, k) =>
            Thread(() =>
              for i <- 1 to commits do
                val f  = DataFile(s"data/t${k}/f${i}.parquet", 10, 1000, stats(i))
                val t0 = System.nanoTime()
                c.commit(Seq(AddFiles(t, 1, Seq(f)))) match
                  case CommitResult.Committed(_) =>
                    latencies.add(System.nanoTime() - t0)
                  case other =>
                    throw IllegalStateException(s"commit failed: ${other}")
            )
          }
        threads.foreach(_.start())
        threads.foreach(_.join())
        val elapsed = millis(System.nanoTime() - start)
        val sorted  = latencies.asScala.toIndexedSeq.sorted
        val batches = c.head - n
        out ++= f"commit clients ${n}%3d: ${sorted.size}%5d commits in ${batches}%5d batches, " +
          f"p50 ${percentile(sorted, 0.5)}%7.1f ms p99 ${percentile(sorted, 0.99)}%7.1f ms, " +
          f"${sorted.size / (elapsed / 1000)}%8.1f commits/s\n"
      end for

      // Contention: independent catalogs (one committer each, as separate processes) append to one
      // table, so their puts race on the same log/<seq>; no commit may be lost
      val backoffs =
        conf
          .get("backoffs")
          .fold(Seq(CommitBackoff()))(
            _.split(";")
              .map(_.trim)
              .map {
                case "none" =>
                  CommitBackoff.none
                case b =>
                  val Array(jitter, window) = b.split(",").map(_.trim.toLong)
                  CommitBackoff(jitter, window)
              }
              .toSeq
          )
      for
        backoff <- backoffs;
        k       <- ints("catalogs", "4,16")
      do
        val s = storage(s"race-${k}-${backoff.jitterMillis}-${backoff.windowMillis}")
        locally {
          val c = LogCatalog.create(s)
          c.commit(Seq(CreateTable("t", (0 until 5).map(j => ColumnDef(s"c${j}", "long")))))
        }
        val catalogs  = (0 until k).map(_ => LogCatalog.open(s, backoff = backoff))
        val t         = catalogs.head.latest.tableId("t").get
        val latencies = ConcurrentLinkedQueue[Long]()
        val start     = System.nanoTime()
        val threads   = catalogs
          .zipWithIndex
          .map { (c, w) =>
            Thread(() =>
              for i <- 1 to commits do
                val f  = DataFile(s"data/t/w${w}-f${i}.parquet", 10, 1000, stats(i))
                val t0 = System.nanoTime()
                c.commit(Seq(AddFiles(t, 1, Seq(f)))) match
                  case CommitResult.Committed(_) =>
                    latencies.add(System.nanoTime() - t0)
                  case other =>
                    throw IllegalStateException(s"commit failed: ${other}")
            )
          }
        threads.foreach(_.start())
        threads.foreach(_.join())
        val elapsed = millis(System.nanoTime() - start)
        val sorted  = latencies.asScala.toIndexedSeq.sorted
        val files   = LogCatalog.open(s).latest.files(t).size
        if files != k * commits then
          throw IllegalStateException(
            s"${k} catalogs committed ${k * commits} files, found ${files}"
          )
        out ++=
          f"race catalogs ${k}%3d backoff ${backoff.jitterMillis}%4d,${backoff
              .windowMillis}%5d ms: " + f"${sorted.size}%5d commits, " +
            f"${catalogs.map(_.lostRaces).sum}%5d lost races, " +
            f"p50 ${percentile(sorted, 0.5)}%7.1f ms p99 ${percentile(sorted, 0.99)}%7.1f ms, " +
            f"${sorted.size / (elapsed / 1000)}%8.1f commits/s, ${files} files after replay\n"
      end for

      // Open time as the log grows: replay, from a root with 10 batches after it, and after
      // expiry truncated the log
      for n <- logs do
        val s = storage(s"open-${n}")
        val c = LogCatalog.create(s)
        c.commit(Seq(CreateTable("t", (0 until 5).map(j => ColumnDef(s"c${j}", "long")))))
        val t = c.latest.tableId("t").get
        // Many writers, so group commit builds a long log quickly; each batch is one version
        val writers = ints("writers", "16").head
        val threads = (0 until writers).map { w =>
          Thread(() =>
            for i <- w until n by writers do
              c.commit(
                Seq(AddFiles(t, 1, Seq(DataFile(s"data/t/f${i}.parquet", 10, 1000, stats(i)))))
              )
          )
        }
        threads.foreach(_.start())
        threads.foreach(_.join())
        val head           = c.head
        val (_, compactMs) = timed(c.compact())
        for i <- 1 to 10 do
          c.commit(Seq(AddFiles(t, 1, Seq(DataFile(s"data/t/g${i}.parquet", 10, 1000, stats(i))))))
        val ((_, replayReq), replayMs) = timed(counted(LogCatalog.open(s, maxRootSeq = 0L)))
        val ((_, rootReq), rootMs)     = timed(counted(LogCatalog.open(s)))
        val ((e, expireReq), expireMs) = timed(
          counted(
            c.expire(
              Some(RetentionPolicy(0, 10)),
              System.currentTimeMillis() + 4L * 24 * 3600 * 1000
            )
          )
        )
        val ((_, truncReq), truncMs) = timed(counted(LogCatalog.open(s)))
        out ++=
          f"open log ${head}%6d batches: replay ${replayMs}%8.1f ms, root + 10 ${rootMs}%8.1f ms " +
            f"(compact ${compactMs}%7.1f ms), after expiry ${truncMs}%8.1f ms " +
            f"(expire ${expireMs}%8.1f ms, ${e.logBatches} batches deleted)\n" +
            s"  requests: replay${replayReq} root${rootReq} expire${expireReq} truncated${truncReq}\n"
      end for

      // Expiry and garbage collection over real files: `save to` replaces the table's file each
      // version, and a failed writer leaves orphans
      locally {
        val s     = storage("expire")
        val c     = LogCatalog.create(s)
        val files = logs.head
        val bytes = Array.fill[Byte](1024)(1)
        c.commit(Seq(CreateTable("t", (0 until 5).map(j => ColumnDef(s"c${j}", "long")))))
        val t = c.latest.tableId("t").get
        for i <- 1 to files do
          val p = s"data/t/f${i}.parquet"
          s.put(p, bytes)
          c.commit(Seq(RetireAll(t), AddFiles(t, 1, Seq(DataFile(p, 10, bytes.length, stats(i))))))
        val later                      = System.currentTimeMillis() + 4L * 24 * 3600 * 1000
        val ((e, expireReq), expireMs) = timed(
          counted(c.expire(Some(RetentionPolicy(0, 1)), later))
        )
        for i <- 1 to files do
          s.put(s"data/t/orphan-${i}.parquet", bytes)
        val ((o, gcReq), gcMs) = timed(counted(c.removeOrphans(later)))
        out ++= f"expire ${files} versions: ${expireMs}%8.1f ms (${e.files} files deleted); " +
          f"remove orphans: ${gcMs}%8.1f ms (${o.files} files deleted)\n" +
          s"  requests: expire${expireReq} orphans${gcReq}\n"
      }

      // Expiry and garbage collection of a database with branches, each with roots of its own: `b1`
      // from main, `b2` from `b1`
      locally {
        val s = storage("branches")
        val c = LogCatalog.create(s)
        c.commit(Seq(CreateTable("t", (0 until 5).map(j => ColumnDef(s"c${j}", "long")))))
        val t                                        = c.latest.tableId("t").get
        def append(b: LogCatalog, tag: String): Unit =
          for i <- 1 to 5 do
            b.commit(
              Seq(AddFiles(t, 1, Seq(DataFile(s"data/t/${tag}${i}.parquet", 10, 1000, stats(i)))))
            )
          b.compact()
        append(c, "m")
        c.createBranch("b1")
        val b1 = c.onBranch("b1")
        append(b1, "a")
        b1.createBranch("b2")
        val b2 = c.onBranch("b2")
        append(b2, "b")
        append(c, "n")
        val later                      = System.currentTimeMillis() + 4L * 24 * 3600 * 1000
        val ((_, expireReq), expireMs) = timed(
          counted(c.expire(Some(RetentionPolicy(0, 1)), later))
        )
        val ((_, gcReq), gcMs)     = timed(counted(c.removeOrphans(later)))
        val ((_, openReq), openMs) = timed(counted(LogCatalog.open(s, branch = "b2")))
        out ++= f"branches 2: expire ${expireMs}%8.1f ms, remove orphans ${gcMs}%8.1f ms, " +
          f"open b2 ${openMs}%8.1f ms\n" +
          s"  requests: expire${expireReq} orphans${gcReq} open${openReq}\n"
      }
    finally
      // A real bucket keeps nothing of the run
      if conf.getOrElse("store", "memory") != "memory" then
        val all = ObjectLogStorage(store, base, LogCatalog.parallelCalls)
        all.deleteAll(all.list("", limit = Int.MaxValue))
    end try

    FileSystem.writeBytes(
      IOPath.parse("target/lstore-object-probe.txt"),
      out.result().getBytes("UTF-8")
    )
    info(out.result())
  }

end ObjectStoreProbeTest
