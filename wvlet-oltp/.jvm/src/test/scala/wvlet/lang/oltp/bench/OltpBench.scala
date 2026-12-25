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
package wvlet.lang.oltp.bench

import wvlet.lang.oltp.Isolation
import wvlet.lang.oltp.OltpConfig
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.log.LogSupport

import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import java.util.concurrent.CountDownLatch
import java.util.concurrent.ThreadLocalRandom
import java.util.concurrent.TimeUnit
import scala.collection.mutable

/**
  * Runs a workload with N client threads against a target and reports commits/s and latency
  * percentiles. Run on a bench machine, for example:
  *
  * {{{
  * ./sbt "oltpJVM/Test/runMain wvlet.lang.oltp.bench.OltpBench --target=oltp-disk --workload=tpcc --clients=32"
  * }}}
  *
  * Options (`--name=value`): target (oltp-memory, oltp-disk, oltp-replicated,
  * oltp-replicated-local, postgres), workload (ycsb-a, ycsb-b, ycsb-c, scan, tpcc), clients,
  * seconds, warmup (seconds), records (YCSB), dist (zipf or uniform keys, YCSB), warehouses
  * (TPC-C), home (TPC-C; false: each transaction picks a warehouse), load (false: use the rows an
  * earlier run left in the same `dir` or database), buffer-mb (the store's buffer), iso (si or ssi;
  * Postgres runs si at REPEATABLE READ and ssi at SERIALIZABLE), resolvers, replica (true:
  * transactions read on a client replica, and its lag is sampled), dir (oltp-disk,
  * oltp-replicated), and for Postgres url, user, password (or OLTP_BENCH_PG_URL,
  * OLTP_BENCH_PG_USER, OLTP_BENCH_PG_PASSWORD).
  */
object OltpBench extends LogSupport:
  case class Options(
      target: String = "oltp-memory",
      workload: String = "ycsb-a",
      clients: Int = 16,
      seconds: Int = 30,
      warmup: Int = 5,
      records: Int = 1000000,
      warehouses: Int = 4,
      customersPerDistrict: Int = 3000,
      items: Int = 100000,
      isolation: Isolation = Isolation.SI,
      resolvers: Int = 1,
      replica: Boolean = true,
      dir: Option[String] = None,
      uniform: Boolean = false,
      homeWarehouse: Boolean = true,
      load: Boolean = true,
      bufferMb: Option[Int] = None,
      pgUrl: Option[String] = sys.env.get("OLTP_BENCH_PG_URL"),
      pgUser: String = sys.env.getOrElse("OLTP_BENCH_PG_USER", "postgres"),
      pgPassword: String = sys.env.getOrElse("OLTP_BENCH_PG_PASSWORD", "")
  )

  def parse(args: Seq[String]): Options =
    args.foldLeft(Options()) { (o, arg) =>
      arg.stripPrefix("--").split("=", 2) match
        case Array("target", v) =>
          o.copy(target = v)
        case Array("workload", v) =>
          o.copy(workload = v)
        case Array("clients", v) =>
          o.copy(clients = v.toInt)
        case Array("seconds", v) =>
          o.copy(seconds = v.toInt)
        case Array("warmup", v) =>
          o.copy(warmup = v.toInt)
        case Array("records", v) =>
          o.copy(records = v.toInt)
        case Array("warehouses", v) =>
          o.copy(warehouses = v.toInt)
        case Array("customers", v) =>
          o.copy(customersPerDistrict = v.toInt)
        case Array("items", v) =>
          o.copy(items = v.toInt)
        case Array("iso", v) =>
          o.copy(isolation = Isolation.valueOf(v.toUpperCase))
        case Array("resolvers", v) =>
          o.copy(resolvers = v.toInt)
        case Array("replica", v) =>
          o.copy(replica = v.toBoolean)
        case Array("dir", v) =>
          o.copy(dir = Some(v))
        case Array("dist", v) =>
          require(v == "zipf" || v == "uniform", s"Unknown distribution: ${v}")
          o.copy(uniform = v == "uniform")
        case Array("home", v) =>
          o.copy(homeWarehouse = v.toBoolean)
        case Array("load", v) =>
          o.copy(load = v.toBoolean)
        case Array("buffer-mb", v) =>
          o.copy(bufferMb = Some(v.toInt))
        case Array("url", v) =>
          o.copy(pgUrl = Some(v))
        case Array("user", v) =>
          o.copy(pgUser = v)
        case Array("password", v) =>
          o.copy(pgPassword = v)
        case _ =>
          throw IllegalArgumentException(s"Unknown option: ${arg}")
    }

  /** Latency percentiles and throughput of one kind of transaction */
  case class KindResult(kind: String, count: Long, p50Micros: Long, p99Micros: Long)

  case class Result(
      options: Options,
      commits: Long,
      commitsPerSecond: Double,
      kinds: Seq[KindResult],
      retries: Long,
      replicaLag: Option[KindResult],
      stats: Map[String, String]
  ):
    def report: String =
      val o     = options
      val lines =
        Seq(
          s"target=${o.target} workload=${o.workload} iso=${o.isolation} replica=${o
              .replica} clients=${o.clients} seconds=${o.seconds}",
          f"commits=${commits} commits/s=${commitsPerSecond}%.0f retries=${retries}"
        ) ++
          (kinds ++ replicaLag).map(k =>
            s"  ${k.kind}: n=${k.count} p50=${k.p50Micros}us p99=${k.p99Micros}us"
          ) ++ stats.toSeq.sortBy(_._1).map((k, v) => s"  ${k}=${v}")
      lines.mkString("\n")

  def main(args: Array[String]): Unit =
    val result = run(parse(args.toSeq))
    println(result.report)

  private def storeConfig(o: Options): OltpConfig =
    val c = OltpConfig().withIsolation(o.isolation).withResolvers(o.resolvers)
    o.bufferMb.fold(c)(mb => c.withBufferBytes(mb.toLong << 20))

  def newTarget(o: Options): KvTarget =
    o.target match
      case "oltp-memory" =>
        OltpTarget.inMemory(storeConfig(o), o.replica)
      case "oltp-disk" =>
        val dir = o.dir.map(IOPath.parse).getOrElse(FileSystem.createTempDirectory("oltp-bench"))
        OltpTarget.onDisk(dir, storeConfig(o), o.replica)
      case "oltp-replicated" | "oltp-replicated-local" =>
        val parent = o.dir.map(IOPath.parse).getOrElse(FileSystem.tempDirectory / "oltp-bench")
        OltpTarget.replicated(
          parent,
          storeConfig(o),
          overHttp = o.target == "oltp-replicated",
          replica = o.replica
        )
      case "postgres" =>
        val pg = PostgresTarget(
          o.pgUrl.getOrElse(throw IllegalArgumentException("Set --url or OLTP_BENCH_PG_URL")),
          o.pgUser,
          o.pgPassword,
          o.isolation
        )
        if o.load then
          pg.reset()
        pg
      case other =>
        throw IllegalArgumentException(s"Unknown target: ${other}")

  def newWorkload(o: Options): Workload =
    o.workload match
      case w if Ycsb.readFractions.contains(w) =>
        Ycsb.core(w, o.records, o.uniform)
      case "scan" =>
        Ycsb.scans(o.records, o.uniform)
      case "tpcc" =>
        TpccLite(o.warehouses, o.customersPerDistrict, o.items, o.homeWarehouse)
      case other =>
        throw IllegalArgumentException(s"Unknown workload: ${other}")

  def run(o: Options): Result =
    val target   = newTarget(o)
    val workload = newWorkload(o)
    try
      if o.load then
        val loadStart = System.nanoTime()
        workload.load(target)
        info(f"Loaded ${workload.name} in ${(System.nanoTime() - loadStart) / 1e9}%.1f s")
      run(o, target, workload)
    finally
      target.close()

  /** Runs `workload` on a loaded `target` */
  def run(o: Options, target: KvTarget, workload: Workload): Result =
    val start     = System.nanoTime()
    val measureAt = start + TimeUnit.SECONDS.toNanos(o.warmup)
    val endAt     = measureAt + TimeUnit.SECONDS.toNanos(o.seconds)
    val perClient = Array.fill(o.clients)(mutable.HashMap.empty[String, LongBuffer])
    val done      = CountDownLatch(o.clients)
    val error     = java.util.concurrent.atomic.AtomicReference[Throwable]()
    val threads   = (0 until o.clients).map { c =>
      val body: Runnable =
        () =>
          try
            val rnd = ThreadLocalRandom.current()
            var now = System.nanoTime()
            while now < endAt do
              val kind = workload.runOne(target, c, rnd)
              val t    = System.nanoTime()
              if now >= measureAt then
                perClient(c).getOrElseUpdate(kind, LongBuffer()).add((t - now) / 1000)
              now = t
          catch
            case e: Throwable =>
              error.compareAndSet(null, e)
          finally
            done.countDown()
      Thread(body, s"oltp-bench-${c}")
    }
    threads.foreach(_.start())
    val lags    = LongBuffer()
    val sampler = Thread(
      () =>
        var now = System.nanoTime()
        while now < endAt && done.getCount > 0 do
          target
            .sampleReplicaLagMicros()
            .foreach { lag =>
              if now >= measureAt then
                lags.add(lag)
            }
          Thread.sleep(10)
          now = System.nanoTime()
      ,
      "oltp-bench-lag"
    )
    sampler.setDaemon(true)
    sampler.start()
    Thread.sleep(TimeUnit.NANOSECONDS.toMillis((measureAt - System.nanoTime()).max(0)))
    val retriesBefore = target.retryCount
    done.await()
    sampler.join()
    Option(error.get()).foreach(e => throw e)
    val lagSorted  = lags.sorted
    val replicaLag =
      Option.when(lagSorted.nonEmpty)(
        KindResult(
          "replica-lag",
          lagSorted.length,
          percentile(lagSorted, 0.50),
          percentile(lagSorted, 0.99)
        )
      )
    val kinds = perClient
      .flatMap(_.toSeq)
      .groupMapReduce(_._1)(_._2)(_ ++ _)
      .toSeq
      .sortBy(_._1)
      .map { (kind, buf) =>
        val sorted = buf.sorted
        KindResult(kind, sorted.length, percentile(sorted, 0.50), percentile(sorted, 0.99))
      }
    val commits = kinds.map(_.count).sum
    Result(
      o,
      commits,
      commits / o.seconds.toDouble,
      kinds,
      target.retryCount - retriesBefore,
      replicaLag,
      target.stats
    )

  end run

  private def percentile(sorted: Array[Long], p: Double): Long =
    if sorted.isEmpty then
      0
    else
      sorted(((sorted.length - 1) * p).round.toInt)

  /** A growable array of longs */
  class LongBuffer:
    private var a          = new Array[Long](1024)
    private var n          = 0
    def add(x: Long): Unit =
      if n == a.length then
        a = java.util.Arrays.copyOf(a, n * 2)
      a(n) = x
      n += 1

    def ++(other: LongBuffer): LongBuffer =
      val b = LongBuffer()
      b.a = java.util.Arrays.copyOf(a, n + other.n)
      System.arraycopy(other.a, 0, b.a, n, other.n)
      b.n = n + other.n
      b

    def sorted: Array[Long] =
      val s = java.util.Arrays.copyOf(a, n)
      java.util.Arrays.sort(s)
      s

end OltpBench
