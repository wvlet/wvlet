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

import wvlet.lang.oltp.*
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath

import java.util.concurrent.CountDownLatch
import java.util.concurrent.atomic.AtomicLong

/**
  * Measures the memory that a store's runs take, and reads of a database larger than memory.
  *
  *   - `lsm`: builds runs of `records` rows, compacts them, and reports the live heap at each step
  *     and the highest live heap during the compaction
  *   - `open`: opens the folder `lsm` left and reports the time and the live heap
  *   - `update`: inserts `records` rows through an [[OltpStore]], updates `updates` random ones,
  *     and reports the bytes written (log, flushes, and compactions) per byte of rows and the most
  *     disk space used; then, once the merges are done, point reads and scans of 100 rows by one
  *     thread
  *   - `load`, `read`: writes `runs` runs whose key ranges overlap, then reads random keys
  *
  * Options (`--name=value`): records, updates, value-bytes, dir, runs, clients, seconds, warmup,
  * buffer-mb, dist (uniform or zipf).
  */
object StorageProbe:
  private def key(i: Long): Bytes = Bytes("user") ++ Bytes.ofLong(i)

  private def value(i: Long, n: Int): Bytes =
    val a = new Array[Byte](n)
    java.util.Random(i).nextBytes(a)
    Bytes(a)

  private def liveHeap(): Long =
    System.gc()
    val r = Runtime.getRuntime
    r.totalMemory() - r.freeMemory()

  private def mb(n: Long): String = f"${n / 1048576.0}%.0f"

  private def seconds(from: Long): String = f"${(System.nanoTime() - from) / 1e9}%.2f"

  /**
    * A counter of this process in /proc/self/io, on Linux: `read_bytes` from the device, or
    * `write_bytes`, which counts more than reaches the device. For the bytes that do, compare
    * `/proc/diskstats` before and after a run
    */
  private def deviceBytes(counter: String): Long =
    val f = IOPath.parse("/proc/self/io")
    if FileSystem.exists(f) then
      scala
        .io
        .Source
        .fromFile("/proc/self/io")
        .getLines()
        .find(_.startsWith(counter))
        .fold(0L)(_.split(" ").last.toLong)
    else
      0L

  def main(args: Array[String]): Unit =
    val o =
      args
        .toSeq
        .map(_.stripPrefix("--").split("=", 2))
        .collect { case Array(k, v) =>
          k -> v
        }
        .toMap
    val records = o.getOrElse("records", "100000").toLong
    val vbytes  = o.getOrElse("value-bytes", "1000").toInt
    val dir     = IOPath.parse(o("dir"))
    o("mode") match
      case "lsm" =>
        lsm(dir, records, vbytes)
      case "open" =>
        open(dir)
      case "update" =>
        update(dir, records, o.getOrElse("updates", s"${2 * records}").toLong, vbytes)
      case "load" =>
        load(dir, records, vbytes, o.getOrElse("runs", "1").toInt)
      case "read" =>
        read(dir, records, o)

  private def lsm(dir: IOPath, records: Long, vbytes: Int): Unit =
    val base    = liveHeap()
    val store   = LsmStore.open(dir)
    var version = 0L
    for part <- 0 until 2 do
      var i = part.toLong
      while i < records do
        version += 1
        store.apply(Seq(TxnRecord(version, IndexedSeq(Write(key(i), Some(value(i, vbytes)))))))
        store.freezeIfAbove(64L << 20)
        i += 2
      store.freezeIfAbove(0)
      while store.flushOldest().nonEmpty do
        (
      )
    val loaded = liveHeap() - base
    val peak   = AtomicLong(0)
    val done   = java.util.concurrent.atomic.AtomicBoolean(false)
    val poll   = Thread { () =>
      while !done.get() do
        val h = liveHeap() - base
        peak.accumulateAndGet(h, math.max)
        Thread.sleep(100)
    }
    poll.start()
    val start = System.nanoTime()
    store.compact(version)
    val took = seconds(start)
    done.set(true)
    poll.join()
    val file = FileSystem.list(dir).map(p => FileSystem.info(p).size).sum
    println(
      s"lsm records=${records} value=${vbytes} file_mb=${mb(file)} heap_mb=${mb(loaded)} " +
        s"compact_peak_heap_mb=${mb(peak.get())} compact_s(with gc polling)=${took}"
    )
    // Keeps the store reachable until here
    require(store.current.runs.size == 1)

  end lsm

  private def open(dir: IOPath): Unit =
    val base  = liveHeap()
    val start = System.nanoTime()
    val store = LsmStore.open(dir)
    val took  = seconds(start)
    val heap  = liveHeap() - base
    println(
      s"open runs=${store.current.runs.size} entries=${store
          .current
          .runs
          .map(_.size)
          .sum} open_s=${took} heap_mb=${mb(heap)}"
    )

  private def update(dir: IOPath, records: Long, updates: Long, vbytes: Int): Unit =
    val store = OltpStore.open(dir)
    val rnd   = java.util.Random(1)
    val most  = AtomicLong(0)
    val runs  = AtomicLong(0)
    val done  = java.util.concurrent.atomic.AtomicBoolean(false)
    val poll  = Thread { () =>
      while !done.get() do
        // A file may go away between the listing and its size
        try
          most.accumulateAndGet(fileBytes(dir.resolve("runs")), math.max)
        catch
          case _: Exception =>
            ()
        runs.accumulateAndGet(store.stats.runs, math.max)
        Thread.sleep(200)
    }
    poll.start()
    def write(name: String, n: Long)(nextKey: Long => Long): Unit =
      val (t0, w0) = (System.nanoTime(), deviceBytes("write_bytes"))
      most.set(0)
      runs.set(0)
      var i = 0L
      while i < n do
        val t = store.begin(Isolation.SI)
        for _ <- 0 until 100 do
          t.put(key(nextKey(i)), value(i, vbytes))
          i += 1
        t.commit()
      val written = deviceBytes("write_bytes") - w0
      println(
        s"update phase=${name} rows=${n} s=${seconds(t0)} " +
          f"written_per_byte=${written.toDouble / (n * (vbytes + 12))}%.2f runs=${store
              .stats
              .runs} max_runs=${runs.get()} max_runs_mb=${mb(most.get())}"
      )
    write("insert", records)(identity)
    write("update", updates)(_ => (rnd.nextDouble() * records).toLong)
    def timed(name: String, n: Int)(body: Long => Unit): Unit =
      val t0 = System.nanoTime()
      for _ <- 0 until n do
        body((rnd.nextDouble() * (records - 100)).toLong)
      println(
        f"update phase=${name} us_per_op=${(System.nanoTime() - t0) / 1e3 / n}%.1f " +
          s"runs=${store.stats.runs}"
      )
    // Lets the merges finish, so that the reads below have the device for themselves
    var last  = fileBytes(dir.resolve("runs"))
    var quiet = 0
    while quiet < 5 do
      Thread.sleep(1000)
      val now = fileBytes(dir.resolve("runs"))
      quiet =
        if now == last then
          quiet + 1
        else
          0
      last = now
    val v = store.currentVersion
    timed("get", 200000)(i => require(store.get(key(i), v).isDefined))
    timed("scan100", 20000) { i =>
      require(store.scan(KeyRange(key(i), Some(key(i + 100))), v).size == 100)
    }
    done.set(true)
    poll.join()
    store.close()

  end update

  /** Loads `runs` runs whose key ranges overlap */
  private def load(dir: IOPath, records: Long, vbytes: Int, runs: Int): Unit =
    val start = System.nanoTime()
    val store = LsmStore.open(dir)
    for r <- 0 until runs do
      val entries = Iterator
        .iterate(r.toLong)(_ + runs)
        .takeWhile(_ < records)
        .map(i => Versioned(key(i), r + 1L, Some(value(i, vbytes))))
      store.addRun(entries, r + 1L)
    store.close()
    println(
      s"load records=${records} runs=${runs} file_mb=${mb(fileBytes(dir))} s=${seconds(start)}"
    )

  private def fileBytes(dir: IOPath): Long =
    FileSystem.list(dir).map(p => FileSystem.info(p).size).sum

  private def read(dir: IOPath, records: Long, o: Map[String, String]): Unit =
    val base    = liveHeap()
    val clients = o.getOrElse("clients", "16").toInt
    val warmup  = o.getOrElse("warmup", "15").toInt
    val secs    = o.getOrElse("seconds", "15").toInt
    val start   = System.nanoTime()
    val cache   = BlockCache(o.getOrElse("buffer-mb", "400").toLong << 20)
    val store   = LsmStore.open(dir, cache)
    val opened  = seconds(start)
    val heap    = liveHeap() - base
    val zipf    = Option.when(o.get("dist").contains("zipf"))(ZipfianGenerator(records))
    val begin   = System.nanoTime() + warmup * 1000000000L
    val end     = begin + secs * 1000000000L
    val lat     = Array.fill(clients)(OltpBench.LongBuffer())
    val done    = CountDownLatch(clients)
    val error   = java.util.concurrent.atomic.AtomicReference[Throwable]()
    (0 until clients).foreach { c =>
      Thread { () =>
        try
          val rnd = java.util.concurrent.ThreadLocalRandom.current()
          var now = System.nanoTime()
          while now < end do
            val i = zipf.fold(rnd.nextLong(records))(_.nextScrambled(rnd))
            if store.get(key(i), Long.MaxValue).isEmpty then
              throw IllegalStateException(s"missing key ${i}")
            val t = System.nanoTime()
            if now >= begin then
              lat(c).add((t - now) / 1000)
            now = t
        catch
          case e: Throwable =>
            error.compareAndSet(null, e)
            ()
        finally
          done.countDown()
      }.start()
    }
    Thread.sleep(warmup * 1000L)
    val (s0, d0) = (cache.stats, deviceBytes("read_bytes"))
    done.await()
    Option(error.get()).foreach(throw _)
    val all  = lat.reduce(_ ++ _).sorted
    val n    = all.length.toDouble
    val s1   = cache.stats
    val miss = s1.misses - s0.misses
    println(
      f"read dist=${o.getOrElse("dist", "uniform")} runs=${store.current.runs.size} " +
        f"clients=${clients} reads/s=${n / secs}%.0f p50=${all((n * 0.5).toInt)}us " +
        f"p99=${all((n * 0.99).toInt)}us fetches/read=${miss / n}%.2f " +
        f"device_kb/read=${(deviceBytes("read_bytes") - d0) / 1024.0 / n}%.1f " +
        f"hit=${(s1.hits - s0.hits).toDouble / (s1.hits - s0.hits + miss)}%.3f open_s=${opened} " +
        s"heap_mb=${mb(heap)} buffer_mb=${mb(s1.usedBytes)}"
    )
    store.close()

  end read

end StorageProbe
