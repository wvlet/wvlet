/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package wvlet.lang.oltp.bench

import wvlet.lang.oltp.*
import wvlet.uni.io.FileHandle
import wvlet.uni.io.FileSystem
import wvlet.uni.io.FileSystemBase
import wvlet.uni.io.IOPath

import java.lang.reflect.InvocationTargetException
import java.lang.reflect.Proxy
import java.nio.ByteBuffer
import java.nio.channels.FileChannel
import java.nio.file.Path
import java.nio.file.StandardOpenOption
import scala.collection.mutable

/**
  * Shows where the time of commits goes: `store` runs a workload of [[OltpBench]] (with its
  * options) on a store whose log is timed from outside, and reports each part of the sequencer's
  * loop; `sync` measures bare log writes of several sizes and file layouts, without a store (--dir,
  * --seconds per case). `scale` finds the most commits that one writer takes: it runs blind writes
  * of 100-byte rows for each --clients, --writes (rows per transaction), and --logs (memory, disk,
  * replicated: 3 nodes over HTTP on this host), lists separated by commas, and prints what the
  * sequencer and the log thread did, sampled from their stacks. `split` measures how fast the
  * sequencer's own work, the check and the apply, would go on 1 to 16 threads that each have a key
  * range: all check their part of a group, wait for each other, apply it, and wait again. No
  * commits of `scale` and `split` conflict.
  */
object CommitProbe:
  /** One append of a group; times in nanoseconds */
  private class Group(val records: Int):
    var idle, write, zeroFill, sync, total, bytes = 0L

  private class Timings:
    @volatile
    var measuring = false

    val groups = mutable.ArrayBuffer.empty[Group]
    // Used by the log's thread only, once the store is open
    var current = Group(0)
    var lastEnd = 0L

  private def timed[A](add: Long => Unit)(body: => A): A =
    val t = System.nanoTime()
    try body
    finally add(System.nanoTime() - t)

  private def invoke(target: AnyRef, m: java.lang.reflect.Method, args: Array[AnyRef]): AnyRef =
    try
      m.invoke(
        target,
        (
          if args == null then
            Array.empty[AnyRef]
          else
            args
        )*
      )
    catch
      case e: InvocationTargetException =>
        throw e.getCause

  private def proxy[T](cls: Class[T], target: AnyRef)(
      around: (String, Array[AnyRef], () => AnyRef) => AnyRef
  ): T = cls.cast(
    Proxy.newProxyInstance(
      cls.getClassLoader,
      Array(cls),
      (_, m, args) => around(m.getName, args, () => invoke(target, m, args))
    )
  )

  private def timedFiles(t: Timings): FileSystemBase =
    proxy(classOf[FileSystemBase], FileSystem) { (name, _, call) =>
      call() match
        case h: FileHandle if name == "openFile" =>
          proxy(classOf[FileHandle], h) { (op, args, run) =>
            op match
              case "write" =>
                timed(t.current.write += _)(run())
              case "preallocate" =>
                timed(t.current.zeroFill += _)(run())
              case "datasync" | "sync" =>
                timed(t.current.sync += _)(run())
              case _ =>
                run()
          }
        case other =>
          other
    }

  private class TimedLog(log: CommitLog, t: Timings) extends CommitLog:
    override def append(records: IndexedSeq[TxnRecord]): Unit =
      val start = System.nanoTime()
      val g     = Group(records.size)
      g.idle = start - t.lastEnd
      g.bytes = records.iterator.map(_.sizeBytes.toLong).sum
      t.current = g
      log.append(records)
      t.lastEnd = System.nanoTime()
      g.total = t.lastEnd - start
      if t.measuring then
        t.groups += g

    override def readFrom(version: Long): Iterator[TxnRecord] = log.readFrom(version)
    override def lastVersion: Long                            = log.lastVersion
    override def truncateBefore(version: Long): Unit          = log.truncateBefore(version)
    override def close(): Unit                                = log.close()

  private def summary(name: String, values: Seq[Long], groups: Int): String =
    val s                     = values.sorted
    def at(p: Double): Double = s(((s.size - 1) * p).toInt) / 1000.0
    f"  ${name}%-26s mean=${s.sum / 1000.0 / groups}%8.1f p50=${at(0.5)}%8.1f p90=${at(
        0.9
      )}%8.1f p99=${at(0.99)}%8.1f us"

  private def store(args: Seq[String]): Unit =
    val o      = OltpBench.parse(args)
    val dir    = IOPath.parse(o.dir.getOrElse(throw IllegalArgumentException("Set --dir")))
    val t      = Timings()
    val config = OltpConfig().withIsolation(o.isolation).withResolvers(o.resolvers)
    val store  = OltpStore(
      config,
      TimedLog(SegmentCommitLog(dir.resolve("log"), fs = timedFiles(t)), t),
      LsmStore.open(dir.resolve("runs"), BlockCache(BlockCache.defaultStoreBytes))
    )
    val target   = OltpTarget("oltp-disk", store, false)
    val workload = OltpBench.newWorkload(o)
    try
      workload.load(target)
      val timer = Thread(() =>
        Thread.sleep(o.warmup * 1000L)
        t.measuring = true
        Thread.sleep(o.seconds * 1000L)
        t.measuring = false
      )
      timer.start()
      println(OltpBench.run(o, target, workload).report)
      timer.join()
    finally
      target.close()
    val gs = t.groups.toIndexedSeq
    val n  = gs.size
    println(
      f"  groups/s=${n / o.seconds.toDouble}%.0f commits/group=${gs.map(_.records).sum /
          n.toDouble}%.1f KB/group=${gs.map(_.bytes).sum / 1024.0 / n}%.1f"
    )
    Seq[(String, Group => Long)](
      "append"      -> (_.total),
      "  write"     -> (_.write),
      "  zero fill" -> (_.zeroFill),
      "  sync"      -> (_.sync),
      "log idle"    -> (_.idle)
    ).foreach((name, f) => println(summary(name, gs.map(f), n)))
    val (filled, plain) = gs.partition(_.zeroFill > 0)
    println(summary("sync without a zero fill", plain.map(_.sync), plain.size))
    if filled.nonEmpty then
      println(s"  zero fills=${filled.size}")
      println(summary("sync with a zero fill", filled.map(_.sync), filled.size))
    (1 to gs.map(_.records).max).foreach { k =>
      val c = gs.count(_.records == k)
      if c * 50 > n then
        println(f"  groups of ${k}%3d: ${c * 100.0 / n}%.0f%%")
    }

  end store

  /** One writer that appends `size` bytes and syncs, over and over, in one file layout */
  private def syncCase(dir: Path, layout: String, size: Int, seconds: Int): Unit =
    val region = 64L << 20
    val step   = 4L << 20
    val file   = dir.resolve("probe.log")
    java.nio.file.Files.deleteIfExists(file)
    val ch = FileChannel.open(
      file,
      StandardOpenOption.CREATE,
      StandardOpenOption.READ,
      StandardOpenOption.WRITE
    )
    val data  = ByteBuffer.allocateDirect(size)
    val zeros = ByteBuffer.allocateDirect(1 << 20)
    (0 until size).foreach(i => data.put(i, (i * 31 + 7).toByte))
    def fill(from: Long, until: Long): Unit =
      var p = from
      while p < until do
        zeros.clear().limit((until - p).min(1L << 20).toInt)
        p += ch.write(zeros, p)
    try
      if layout == "reused" then
        fill(0, region)
        ch.force(true)
      val times = mutable.ArrayBuffer.empty[Long]
      var pos   = 0L
      var end   =
        if layout == "reused" then
          region
        else
          0L
      val until = System.nanoTime() + seconds * 1000000000L
      while System.nanoTime() < until do
        if pos + size > region then
          pos = 0
          if layout != "reused" then
            ch.truncate(0)
            ch.force(true)
            end = 0
        val t = System.nanoTime()
        data.clear()
        ch.write(data, pos)
        pos += size
        if layout == "zero-filled" && pos > end then
          end = (pos + step).min(region)
          fill(pos, end)
        ch.force(false)
        times += System.nanoTime() - t
      println(
        summary(s"${layout} ${size / 1024}KB", times.toSeq, times.size) +
          f"  ${times.size / seconds.toDouble}%.0f/s"
      )
    finally
      ch.close()
      java.nio.file.Files.deleteIfExists(file)
    end try

  end syncCase

  /** What a thread of the store does, by the innermost frame of its stack that names a step */
  private val steps = Seq(
    "Resolver.check"             -> "check",
    "LsmStore.apply"             -> "apply",
    "LsmStore.freezeIfAbove"     -> "apply",
    "OltpStore.awaitFlush"       -> "wait for flush",
    "TxnRecordCodec$.encode"     -> "encode",
    "SegmentCommitLog.append"    -> "write+sync",
    "ReplicatedCommitLog.append" -> "nodes",
    "MemoryCommitLog.append"     -> "append",
    "LogWriter.take"             -> "idle",
    "LinkedBlockingQueue.poll"   -> "idle",
    "CompletableFuture.complete" -> "answer",
    "OltpStore.publish"          -> "publish",
    "OltpStore.check"            -> "other",
    "HistoryMarker.apply"        -> "other"
  )

  private def stepOf(stack: Array[StackTraceElement]): String = stack
    .iterator
    .map(f => s"${f.getClassName.split('.').last}.${f.getMethodName}")
    .flatMap(f =>
      steps.collectFirst {
        case (name, step) if f == name =>
          step
      }
    )
    .nextOption()
    .getOrElse("other")

  private class Sampler(names: Seq[String]) extends Thread("commit-probe-sampler"):
    setDaemon(true)
    @volatile
    var measuring = true

    val counts = names.map(n => n -> mutable.HashMap.empty[String, Int].withDefaultValue(0)).toMap

    private val watched =
      val all = Thread.getAllStackTraces.keySet().toArray(Array.empty[Thread])
      names.map(n => n -> all.filter(t => t.getName == n && t.isAlive).last)

    override def run(): Unit =
      while measuring do
        watched.foreach((n, t) => counts(n)(stepOf(t.getStackTrace)) += 1)
        Thread.sleep(2)

    def report(name: String): String =
      val c     = counts(name)
      val total = c.values.sum.max(1)
      c.toSeq
        .sortBy(-_._2)
        .collect {
          case (step, n) if n * 100 >= total =>
            s"${step} ${n * 100 / total}%"
        }
        .mkString(", ")

  end Sampler

  private def scaleCase(o: OltpBench.Options, log: String, clients: Int, writes: Int): Unit =
    val config = OltpConfig().withIsolation(o.isolation).withResolvers(o.resolvers)
    val parent = IOPath.parse(o.dir.getOrElse(throw IllegalArgumentException("Set --dir")))
    val dir    = parent / s"${log}-${clients}-${writes}-${System.nanoTime()}"
    val target =
      log match
        case "memory" =>
          OltpTarget.inMemory(config)
        case "disk" =>
          OltpTarget.onDisk(dir, config)
        case "replicated" =>
          OltpTarget.replicated(dir, config, overHttp = true)
        case other =>
          throw IllegalArgumentException(s"Unknown log: ${other}")
    val rows  = 10000000L
    val value = Bytes(Array.tabulate[Byte](100)(i => (i * 31).toByte))
    val blind =
      new Workload:
        override def name: String                 = "blind"
        override def load(target: KvTarget): Unit = ()
        override def runOne(
            target: KvTarget,
            client: Int,
            rnd: java.util.concurrent.ThreadLocalRandom
        ): String =
          target.transact { t =>
            var i = 0
            while i < writes do
              // Keys of this client only, since a conflict would measure the retries
              val key = rnd.nextLong(rows / clients) * clients + client
              t.put(Bytes("k") ++ Bytes.ofLong(key), value)
              i += 1
          }
          "commit"
    try
      val sampler = Sampler(Seq("oltp-sequencer", "oltp-log"))
      @volatile
      var before = target.store.stats
      // Starts after the warm-up
      val timer = Thread(() =>
        Thread.sleep(o.warmup * 1000L)
        before = target.store.stats
        sampler.start()
      )
      timer.start()
      val r = OltpBench.run(o.copy(clients = clients), target, blind)
      sampler.measuring = false
      timer.join()
      sampler.join()
      val after = target.store.stats
      val k     = r.kinds.head
      println(
        f"${log}%-10s clients=${clients}%4d writes=${writes}%5d commits/s=${r
            .commitsPerSecond}%8.0f rows/s=${r.commitsPerSecond * writes}%9.0f p50=${k
            .p50Micros}%6dus p99=${k.p99Micros}%7dus commits/group=${(
            after.commits - before.commits
          ).toDouble / (after.groups - before.groups).max(1)}%.1f retries=${r.retries}"
      )
      println(s"    sequencer: ${sampler.report("oltp-sequencer")}")
      println(s"    log:       ${sampler.report("oltp-log")}")
    finally
      target.close()
      FileSystem.deleteRecursively(dir)
    end try

  end scaleCase

  private def scale(args: Seq[String]): Unit =
    val lists       = Set("clients", "writes", "logs")
    val (own, rest) = args.partition(a => lists.contains(a.stripPrefix("--").takeWhile(_ != '=')))
    def list(name: String, default: String): Seq[String] =
      own
        .collectFirst {
          case a if a.startsWith(s"--${name}=") =>
            a.split("=", 2)(1)
        }
        .getOrElse(default)
        .split(",")
        .toSeq
    val o = OltpBench.parse(rest)
    for
      log     <- list("logs", "memory,disk,replicated")
      writes  <- list("writes", "1,10,100,1000")
      clients <- list("clients", "1,4,16,64,256")
    do
      scaleCase(o, log, clients.toInt, writes.toInt)

  private def splitCase(seconds: Int, threads: Int, writes: Int, commits: Int): Unit =
    val rnd    = java.util.Random(1)
    val value  = Some(Bytes(Array.tabulate[Byte](100)(i => (i * 31).toByte)))
    val groups = (2000000 / (writes * commits)).max(1)
    // Per group and thread, the writes of each commit in the thread's key range
    val parts =
      Array.fill(groups) {
        // The commits of a group have different keys, so that none is rejected
        val all =
          Array.tabulate(commits)(c =>
            Array.fill(writes)(rnd.nextInt(10000000 / commits).toLong * commits + c).distinct
          )
        Array.tabulate(threads) { t =>
          all.map(
            _.filter(_ / commits % threads == t)
              .sorted
              .map(k => Write(Bytes("k") ++ Bytes.ofLong(k), value))
              .toIndexedSeq
          )
        }
      }
    val rejected  = java.util.concurrent.atomic.AtomicLong()
    val barrier   = java.util.concurrent.CyclicBarrier(threads)
    val warmupEnd = System.nanoTime() + 3000000000L
    val end       = warmupEnd + seconds * 1000000000L
    @volatile
    var measuredFrom = (0L, 0L)
    @volatile
    var measuredTo = (0L, 0L)
    @volatile
    var stop    = false
    val workers = (0 until threads).map { t =>
      Thread(() =>
        val resolver = Resolver(
          IndexedSeq.empty,
          Some(1000000L),
          Some(Runtime.getRuntime.maxMemory() / 16 / threads)
        )
        // The first check sets the version from which on the resolver knows all writes
        resolver.check(
          CommitRequest(Isolation.SI, 0, IndexedSeq.empty, IndexedSeq.empty, IndexedSeq.empty),
          1
        )
        var memtable = Memtable()
        var g        = 0L
        while !stop do
          val part  = parts((g % groups).toInt)(t)
          val first = g * commits + 1
          var c     = 0
          while c < commits do
            val w = part(c)
            if w.nonEmpty then
              val reason = resolver.check(
                CommitRequest(Isolation.SI, first - 1, IndexedSeq.empty, IndexedSeq.empty, w),
                first + c
              )
              if reason.nonEmpty then
                rejected.incrementAndGet()
            c += 1
          barrier.await()
          c = 0
          while c < commits do
            part(c).foreach(w => memtable.put(w.key, first + c, w.value))
            c += 1
          if memtable.sizeBytes > (64L << 20) / threads then
            memtable = Memtable()
          g += 1
          if t == 0 then
            val now = System.nanoTime()
            if now >= warmupEnd && measuredFrom._1 == 0 then
              measuredFrom = (now, g)
            if now >= end then
              measuredTo = (now, g)
              stop = true
          barrier.await()
        end while
      )
    }
    workers.foreach(_.start())
    workers.foreach(_.join())
    if rejected.get() > 0 then
      throw IllegalStateException(s"${rejected.get()} parts of commits were rejected")
    val s = (measuredTo._1 - measuredFrom._1) / 1e9
    val n = (measuredTo._2 - measuredFrom._2) * commits / s
    println(
      f"split threads=${threads}%2d writes=${writes}%5d commits/group=${commits}%3d commits/s=${n}%8.0f rows/s=${n *
          writes}%9.0f"
    )

  end splitCase

  private def split(args: Seq[String]): Unit =
    val seconds = OltpBench.parse(args).seconds
    for
      (writes, commits) <- Seq(1 -> 128, 10 -> 64, 100 -> 64, 1000 -> 16)
      threads           <- Seq(1, 2, 4, 8, 16)
    do
      splitCase(seconds, threads, writes, commits)

  def main(args: Array[String]): Unit =
    args.toList match
      case "split" :: rest =>
        split(rest)
      case "scale" :: rest =>
        scale(rest)
      case "store" :: rest =>
        store(rest)
      case "sync" :: rest =>
        val o = OltpBench.parse(rest)
        for
          size   <- Seq(1, 4, 8, 16, 64)
          layout <- Seq("append", "zero-filled", "reused")
        do
          syncCase(Path.of(o.dir.get), layout, size << 10, o.seconds)
      case _ =>
        throw IllegalArgumentException("Usage: CommitProbe store|sync|scale|split [options]")

end CommitProbe
