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

import java.lang.management.ManagementFactory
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
  * --seconds per case).
  */
object CommitProbe:
  /** One append of a group by the sequencer; times in nanoseconds */
  private class Group(val records: Int):
    var gap, gapCpu, check, write, zeroFill, sync, total, bytes = 0L

  private class Timings:
    @volatile
    var measuring = false

    val groups = mutable.ArrayBuffer.empty[Group]
    // Used by the sequencer thread only, once the store is open
    var current = Group(0)
    var checkNs = 0L
    var lastEnd = 0L
    var lastCpu = 0L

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
    private val threads = ManagementFactory.getThreadMXBean

    override def append(records: IndexedSeq[TxnRecord]): Unit =
      val start = System.nanoTime()
      val g     = Group(records.size)
      g.gap = start - t.lastEnd
      g.gapCpu = threads.getCurrentThreadCpuTime - t.lastCpu
      g.check = t.checkNs
      g.bytes = records.iterator.map(_.sizeBytes.toLong).sum
      t.current = g
      log.append(records)
      t.checkNs = 0
      t.lastCpu = threads.getCurrentThreadCpuTime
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
    val check  = Resolver.evenSplits(
      config.resolvers,
      Some(config.resolverWindow),
      Some((Runtime.getRuntime.maxMemory() / 16).max(32L << 20))
    )
    val timedCheck: CommitCheck = (r, v) => timed(t.checkNs += _)(check.check(r, v))
    val store                   = OltpStore(
      config,
      TimedLog(SegmentCommitLog(dir.resolve("log"), fs = timedFiles(t)), t),
      LsmStore.open(dir.resolve("runs"), BlockCache(BlockCache.defaultStoreBytes)),
      Some(timedCheck)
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
      "append"                 -> (_.total),
      "  write"                -> (_.write),
      "  zero fill"            -> (_.zeroFill),
      "  sync"                 -> (_.sync),
      "between appends"        -> (_.gap),
      "  cpu"                  -> (_.gapCpu),
      "  of it conflict check" -> (_.check)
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

  def main(args: Array[String]): Unit =
    args.toList match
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
        throw IllegalArgumentException("Usage: CommitProbe store|sync [options]")

end CommitProbe
