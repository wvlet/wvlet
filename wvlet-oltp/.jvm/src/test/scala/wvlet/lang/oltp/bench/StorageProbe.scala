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
import wvlet.uni.io.CRC32
import wvlet.uni.io.FileHandle
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.io.OpenMode
import wvlet.uni.io.OpenOptions

import java.nio.ByteBuffer
import java.util.concurrent.CountDownLatch
import java.util.concurrent.atomic.AtomicLong

/**
  * Measures what a store's runs cost in memory, and what reads of a database larger than memory
  * cost when the runs are read block by block.
  *
  *   - `lsm`: builds runs of `records` rows with today's [[LsmStore]], compacts them, and reports
  *     the live heap at each step and the highest live heap during the compaction
  *   - `open`: opens the folder `lsm` left and reports the time and the live heap
  *   - `blocks-load`, `blocks-read`: a prototype that keeps only each run's block index (and Bloom
  *     filter) in memory. It writes `runs` runs whose key ranges overlap, then reads random keys
  *
  * Options (`--name=value`): records, value-bytes, dir, runs, clients, seconds, warmup, cache-mb,
  * block-bytes, bloom (true or false), dist (uniform or zipf).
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

  /** Bytes this process read from the device, on Linux */
  private def deviceReadBytes(): Long =
    val f = IOPath.parse("/proc/self/io")
    if FileSystem.exists(f) then
      scala
        .io
        .Source
        .fromFile("/proc/self/io")
        .getLines()
        .find(_.startsWith("read_bytes"))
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
      case "blocks-load" =>
        blocksLoad(dir, records, vbytes, o.getOrElse("runs", "1").toInt, blockBytes(o))
      case "blocks-read" =>
        blocksRead(dir, records, o)

  private def blockBytes(o: Map[String, String]): Int = o.getOrElse("block-bytes", "4096").toInt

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

  // ---- The block-based prototype ----

  /** A Bloom filter of 10 bits per key and 6 probes */
  private class Bloom(val bits: Array[Long]):
    private def h(key: Bytes): Long =
      var x = 0xcbf29ce484222325L
      var i = 0
      while i < key.length do
        x = (x ^ (key(i) & 0xff)) * 0x100000001b3L
        i += 1
      x = (x ^ (x >>> 32)) * 0x9e3779b97f4a7c15L
      x ^ (x >>> 29)

    private inline def probes(key: Bytes)(inline f: (Int, Long) => Unit): Unit =
      val x = h(key)
      val d = (x >>> 33) | 1
      var i = 0
      while i < 6 do
        val b = java.lang.Long.remainderUnsigned(x + i * d, bits.length * 64L)
        f((b >>> 6).toInt, 1L << (b & 63))
        i += 1

    def add(key: Bytes): Unit           = probes(key)((w, m) => bits(w) |= m)
    def mayContain(key: Bytes): Boolean =
      var all = true
      probes(key)((w, m) => all &= (bits(w) & m) != 0)
      all

  private class BlockFile(
      val name: String,
      h: FileHandle,
      refs: Array[BlockRun.BlockRef],
      bloom: Bloom
  ):
    def get(key: Bytes, cache: BlockCache, useBloom: Boolean): Option[Versioned] =
      if useBloom && !bloom.mayContain(key) then
        None
      else
        var lo = 0
        var hi = refs.length
        while lo < hi do
          val mid = (lo + hi) >>> 1
          if refs(mid).firstKey <= key then
            lo = mid + 1
          else
            hi = mid
        if lo == 0 then
          None
        else
          val r = refs(lo - 1)
          val b = cache.get(
            name,
            lo - 1,
            r.length,
            BlockRun.decodeBlock(name, r, h.read(r.offset, r.length))
          )
          val j = b.lowerBound(key, Long.MaxValue)
          if j < b.size && b.key(j) == key then
            Some(b.entry(j))
          else
            None

  end BlockFile

  private def blocksLoad(
      dir: IOPath,
      records: Long,
      vbytes: Int,
      runs: Int,
      blockBytes: Int
  ): Unit =
    FileSystem.createDirectoryIfNotExists(dir)
    val start = System.nanoTime()
    var total = 0L
    for r <- 0 until runs do
      val h = FileSystem.openFile(dir / s"b${r}", OpenOptions.default.withMode(OpenMode.Truncate))
      val meta = java
        .io
        .DataOutputStream(
          java.io.BufferedOutputStream(java.io.FileOutputStream(s"${dir}/b${r}.meta"))
        )
      val block         = java.io.ByteArrayOutputStream()
      val bloom         = Bloom(new Array[Long](((records / runs + 1) * 10 / 64 + 1).toInt))
      var first         = Option.empty[Bytes]
      var offset        = 0L
      var blocks        = 0
      def flush(): Unit = first.foreach { k =>
        val b = block.toByteArray
        h.append(b)
        meta.writeLong(offset)
        meta.writeInt(b.length)
        meta.writeInt(CRC32.compute(b, 0, b.length))
        meta.writeInt(k.length)
        meta.write(k.toArray)
        offset += b.length
        blocks += 1
        block.reset()
        first = None
      }
      var i = r.toLong
      while i < records do
        val k = key(i)
        val v = value(i, vbytes)
        if block.size() > 0 && block.size() + 16 + k.length + v.length > blockBytes then
          flush()
        if first.isEmpty then
          first = Some(k)
        bloom.add(k)
        val buf = ByteBuffer.allocate(16 + k.length + v.length)
        buf.putInt(k.length).put(k.toArray).putLong(1L).putInt(v.length).put(v.toArray)
        block.write(buf.array())
        i += runs
      flush()
      meta.writeInt(-1)
      meta.writeInt(bloom.bits.length)
      bloom.bits.foreach(meta.writeLong)
      meta.close()
      java.nio.file.Files.writeString(java.nio.file.Path.of(s"${dir}/b${r}.count"), blocks.toString)
      h.datasync()
      h.close()
      total += offset
    end for
    println(s"blocks-load records=${records} runs=${runs} file_mb=${mb(total)} s=${seconds(start)}")

  end blocksLoad

  private def openBlocks(dir: IOPath, r: Int): BlockFile =
    val n  = java.nio.file.Files.readString(java.nio.file.Path.of(s"${dir}/b${r}.count")).trim.toInt
    val in = java
      .io
      .DataInputStream(java.io.BufferedInputStream(java.io.FileInputStream(s"${dir}/b${r}.meta")))
    val refs =
      Array.fill(n) {
        val offset = in.readLong()
        val length = in.readInt()
        val crc    = in.readInt()
        val k      = new Array[Byte](in.readInt())
        in.readFully(k)
        BlockRun.BlockRef(offset, length, crc, Bytes(k))
      }
    require(in.readInt() == -1)
    val bits = Array.fill(in.readInt())(in.readLong())
    in.close()
    BlockFile(
      s"b${r}",
      FileSystem.openFile(dir / s"b${r}", OpenOptions.readOnly),
      refs,
      Bloom(bits)
    )

  private def blocksRead(dir: IOPath, records: Long, o: Map[String, String]): Unit =
    val base     = liveHeap()
    val runs     = o.getOrElse("runs", "1").toInt
    val clients  = o.getOrElse("clients", "16").toInt
    val warmup   = o.getOrElse("warmup", "20").toInt
    val secs     = o.getOrElse("seconds", "30").toInt
    val useBloom = o.getOrElse("bloom", "true").toBoolean
    val dist     = o.getOrElse("dist", "uniform")
    val start    = System.nanoTime()
    val files    = (0 until runs).map(openBlocks(dir, _))
    val opened   = seconds(start)
    val metaHeap = liveHeap() - base
    val cache    = BlockCache(o.getOrElse("cache-mb", "512").toLong << 20)
    val zipf     = ZipfianGenerator(records)
    val begin    = System.nanoTime() + warmup * 1000000000L
    val end      = begin + secs * 1000000000L
    val lat      = Array.fill(clients)(OltpBench.LongBuffer())
    val done     = CountDownLatch(clients)
    val error    = java.util.concurrent.atomic.AtomicReference[Throwable]()
    (0 until clients).foreach { c =>
      Thread { () =>
        try
          val rnd = java.util.concurrent.ThreadLocalRandom.current()
          var now = System.nanoTime()
          while now < end do
            val i =
              if dist == "zipf" then
                zipf.nextScrambled(rnd)
              else
                rnd.nextLong(records)
            val k                        = key(i)
            var found: Option[Versioned] = None
            var j                        = 0
            while found.isEmpty && j < files.size do
              found = files(j).get(k, cache, useBloom)
              j += 1
            if found.isEmpty then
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
    val (h0, f0, d0) = (cache.hits, cache.fetches, deviceReadBytes())
    done.await()
    Option(error.get()).foreach(throw _)
    val all   = lat.reduce(_ ++ _).sorted
    val n     = all.length.toDouble
    val fetch = cache.fetches - f0
    println(
      f"blocks-read dist=${dist} runs=${runs} bloom=${useBloom} clients=${clients} reads/s=${n /
          secs}%.0f " + s"p50=${all((n * 0.5).toInt)}us p99=${all((n * 0.99).toInt)}us " +
        f"blocks/read=${fetch / n}%.2f device_kb/read=${(deviceReadBytes() - d0) / 1024.0 /
            n}%.1f " +
        f"hit=${(cache.hits - h0).toDouble /
            (cache.hits - h0 + fetch)}%.3f open_s=${opened} index_heap_mb=${mb(metaHeap)}"
    )

  end blocksRead

end StorageProbe
