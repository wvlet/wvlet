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
package wvlet.lang.engine.exec

import wvlet.lang.engine.expr.*
import wvlet.lang.engine.vector.*

import java.util.concurrent.atomic.AtomicLong
import scala.collection.mutable

/**
  * The spilled state of a hash join's build past the query's spill threshold (`spill_join`, grace
  * hash join): the build rows routed by key hash into [[JoinSpill.Partitions]] partitions, of which
  * those that fit stay in memory (`kept`, the build the join probes as usual) and the rest
  * (`evicted`) are written to one build file each. Probes route the rows of evicted partitions to
  * one probe file per partition ([[JoinSpill.ProbeRouter]]); the join that finishes the build then
  * joins each evicted partition's build and probe files on their own.
  *
  * A partition stays in memory while the query is under its spill threshold and the kept partitions
  * take at most half of it, so the tail that joins the evicted pairs has room; past that, the
  * largest kept partition is written out. Rows with a NULL key all go to partition 0 on both sides,
  * so NULL-equal keys (INTERSECT / EXCEPT) still meet. Built by one thread; probe files take blocks
  * from several
  *
  * With `probeBloom` (`spill_join_probe_bloom`), every routed row's key hash (kept partitions' too,
  * so that a partition evicted late is covered) goes into one Bloom filter of a fixed size
  * ([[JoinSpill.BloomFraction]] of the spill threshold). A probe row of an evicted partition whose
  * key the filter rules out then joins the in-memory table instead of going to the partition's
  * probe file: no kept build row has a key of its partition, so it matches nothing there, and the
  * join drops it (inner, semi) or emits it unmatched (left, anti), as the partition's join would
  * have. The filter is dropped when the build fills it too much to rule out many keys. With a
  * runner of several tasks (`fillRunner`), they fill it ([[BloomFill]])
  *
  * With a runner of several tasks as `routeRunner` (`spill_build_routing_tasks`), a task hashes
  * each batch, adds its keys to the Bloom filter, and gathers its rows per partition, and others
  * encode the blocks of evicted partitions. The building thread takes the results in input order,
  * so it alone decides which partitions stay, and a partition's rows keep the input order
  *
  * @param depth
  *   0 for a join's own build, 1 for the build of an evicted partition split again
  */
final class JoinSpill(
    schema: Schema,
    keys: IndexedSeq[VExpr],
    memory: MemoryContext,
    val depth: Int,
    probeBloom: Boolean = false,
    fillRunner: TaskRunner = TaskRunner.Sequential,
    routeRunner: TaskRunner = TaskRunner.Sequential
):
  import JoinSpill.*

  private val space = memory.spillSpace
  private val types = keys.map(_.ptype)
  val seed: Int     = SeedBase + depth

  /** The build file of each evicted partition */
  val buildFiles: Array[SpillFile] = new Array[SpillFile](Partitions)

  /** The probe file of each evicted partition, once a probe routed rows to it */
  val probeFiles: Array[SpillFile] = new Array[SpillFile](Partitions)

  /** Whether each partition was written to its build file */
  val evicted: Array[Boolean] = new Array[Boolean](Partitions)

  private val hasher     = GroupTable(types)
  private val kept       = Array.fill(Partitions)(mutable.ArrayBuffer.empty[Batch])
  private val keptBytes  = new Array[Long](Partitions)
  private val keptMemory = Array.fill(Partitions)(memory.child())
  private var keptTotal  = 0L
  private val keptCap    = math.max(1L, memory.spillThresholdBytes / 2)
  // Rows of evicted partitions not written yet: per partition at most BlockRows rows or
  // BlockBytes, and at most MaxPendingBytes over all of them (estimated)
  private val pending      = Array.fill(Partitions)(mutable.ArrayBuffer.empty[Batch])
  private val pendingRows  = new Array[Int](Partitions)
  private val pendingBytes = new Array[Long](Partitions)
  private var pendingTotal = 0L

  // The Bloom filter of every routed row's key hash, null without `probeBloom` or once dropped,
  // and its reservation
  private val bloomMemory = memory.child()
  @volatile
  private var bloom: Array[Long] = null

  private var bloomShift = 0
  // Rows added, and past how many the filter would be too full (a fill of MaxBloomFill at 4 bits
  // per row): a build of more rows drops it at once instead of filling it in vain
  private var bloomRows    = 0L
  private var bloomMaxRows = 0L
  // The tasks that fill it, null when this thread does (or once the build is read)
  private var fill: BloomFill = null
  // A split partition's probe rows already passed the filter of the build it came from
  if probeBloom && depth == 0 then
    val words = Integer.highestOneBit(
      math.max(
        MinBloomWords,
        math.min(MaxBloomWords, memory.spillThresholdBytes / BloomFraction / 8).toInt
      )
    )
    bloomMemory.reserve(8L * words)
    bloom = new Array[Long](words)
    bloomShift = 64 - Integer.numberOfTrailingZeros(words)
    bloomMaxRows = (-math.log(1 - MaxBloomFill) * words * 64 / 4).toLong
    if !routesInTasks(memory, routeRunner) then
      fill = BloomFill.of(bloom, bloomShift, types, fillRunner, memory)

  // The tasks that route batches, and those that encode blocks; null when this thread does both
  private var routing: OrderedTasks[Array[Batch]] = null
  private var writing: OrderedTasks[Encoded]      = null
  if routesInTasks(memory, routeRunner) then
    val cap = BloomFill.capBytes(memory.spillThresholdBytes)
    val n   = 2 * routeRunner.parallelism
    routing = OrderedTasks(routeRunner, memory, cap, n, place)
    writing = OrderedTasks(
      routeRunner,
      memory,
      cap,
      n,
      e => e.file.appendBlock(e.block, e.rows, e.estimatedBytes)
    )

  /** Route the rows of a compacted batch to their partitions */
  def add(c: Batch): Unit =
    val n = c.size
    if n == 0 then
      return
    if routing != null then
      countBloomRows(n)
      val words = bloom
      // The rows and their copy per partition
      if !routing.submit(2 * MemoryContext.estimatedBytes(c))(() => routeAndFill(c, words)) then
        place(routeAndFill(c, words))
      else
        batchesRouted.incrementAndGet()
      return
    val raw   = keys.map(_.eval(c)).toArray
    val h     = seededHashes(hasher, raw, n, seed)
    val parts = partitionsOf(h, raw, n)
    countBloomRows(n)
    if bloom != null && (fill == null || !fill.add(raw, n, h)) then
      addToBloom(bloomHashes(colHashers, raw, n, h), raw, n)
    place(gatherByPartition(c, parts))

  end add

  // Count rows about to enter the Bloom filter, dropping it when they would fill it too much
  private def countBloomRows(n: Int): Unit =
    if bloom != null then
      bloomRows += n
      if bloomRows > bloomMaxRows then
        endFill()
        dropBloom()
        bloomsDropped.incrementAndGet()

  // What a task does for a batch: `words` is the Bloom filter to add its keys to, or null
  private def routeAndFill(c: Batch, words: Array[Long]): Array[Batch] =
    QueryToken.check()
    val n   = c.size
    val raw = keys.map(_.eval(c)).toArray
    val h   = seededHashes(GroupTable(types), raw, n, seed)
    if words != null then
      BloomFill.addAll(words, bloomShift, bloomHashes(bloomHashers(types), raw, n, h), raw, n)
    gatherByPartition(c, partitionsOf(h, raw, n))

  // Give each partition its rows of a batch, null for none
  private def place(pieces: Array[Batch]): Unit =
    var p = 0
    while p < Partitions do
      val piece = pieces(p)
      if piece != null then
        if evicted(p) then
          addPending(p, piece)
        else
          keep(p, piece)
      p += 1

  private def keep(p: Int, piece: Batch): Unit =
    val bytes = JoinBuild.inputBytes(piece)
    var done  = false
    while !done do
      if keptTotal + bytes <= keptCap && keptMemory(p).tryReserve(bytes) then
        kept(p) += piece
        keptBytes(p) += bytes
        keptTotal += bytes
        done = true
      else
        val victim = largestKept(p)
        evict(victim)
        if victim == p then
          addPending(p, piece)
          done = true

  // The kept partition with the most bytes, `p` (the one asking) when it holds the most or none
  // other holds any
  private def largestKept(p: Int): Int =
    var best = p
    var q    = 0
    while q < Partitions do
      if !evicted(q) && keptBytes(q) > keptBytes(best) then
        best = q
      q += 1
    best

  private def evict(p: Int): Unit =
    evicted(p) = true
    kept(p).foreach(addPending(p, _))
    kept(p).clear()
    keptTotal -= keptBytes(p)
    keptBytes(p) = 0
    keptMemory(p).release()
    flush(p)
    partitionsEvicted.incrementAndGet()

  private def addPending(p: Int, piece: Batch): Unit =
    val bytes = MemoryContext.estimatedBytes(piece)
    pending(p) += piece
    pendingRows(p) += piece.size
    pendingBytes(p) += bytes
    pendingTotal += bytes
    if pendingRows(p) >= BlockRows || pendingBytes(p) >= BlockBytes then
      flush(p)
    else if pendingTotal >= MaxPendingBytes then
      (0 until Partitions).foreach(flush)

  private def flush(p: Int): Unit =
    if pending(p).nonEmpty then
      if buildFiles(p) == null then
        buildFiles(p) = space.newFile(schema)
      val file   = buildFiles(p)
      val pieces = pending(p).toSeq
      if writing == null then
        file.append(Batch.concat(schema, pieces))
      else
        def encode(): Encoded =
          val b = Batch.concat(schema, pieces)
          Encoded(
            file,
            SpillBlocks.encode(b, file.latin1Strings),
            b.size,
            MemoryContext.estimatedBytes(b)
          )
        // The pieces, their concatenated copy, and the block
        if !writing.submit(3 * pendingBytes(p))(() => encode()) then
          val e = encode()
          file.appendBlock(e.block, e.rows, e.estimatedBytes)
      pending(p).clear()
      pendingRows(p) = 0
      pendingTotal -= pendingBytes(p)
      pendingBytes(p) = 0

  // One hasher per key column for the Bloom filter's hashes of keys of several columns
  private val colHashers = bloomHashers(types)

  // Rows with a NULL key stay out: they never match (or, NULL-equal, go to partition 0 regardless)
  private def addToBloom(h: Array[Long], raw: Array[Vec], n: Int): Unit =
    val b = bloom
    var i = 0
    while i < n do
      if !anyNull(raw, i) then
        val x = h(i)
        b((x >>> bloomShift).toInt) |= RowKeyFilter.maskOf(x)
      i += 1

  /**
    * Whether the build may have a row whose Bloom hash ([[JoinSpill.bloomHashes]]) is `x` (true
    * without a filter). Only for probe rows with no NULL key
    */
  private[exec] def mayContain(x: Long): Boolean =
    val b = bloom
    b == null || {
      val m = RowKeyFilter.maskOf(x)
      (b((x >>> bloomShift).toInt) & m) == m
    }

  /** Whether probes test the Bloom filter */
  def hasBloom: Boolean = bloom != null

  // Drop a filter whose set bits would let most absent keys through (4 bits per key: a key passes
  // about as often as 4 bits of a word are all set)
  private def checkBloom(): Unit =
    val b = bloom
    if b != null then
      var set = 0L
      var i   = 0
      while i < b.length do
        set += java.lang.Long.bitCount(b(i))
        i += 1
      if set > (b.length.toLong * 64 * MaxBloomFill).toLong then
        dropBloom()
        bloomsDropped.incrementAndGet()

  // Wait for the tasks filling the filter, before it is read or dropped
  private def endFill(): Unit =
    if routing != null then
      routing.drain()
    if fill != null then
      fill.drain()
      fill = null

  private[exec] def bloomWords: Array[Long] = bloom

  private def dropBloom(): Unit =
    bloom = null
    bloomMemory.release()

  /** The rows written to build files */
  def spilledRows: Long = buildFiles.iterator.filter(_ != null).map(_.rows).sum

  /** Whether any partition was written out */
  def anyEvicted: Boolean = evicted.contains(true)

  /**
    * Write the rest of the evicted partitions and close their build files; the kept partitions'
    * batches, whose reservations stay until [[releaseKept]]
    */
  def finish(): Seq[Batch] =
    endFill()
    val flushed = mutable.ArrayBuffer.empty[SpillFile]
    var p       = 0
    while p < Partitions do
      if evicted(p) then
        flush(p)
        if buildFiles(p) != null then
          flushed += buildFiles(p)
      p += 1
    if writing != null then
      writing.drain()
    flushed.foreach(_.finish())
    if anyEvicted then
      checkBloom()
    else
      dropBloom()
    kept.toSeq.flatMap(_.toSeq)

  /** Return the kept partitions' reservations, once the build counts its table instead */
  def releaseKept(): Unit =
    keptMemory.foreach(_.release())
    kept.foreach(_.clear())

  /** Give up a build that failed while reading: its reservations and files */
  def discard(): Unit =
    if fill != null then
      fill.abort()
      fill = null
    if routing != null then
      routing.abort()
      writing.abort()
    releaseKept()
    releaseBloom()
    (0 until Partitions).foreach(delete)

  /** Append probe rows of evicted partition `p`, encoded by the calling thread */
  def appendProbe(p: Int, probeSchema: Schema, b: Batch): Unit =
    val c     = b.compact()
    val block = SpillBlocks.encode(c, space.latin1Strings)
    val bytes = MemoryContext.estimatedBytes(c)
    synchronized {
      if probeFiles(p) == null then
        probeFiles(p) = space.newFile(probeSchema)
      probeFiles(p).appendBlock(block, c.size, bytes)
    }

  /**
    * Close the probe files and drop the Bloom filter: every probe of the build has routed its rows
    */
  def finishProbes(): Unit = synchronized {
    dropBloom()
    probeFiles.foreach { f =>
      if f != null then
        f.finish()
    }
  }

  /** Drop the Bloom filter and return its reservation (after an early close) */
  def releaseBloom(): Unit = synchronized(dropBloom())

  /** Delete the files of partition `p`, once joined (or after an early close) */
  def delete(p: Int): Unit =
    Option(buildFiles(p)).foreach(_.delete())
    Option(probeFiles(p)).foreach(_.delete())
    buildFiles(p) = null
    probeFiles(p) = null

  /** A router of probe rows for one probe copy of the join */
  def probeRouter(probeSchema: Schema, probeKeys: IndexedSeq[VExpr]): ProbeRouter = ProbeRouter(
    this,
    probeSchema,
    probeKeys,
    types
  )

end JoinSpill

object JoinSpill:
  // A block of a partition's build file, encoded by a task
  private final class Encoded(
      val file: SpillFile,
      val block: Array[Byte],
      val rows: Int,
      val estimatedBytes: Long
  )

  /** Batches of spilled builds routed in tasks (for tests and benches) */
  val batchesRouted: AtomicLong = AtomicLong(0)

  // Whether tasks of `runner` route a build: as with BloomFill, a small threshold's cap holds too
  // few batches for tasks to overlap
  private def routesInTasks(memory: MemoryContext, runner: TaskRunner): Boolean =
    AtomicWords.isSupported && runner.parallelism > 1 &&
      BloomFill.capBytes(memory.spillThresholdBytes) >= BloomFill.minCapBytes

  /** The rows of `c` per partition in row order, null for a partition without rows */
  private def gatherByPartition(c: Batch, parts: Array[Int]): Array[Batch] = rowsByPartition(
    parts,
    c.size
  ).map { r =>
    if r == null then
      null
    else if r.length == c.size then
      c
    else
      c.gather(r, r.length)
  }

  /** The partitions a spilled build splits into */
  inline val Partitions = 64

  private inline val PartitionShift = 26

  /** Rows of one partition gathered into each block of its file, at most */
  inline val BlockRows = 65536

  /** Estimated bytes of one partition's rows gathered into each block of its file, at most */
  inline val BlockBytes = 4L << 20

  /** Estimated bytes of evicted partitions' rows a build holds before writing them, at most */
  inline val MaxPendingBytes = 32L << 20

  // Hash seeds of a build split for the first and the second time; nonzero, so that the bits
  // routing a row to a spill partition don't pick the in-memory table's partition too
  private val SeedBase = 0x5bd1

  /** Partitions written out (for tests) */
  val partitionsEvicted: AtomicLong = AtomicLong(0)

  /** Spill tails split into one task per partition (for tests) */
  val splitTails: AtomicLong = AtomicLong(0)

  /** Spill tails over several spilled builds run in stages of tasks (for tests) */
  val stagedTails: AtomicLong = AtomicLong(0)

  /** Builds marked spilled that returned to memory, with nothing evicted (for tests) */
  val unspilled: AtomicLong = AtomicLong(0)

  /** Spilled partitions joined (for tests) */
  val partitionsJoined: AtomicLong = AtomicLong(0)

  /** How many times a spilled partition's build may spill again, by another hash */
  inline val MaxDepth = 1

  /** The share of the spill threshold a spilled build's Bloom filter takes (one 64th) */
  inline val BloomFraction = 64L

  /** The Bloom filter's size in 64-bit words, at least and at most (8 KB to 256 MB) */
  inline val MinBloomWords = 1 << 10
  inline val MaxBloomWords = 1 << 25

  /** Above this share of set bits, a spilled build drops its Bloom filter */
  inline val MaxBloomFill = 0.7

  /** Probe rows of evicted partitions a router tests before deciding to keep testing */
  inline val BloomSampleRows = 1 << 16

  /** Above this share of tested rows passing, a router stops testing the Bloom filter */
  inline val MaxBloomPassRate = 0.9

  /** Bloom filters dropped as too full, and probe rows they ruled out (for tests) */
  val bloomsDropped: AtomicLong    = AtomicLong(0)
  val bloomSkippedRows: AtomicLong = AtomicLong(0)

  /** The per-column hashers of [[bloomHashes]], none for a key of one column */
  def bloomHashers(types: IndexedSeq[PType]): IndexedSeq[GroupTable] =
    if types.size == 1 then
      IndexedSeq.empty
    else
      types.map(t => GroupTable(IndexedSeq(t)))

  /**
    * The Bloom filter's 64-bit hash of each row's keys: a remix of the seeded key hash `h` for one
    * key column, so that its bits are not those picking the partition; for several columns, each
    * column's own hash mixed in turn. [[GroupTable]] combines columns as `31 * h + x` into 32 bits,
    * which keeps few distinct values for small integer keys (TPC-DS q78's (year, item, customer):
    * ~8M sums for ~10^11 pairs), so a filter over it would rule out almost nothing
    */
  def bloomHashes(
      hashers: IndexedSeq[GroupTable],
      raw: Array[Vec],
      n: Int,
      h: Array[Int]
  ): Array[Long] =
    val out = new Array[Long](n)
    if hashers.isEmpty then
      var i = 0
      while i < n do
        out(i) = RowKeyFilter.mix(h(i).toLong ^ 0x2545f4914f6cdd1dL)
        i += 1
    else
      var k = 0
      while k < hashers.size do
        val hk = hashers(k).keyHashes(Array(raw(k)), n)
        var i  = 0
        while i < n do
          out(i) = RowKeyFilter.mix(out(i) * 0x9e3779b97f4a7c15L + (hk(i) & 0xffffffffL))
          i += 1
        k += 1
    out

  private[exec] inline def anyNull(raw: Array[Vec], i: Int): Boolean =
    var k = 0
    var r = false
    while k < raw.length && !r do
      val nl = raw(k).nulls
      r = nl != null && nl(i)
      k += 1
    r

  /** The seeded hash of each row's keys */
  def seededHashes(hasher: GroupTable, keys: Array[Vec], n: Int, seed: Int): Array[Int] =
    val h = hasher.keyHashes(keys, n)
    AggSpillRouter.reseed(h, n, seed)
    h

  /** The partition of each row: by a seeded hash of its keys, 0 when a key is NULL */
  def partitionsOf(hasher: GroupTable, keys: Array[Vec], n: Int, seed: Int): Array[Int] =
    partitionsOf(seededHashes(hasher, keys, n, seed), keys, n)

  /** The partition of each row by its seeded hash `h`, 0 when a key is NULL */
  def partitionsOf(h: Array[Int], keys: Array[Vec], n: Int): Array[Int] =
    val out = new Array[Int](n)
    var i   = 0
    while i < n do
      out(i) = h(i) >>> PartitionShift
      i += 1
    keys.foreach { k =>
      if k.nulls != null then
        var j = 0
        while j < n do
          if k.nulls(j) then
            out(j) = 0
          j += 1
    }
    out

  /**
    * The rows of each partition in row order, null for a partition without rows; rows of partition
    * -1 belong to none
    */
  def rowsByPartition(parts: Array[Int], n: Int): Array[Array[Int]] =
    val counts = new Array[Int](Partitions)
    var i      = 0
    while i < n do
      if parts(i) >= 0 then
        counts(parts(i)) += 1
      i += 1
    val out = new Array[Array[Int]](Partitions)
    var p   = 0
    while p < Partitions do
      if counts(p) > 0 then
        out(p) = new Array[Int](counts(p))
      p += 1
    val pos = new Array[Int](Partitions)
    i = 0
    while i < n do
      val q = parts(i)
      if q >= 0 then
        out(q)(pos(q)) = i
        pos(q) += 1
      i += 1
    out

  /**
    * Routes one probe copy's rows: those of kept partitions return to the join, those of evicted
    * partitions are buffered and appended to their probe files, at most [[ProbeRouter.MaxBuffered]]
    * estimated bytes at once (parts run without a memory context, so this bounds them)
    */
  final class ProbeRouter(
      spill: JoinSpill,
      schema: Schema,
      keys: IndexedSeq[VExpr],
      buildTypes: IndexedSeq[PType]
  ):
    private val hasher     = GroupTable(buildTypes)
    private val colHashers = bloomHashers(buildTypes)
    private val buffered   = Array.fill(Partitions)(mutable.ArrayBuffer.empty[Batch])
    private var bytes      = 0L
    // Whether this copy tests the build's Bloom filter, and the evicted rows it tested and passed
    private var testing = spill.hasBloom
    private var tested  = 0L
    private var passed  = 0L

    /**
      * The rows of `b` to probe the in-memory table with (null for none): those of kept partitions,
      * and those of evicted partitions the Bloom filter rules out; buffers the others
      */
    def route(b: Batch): Batch =
      val n     = b.size
      val raw   = keys.map(_.eval(b)).toArray
      val h     = seededHashes(hasher, raw, n, spill.seed)
      val parts = partitionsOf(h, raw, n)
      // The Bloom hashes, once a row of an evicted partition needs them
      var bh: Array[Long] = null
      val keep            = new Array[Int](n)
      var nk              = 0
      var i               = 0
      var t               = 0L
      var ps              = 0L
      while i < n do
        val p = parts(i)
        if !spill.evicted(p) then
          keep(nk) = i
          nk += 1
        else if testing && !anyNull(raw, i) then
          t += 1
          if bh == null then
            bh = bloomHashes(colHashers, raw, n, h)
          if spill.mayContain(bh(i)) then
            ps += 1
          else
            // Its partition's build rows don't have its key: it matches nothing
            keep(nk) = i
            nk += 1
            parts(i) = -1
        i += 1
      if t > 0 then
        countTested(t, ps)
      if nk == n then
        return b
      val rows = rowsByPartition(parts, n)
      var p    = 0
      while p < Partitions do
        val r = rows(p)
        if r != null && spill.evicted(p) then
          val piece = b.gather(r, r.length)
          buffered(p) += piece
          bytes += MemoryContext.estimatedBytes(piece)
        p += 1
      if bytes >= ProbeRouter.MaxBuffered then
        flush()
      if nk == 0 then
        null
      else
        b.take(java.util.Arrays.copyOf(keep, nk), nk)

    end route

    private def countTested(t: Long, ps: Long): Unit =
      tested += t
      passed += ps
      bloomSkippedRows.addAndGet(t - ps)
      if tested >= BloomSampleRows then
        // A filter passing most rows costs a lookup per row for little
        if passed > tested * MaxBloomPassRate then
          testing = false
        tested = 0L
        passed = 0L

    /** Append every buffered row to its probe file */
    def flush(): Unit =
      var p = 0
      while p < Partitions do
        if buffered(p).nonEmpty then
          spill.appendProbe(p, schema, Batch.concat(schema, buffered(p).toSeq))
          buffered(p).clear()
        p += 1
      bytes = 0L

  end ProbeRouter

  object ProbeRouter:
    /** The most probe bytes one copy buffers before writing them */
    inline val MaxBuffered = 4L << 20

end JoinSpill

/**
  * The build keys a spilled build's runtime filters need, collected while the build routes its
  * rows: per filtered key the [min, max] range of the valid rows (no NULL key), and their keys
  * while there are at most [[RowKeyFilter.MaxKeys]] of them, so the filters are those an in-memory
  * build of every row would set.
  *
  * Past `MaxKeys`, an in-memory build sets a bitmap when its range fits one
  * (`large_build_row_filter`). With `bitmaps` (`spilled_build_row_filter`), so does this: the held
  * keys move to a [[SpilledKeyBitmap]] per key, which takes the later ones as they are routed (a
  * filter then is a range when the bitmap gave up)
  */
final class FilterKeys private (
    groups: IndexedSeq[(Int, Seq[RuntimeFilter])],
    keys: IndexedSeq[VExpr],
    bitmaps: Boolean,
    memory: MemoryContext
):
  private val bounds = new Array[(Long, Long)](groups.size)
  private val held   = Array.fill(groups.size)(mutable.ArrayBuffer.empty[Vec])
  private val sample = new Array[Vec](groups.size)
  private val bits   = new Array[SpilledKeyBitmap](groups.size)
  private var rows   = 0L

  /** Add the keys of a compacted build batch */
  def add(c: Batch): Unit =
    val raw         = keys.map(_.eval(c)).toArray
    val (valid, nv) = JoinBuildSteps.validRows(raw, c.size, TaskRunner.Sequential)
    if nv > 0 then
      val before = rows
      rows += nv
      var g = 0
      while g < groups.size do
        val k     = raw(groups(g)._1)
        val range = JoinBuildSteps.keyRange(k, valid, nv, TaskRunner.Sequential)
        range.foreach { (lo, hi) =>
          val b = bounds(g)
          bounds(g) =
            if b == null then
              (lo, hi)
            else
              (math.min(b._1, lo), math.max(b._2, hi))
        }
        if rows <= RowKeyFilter.MaxKeys then
          held(g) += k.gather(valid, nv)
        else
          // Crossing MaxKeys: the held keys' bits, then every later batch's
          if bitmaps && before <= RowKeyFilter.MaxKeys && range.nonEmpty then
            startBitmap(g)
          held(g).clear()
          if bits(g) != null then
            range match
              case Some((lo, hi)) =>
                bits(g).add(k, valid, nv, lo, hi)
              case None =>
                // Keys without a range can't be added: a filter missing them would be wrong
                bits(g).release()
                bits(g) = null
        if sample(g) == null then
          sample(g) = k.gather(valid, 1)
        g += 1
    end if

  end add

  private def startBitmap(g: Int): Unit =
    val b = SpilledKeyBitmap(SpilledKeyBitmap.maxBits(memory), memory)
    // Sized for every key seen, so that it grows only for later ones
    b.cover(bounds(g)._1, bounds(g)._2)
    held(g).foreach { v =>
      val n = v.size
      if n > 0 then
        b.add(v, Array.range(0, n), n, bounds(g)._1, bounds(g)._2)
    }
    bits(g) = b

  /** Return the bitmaps' reservations, when the filters are set another way */
  def release(): Unit = bits.foreach { b =>
    if b != null then
      b.release()
  }

  /** Set the filters from every key added */
  def set(steps: TaskRunner): Unit =
    var g = 0
    while g < groups.size do
      val (k, fs) = groups(g)
      val b       = bounds(g)
      if b != null then
        if rows <= RowKeyFilter.MaxKeys then
          val vs  = held(g).toSeq
          val n   = vs.iterator.map(_.size).sum
          val all = Batch.concatVecs(keys(k).ptype, vs, n)
          RuntimeFilter.setAll(fs, all, Array.range(0, n), n, steps)
        else
          val n      = math.min(rows, Int.MaxValue.toLong).toInt
          val bitmap = Option(bits(g)).flatMap(_.filter(n))
          // Past MaxKeys an in-memory build sets a range per-row filter too
          lazy val perRow = bitmap.orElse(
            RowKeyFilter.of(sample(g), Array.empty[Int], n, b._1, b._2)
          )
          fs.foreach(_.set(b, perRow))
      held(g).clear()
      g += 1

end FilterKeys

object FilterKeys:
  /**
    * The collector of the keys `filters` read, null without filters; its bitmaps reserve in
    * `memory`
    */
  def of(
      filters: Seq[RuntimeFilter],
      keys: IndexedSeq[VExpr],
      bitmaps: Boolean,
      memory: MemoryContext
  ): FilterKeys =
    if filters.isEmpty then
      null
    else
      FilterKeys(filters.groupBy(_.key).toIndexedSeq.sortBy(_._1), keys, bitmaps, memory)
