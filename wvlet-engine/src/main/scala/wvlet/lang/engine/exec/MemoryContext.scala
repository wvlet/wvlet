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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.query.QueryMemoryUsage
import wvlet.lang.compiler.query.QueryResources
import wvlet.lang.engine.expr.ColRef
import wvlet.lang.engine.expr.VExpr
import wvlet.lang.engine.vector.*

import java.util.concurrent.atomic.AtomicLong
import scala.collection.mutable
import scala.concurrent.duration.FiniteDuration

/**
  * The memory budget shared by the queries of one process (e.g. a server): the bytes every open
  * [[MemoryContext]] reserved, against a soft `capacityBytes`. Reservations past the capacity still
  * succeed; [[isOverCapacity]] tells an admission check to hold new queries until running ones
  * release memory. `queryLimitBytes` is the limit of each query of an engine that sets none.
  *
  * With a `killDelay`, a pool that stays over its capacity that long while more than one query is
  * open kills the query holding the most bytes ([[killLargestIfStillOver]], Trino's low-memory
  * killer): it fails with RESOURCE_EXHAUSTED at its next reservation, morsel part, or result batch
  */
final class MemoryPool(
    val capacityBytes: Long = Long.MaxValue,
    val queryLimitBytes: Long = Long.MaxValue,
    val killDelay: Option[FiniteDuration] = None
):
  private val reserved = AtomicLong(0L)
  // System.nanoTime() since reservations went over the capacity; NotOver while under it
  private val overSince = AtomicLong(MemoryPool.NotOver)
  // The open tracking contexts; guarded by `this`
  private val open = mutable.LinkedHashSet.empty[MemoryContext]
  // The killed query until it closes, and the open count, read without the lock on reservations
  @volatile
  private var victim: MemoryContext = null

  @volatile
  private var openCount = 0

  private val kills = AtomicLong(0L)

  /** Bytes the open queries hold */
  def reservedBytes: Long = reserved.get()

  /** Whether the open queries hold more than the capacity */
  def isOverCapacity: Boolean = reserved.get() > capacityBytes

  /** Queries with an open context */
  def openQueries: Int = openCount

  /** Queries the low-memory killer has killed */
  def killedQueries: Long = kills.get()

  /**
    * A context for one query, failing it past `limitBytes`, or past what `shared` leaves when it is
    * one of several contexts of the query
    */
  def newQuery(
      limitBytes: Long = queryLimitBytes,
      shared: Option[SharedMemoryLimit] = None
  ): MemoryContext =
    val c = MemoryContext(this, limitBytes, shared = shared.orNull)
    synchronized {
      open += c
      openCount = open.size
    }
    c

  private[exec] def closed(c: MemoryContext): Unit = synchronized {
    open -= c
    openCount = open.size
    if victim eq c then
      victim = null
      // The delay starts again once the killed query has released its memory
      if isOverCapacity then
        overSince.set(System.nanoTime())
  }

  /**
    * Count (or with a negative value, return) bytes held outside any query, such as a cluster
    * worker's buffered exchange pages, so that the pool's total includes them
    */
  def holdOutsideQueries(bytes: Long): Unit = add(bytes)

  /** Add (or with a negative value, return) bytes; returns whether the pool is over capacity */
  private[exec] def add(bytes: Long): Boolean =
    val over = reserved.addAndGet(bytes) > capacityBytes
    if over then
      if overSince.get() == MemoryPool.NotOver then
        overSince.compareAndSet(MemoryPool.NotOver, System.nanoTime())
    else if overSince.get() != MemoryPool.NotOver then
      overSince.set(MemoryPool.NotOver)
    over

  /**
    * Kill the open query holding the most bytes when the pool has been over its capacity for at
    * least `killDelay` and more than one query is open: a single query frees nothing for others,
    * and its own limit bounds it. One query at a time: none while a killed one is still open, and
    * the delay starts again when it closes. Returns the killed context, if any. Called on
    * reservations past the capacity and by a server's timer, since a query that holds without
    * growing never reserves
    */
  def killLargestIfStillOver(): Option[MemoryContext] =
    killDelay match
      case Some(delay) if victim == null && openCount > 1 && isOverCapacity =>
        val now = System.nanoTime()
        // A release racing a reservation across the capacity can clear the stamp while the pool
        // is over: start the delay here, so a pool that holds without reserving is still checked
        if overSince.get() == MemoryPool.NotOver then
          overSince.compareAndSet(MemoryPool.NotOver, now)
        val since = overSince.get()
        if since == MemoryPool.NotOver || now - since < delay.toNanos then
          None
        else
          synchronized {
            if open.size <= 1 || victim != null || !isOverCapacity then
              None
            else
              val v = open.maxBy(_.reservedBytes)
              victim = v
              kills.incrementAndGet()
              v.kill(
                s"Query was killed to free memory: it held ${MemoryContext.mb(
                    v.reservedBytes
                  )} of the ${MemoryContext.mb(reservedBytes)} that ${open
                    .size} queries held, over the memory pool's capacity of ${MemoryContext.mb(
                    capacityBytes
                  )} for ${delay
                    .toMillis} ms. Retry when fewer queries run, or raise the memory pool size"
              )
              Some(v)
          }
      case _ =>
        None

  override def toString: String =
    s"MemoryPool(reserved=${MemoryContext.mb(reservedBytes)}, capacity=${
        if capacityBytes == Long.MaxValue then
          "unbounded"
        else
          MemoryContext.mb(capacityBytes)
      }${killDelay.map(d => s", kill after ${d.toMillis} ms").getOrElse("")})"

end MemoryPool

object MemoryPool:
  private val NotOver = Long.MinValue

  @volatile
  private var processPool = MemoryPool()

  /**
    * The pool of the engines of this process, unless an engine is given another: unbounded until a
    * server sets one with [[setProcessPool]], since every engine of a process shares its heap
    */
  def process: MemoryPool = processPool

  /** Make `pool` the [[process]] pool of engines created from now on */
  def setProcessPool(pool: MemoryPool): Unit = processPool = pool

/**
  * One limit for all the contexts of a query in this process: the tasks of a cluster worker, and
  * the output pages it buffers ([[add]]). A context that reserves past it fails with
  * RESOURCE_EXHAUSTED
  */
final class SharedMemoryLimit(val limitBytes: Long):
  private val held = AtomicLong(0L)
  private val peak = AtomicLong(0L)

  /** Bytes the query holds in all of its contexts and pages */
  def bytes: Long = held.get()

  /** The most bytes it held at once */
  def peakBytes: Long = peak.get()

  /** Add (or with a negative value, return) bytes; fails nothing by itself */
  def add(delta: Long): Unit = raisePeak(held.addAndGet(delta))

  private def raisePeak(now: Long): Unit =
    var p = peak.get()
    while now > p && !peak.compareAndSet(p, now) do
      p = peak.get()

  private[exec] def room: Long = limitBytes - held.get()

  /** Add `bytes` unless they would pass the limit */
  private[exec] def tryAdd(bytes: Long): Boolean =
    var now = held.get()
    while now <= limitBytes - bytes && !held.compareAndSet(now, now + bytes) do
      now = held.get()
    val fits = now <= limitBytes - bytes
    if fits then
      raisePeak(now + bytes)
    fits

  private[exec] def check(): Unit =
    val now = held.get()
    if now > limitBytes then
      throw StatusCode
        .RESOURCE_EXHAUSTED
        .newException(
          s"Query exceeded the memory limit of ${MemoryContext.mb(
              limitBytes
            )} that one query has on a cluster worker (reserved ${MemoryContext.mb(now)}). Read " +
            "or keep fewer rows, or give the workers more heap"
        )

end SharedMemoryLimit

/**
  * The bytes one query holds in its large in-memory structures (join build tables, buffered
  * results), reserved from a [[MemoryPool]]. A reservation past `limitBytes` fails the query with
  * RESOURCE_EXHAUSTED. Reservations are kept until [[close]], which returns them all to the pool:
  * the holders keep their rows until the query's operators are dropped. Thread-safe: build steps
  * reserve from worker threads.
  *
  * Operators capture the context of the thread that builds them ([[MemoryContext.current]]), set by
  * `WvletEngine.execute` and re-entered by the planner, so no constructor takes one.
  *
  * A holder that drops its rows before the query ends reserves through a [[child]] and calls
  * [[release]] once it no longer references them: the child's bytes return to the query and the
  * pool then, instead of at [[close]]
  */
final class MemoryContext private[exec] (
    pool: MemoryPool,
    val limitBytes: Long,
    private val parent: MemoryContext = null,
    // The limit over all contexts of the query (the root's); null for none
    private val shared: SharedMemoryLimit = null
) extends QueryMemoryUsage:
  private val reserved = AtomicLong(0L)
  // Bytes held apart from the reservations (the root's): [[holdUnspillable]]
  private val unspillable = AtomicLong(0L)
  // The query's context: limits, kills, and closing are the root's
  private val root: MemoryContext =
    if parent == null then
      this
    else
      parent.root

  // Guarded by the root: releases after the query closed (or after a released ancestor, whose
  // release covered this child's bytes) return nothing
  private var closed = false
  // The most bytes the query held at once (the root's)
  private val peak = AtomicLong(0L)
  // Set by the pool's low-memory killer: the query fails at its next check
  @volatile
  private var killedMessage: String = null

  // The spill threshold and folder (the root's, set by the engine with [[withSpill]])
  @volatile
  private var spillThreshold: Long = Long.MaxValue

  @volatile
  private var spillDirectory: String = null

  // Whether the spill files hold strings as Latin-1 bytes where they fit
  @volatile
  private var spillLatin1 = true

  // Created on the query's first spill; guarded by the root
  private var space: SpillSpace = null

  /** Whether reservations are counted (false for [[MemoryContext.NoOp]]) */
  def isTracking: Boolean = pool != null

  /** Bytes this query holds */
  def reservedBytes: Long = reserved.get() + unspillable.get()

  /**
    * Count `bytes` that the query keeps and nothing can spill against its limit and the pool, but
    * not against its spill threshold: spilling the other holders sooner frees none of them, and
    * would slow the query down. Only when they leave less than the threshold below the limit do the
    * others spill at what is left. Returned when the query closes, or by [[returnUnspillable]]
    */
  private[exec] def holdUnspillable(bytes: Long): Unit =
    if pool != null then
      root.unspillable.addAndGet(bytes)
      root.counted(bytes)
      root.checkKilled()

  /** Return bytes of [[holdUnspillable]]. A no-op after the query closed */
  private[exec] def returnUnspillable(bytes: Long): Unit =
    if pool != null then
      root.synchronized {
        if !root.closed then
          root.unspillable.addAndGet(-bytes)
          root.addToPool(-bytes)
      }

  /**
    * Reserve `bytes` for a structure about to be allocated or just received. Throws
    * RESOURCE_EXHAUSTED when the query's total exceeds its limit; the bytes stay reserved until
    * [[close]]
    */
  def reserve(bytes: Long): Unit =
    if pool != null then
      root.checkKilled()
      if bytes > 0 then
        if parent == null then
          add(bytes)
        else
          parent.reserve(bytes)
          reserved.addAndGet(bytes)

  /**
    * Let this query's holders spill to files under `directory` once it holds more than
    * `thresholdBytes` (on the query's own context). No-op on [[MemoryContext.NoOp]] and where
    * [[SpillCompat]] can't spill
    */
  def withSpill(thresholdBytes: Long, directory: String, latin1Strings: Boolean = true): this.type =
    if pool != null && parent == null && SpillCompat.isSupported then
      spillThreshold = thresholdBytes
      spillDirectory = directory
      spillLatin1 = latin1Strings
    this

  /** Whether holders of this query can spill: a threshold is set and files can be written */
  def canSpill: Boolean =
    pool != null && root.spillDirectory != null && root.spillThreshold < Long.MaxValue

  /** The bytes the query holds above which spillable holders spill (Long.MaxValue for none) */
  def spillThresholdBytes: Long = root.spillThreshold

  // The reservations at which holders spill (the root's): the threshold, or what
  // [[holdUnspillable]] leaves of the limit
  private def spillAt: Long =
    val kept = unspillable.get()
    val own  =
      if kept == 0L then
        spillThreshold
      else
        math.min(spillThreshold, limitBytes - kept)
    if shared == null then
      own
    else
      // What the query's other contexts and pages leave
      math.min(own, reserved.get() + shared.room)

  /** The bytes the query can still reserve below its own limit */
  private[exec] def roomToLimit: Long =
    val r   = root
    val own = r.limitBytes - r.reservedBytes
    if r.shared == null then
      own
    else
      math.min(own, r.shared.room)

  /** The bytes the query can still reserve before it reaches its spill threshold */
  def spillHeadroom: Long =
    if canSpill then
      root.spillAt - root.reserved.get()
    else
      Long.MaxValue

  /**
    * Reserve `bytes` for a holder that can spill instead: false, reserving nothing, when the query
    * would pass its spill threshold, so the holder spills and releases. Without spilling (no-op
    * contexts, Scala.js, no threshold), the same as [[reserve]]
    */
  def tryReserve(bytes: Long): Boolean =
    if !canSpill then
      reserve(bytes)
      true
    else if root.reserved.get() + bytes > root.spillAt then
      root.checkKilled()
      false
    else
      reserve(bytes)
      true

  /**
    * The spill files of this query, created on first use and deleted when the query closes. Only
    * when [[canSpill]]
    */
  def spillSpace: SpillSpace =
    val r = root
    r.synchronized {
      if r.closed then
        throw StatusCode.RESOURCE_EXHAUSTED.newException("The query has ended")
      if r.space == null then
        r.space = SpillCompat.newSpace(r.spillDirectory, r.spillLatin1)
      r.space
    }

  /** Bytes the query wrote to spill files so far */
  def spilledBytes: Long =
    val r = root
    r.synchronized {
      if r.space == null then
        0L
      else
        r.space.bytesWritten
    }

  /**
    * The most bytes the query held at once, counting releases before it ended; kept after [[close]]
    */
  def peakBytes: Long = root.peak.get()

  /** Add what the query spilled and held to `r`, when it ends. A query in a write is part of it */
  private[engine] def addTo(r: QueryResources): Unit =
    if parent == null then
      r.addMemory(Option.when(isTracking)(spilledBytes), Option.when(isTracking)(peakBytes))

  // Whether the queries that run in this context are parts of its write
  private var ofWrite = false

  /**
    * Let the queries that a write runs while it holds rows count in this context, so that the
    * limit, the spill threshold, and the low-memory killer see one query
    */
  private[engine] def forWrite: this.type =
    if pool != null then
      ofWrite = true
    this

  /** The context of a query of this context's write, or None outside a write */
  private[engine] def queryOfWrite: Option[MemoryContext] = Option.when(ofWrite)(child())

  // The estimated bytes of the query's scan parts in flight, and their peak (the root's)
  private val scanInFlight = AtomicLong(0L)
  private val scanPeak     = AtomicLong(0L)

  /**
    * Count `delta` bytes of scan parts in flight ([[ScanDecodeBudget]]): a gauge apart from the
    * reservations, checked against neither the limit nor the spill threshold
    */
  def addScanBytes(delta: Long): Unit =
    if pool != null && delta != 0 then
      val r   = root
      val now = r.scanInFlight.addAndGet(delta)
      var p   = r.scanPeak.get()
      while now > p && !r.scanPeak.compareAndSet(p, now) do
        p = r.scanPeak.get()

  /** The estimated bytes of the query's scan parts in flight */
  def scanBytes: Long = root.scanInFlight.get()

  /** The most estimated bytes of scan parts the query had in flight at once */
  def peakScanBytes: Long = root.scanPeak.get()

  /** The bytes the query can still reserve below its limit and the pool's capacity */
  private[exec] def room: Long =
    if pool == null then
      Long.MaxValue
    else
      math.min(roomToLimit, pool.capacityBytes - pool.reservedBytes)

  /**
    * Reserve `bytes` unless the query would pass its limit or the pool its capacity: false then,
    * reserving nothing and failing nothing. Past the spill threshold it still reserves: for what a
    * query can do without ([[SpilledKeyBitmap]]) but must not fail for
    */
  private[exec] def reserveIfRoom(bytes: Long): Boolean =
    if pool == null || bytes <= 0 then
      true
    else
      val r    = root
      val kept = r.unspillable.get()
      var now  = r.reserved.get()
      var done = false
      var room = r.shared == null || r.shared.tryAdd(bytes)
      val held = room && r.shared != null
      while room && !done do
        room =
          now + kept <= r.limitBytes - bytes && pool.reservedBytes <= pool.capacityBytes - bytes
        if room then
          done = r.reserved.compareAndSet(now, now + bytes)
          if !done then
            now = r.reserved.get()
      if done then
        var c = this
        while c.parent != null do
          c.reserved.addAndGet(bytes)
          c = c.parent
        // Already in the shared limit
        pool.add(bytes)
        var p = r.peak.get()
        while now + kept + bytes > p && !r.peak.compareAndSet(p, now + kept + bytes) do
          p = r.peak.get()
      else if held then
        r.shared.add(-bytes)
      done

  // Count bytes of this root, or return them; whether the pool is over its capacity
  private def addToPool(bytes: Long): Boolean =
    if shared != null then
      shared.add(bytes)
    pool.add(bytes)

  private def add(bytes: Long): Unit =
    reserved.addAndGet(bytes)
    counted(bytes)

  // Add `bytes`, just counted in this query, to the pool, and fail the query past its limit
  private def counted(bytes: Long): Unit =
    val total = reservedBytes
    var p     = peak.get()
    while total > p && !peak.compareAndSet(p, total) do
      p = peak.get()
    if addToPool(bytes) then
      pool.killLargestIfStillOver()
      checkKilled()
    if total > limitBytes then
      throw StatusCode
        .RESOURCE_EXHAUSTED
        .newException(
          s"Query exceeded its memory limit of ${MemoryContext.mb(
              limitBytes
            )} (reserved ${MemoryContext.mb(total)}). Read or keep fewer rows, or raise the " +
            "limit (maxQueryMemory of a server)"
        )
    if shared != null && bytes > 0 then
      shared.check()

  /** Whether the pool's low-memory killer chose this query */
  def isKilled: Boolean = root.killedMessage != null

  private[exec] def kill(message: String): Unit = killedMessage = message

  /**
    * Mark the query failed (e.g. one of its tasks ran out of heap), so that its other tasks fail at
    * their next check ([[checkKilled]]) instead of running on while the failed query closes. No-op
    * on [[MemoryContext.NoOp]], which every untracked query shares. Allocates nothing, as it runs
    * right after an OutOfMemoryError
    */
  def abandon(): Unit =
    if pool != null && root.killedMessage == null then
      root.killedMessage = MemoryContext.AbandonedMessage

  /**
    * Fail the query with RESOURCE_EXHAUSTED if the low-memory killer chose it: called where the
    * engine regains control (reservations, morsel parts, result batches)
    */
  def checkKilled(): Unit =
    val m = root.killedMessage
    if m != null then
      throw StatusCode.RESOURCE_EXHAUSTED.newException(m)

  /** Reserve the estimated size of a batch ([[MemoryContext.estimatedBytes]]) */
  def reserve(b: Batch): Unit =
    if pool != null then
      reserve(MemoryContext.estimatedBytes(b))

  /** Drain every remaining batch of `op`, compacted, reserving each as it arrives */
  def drain(op: Operator): Seq[Batch] =
    if pool == null then
      op.drain()
    else
      val b = Seq.newBuilder[Batch]
      var x = op.next()
      while x != null do
        val c = x.compact()
        reserve(c)
        b += c
        x = op.next()
      b.result()

  /** The rows of `op` in one batch, as [[Operator.materialize]], reserving each batch */
  def materialize(op: Operator): Batch =
    val batches = drain(op)
    if batches.isEmpty then
      Batch.empty(op.schema)
    else
      Batch.concat(op.schema, batches)

  /**
    * A reservation for a structure that grows by units of `unitBytes` (e.g. groups of a hash
    * aggregation), reserving a quarter of its size (at least 64 KB) ahead
    */
  def growing(unitBytes: Long): MemoryContext.Growing = MemoryContext.Growing(this, unitBytes)

  /**
    * A context for one holder of this query: its reservations count in this context (and the
    * query's limit) until the holder calls [[release]]. [[MemoryContext.NoOp]] for a no-op context
    */
  def child(): MemoryContext =
    if pool == null then
      this
    else
      MemoryContext(pool, limitBytes, this)

  /**
    * Return a child's reservations to the query and the pool, once its holder no longer references
    * the rows they counted. Idempotent; a no-op after the query closed. On the query's own context,
    * the same as [[close]]
    */
  def release(): Unit =
    if pool != null then
      if parent == null then
        close()
      else
        root.synchronized {
          val r       = reserved.getAndSet(0L)
          var covered = root.closed
          var a       = parent
          while !covered && a != null do
            covered = a.closed
            a = a.parent
          closed = true
          if r != 0 && !covered then
            var c = parent
            while c != null do
              c.reserved.addAndGet(-r)
              if c.parent == null then
                c.addToPool(-r)
              c = c.parent
        }

  /** Return every reservation of the query to the pool. Idempotent; on a child, [[release]] */
  def close(): Unit =
    if pool != null then
      if parent != null then
        release()
      else
        val s = synchronized {
          closed = true
          val r = reserved.getAndSet(0L) + unspillable.getAndSet(0L)
          addToPool(-r)
          space
        }
        // The spill files go with the query, on success, failure, or kill
        if s != null then
          s.close()
        pool.closed(this)

  override def toString: String =
    if pool == null then
      "MemoryContext(no-op)"
    else
      s"MemoryContext(reserved=${MemoryContext.mb(reservedBytes)})"

end MemoryContext

object MemoryContext:
  /** A context that counts nothing: operators built outside a query, or `memory_accounting` off */
  val NoOp: MemoryContext = MemoryContext(null, Long.MaxValue)

  private val ambient =
    new ThreadLocal[MemoryContext]:
      override def initialValue(): MemoryContext = NoOp

  /** The context of the query the current thread plans or runs ([[NoOp]] outside one) */
  def current: MemoryContext = ambient.get()

  /** Run `body` with `c` as the current thread's context, restoring the previous one after */
  def withCurrent[A](c: MemoryContext)(body: => A): A =
    val prev = ambient.get()
    if prev eq c then
      body
    else
      ambient.set(c)
      try body
      finally ambient.set(prev)

  /**
    * Whether `e` failed a query over its memory limit: plan-time fallbacks that plan around errors
    * rethrow it instead
    */
  def exceededLimit(e: Throwable): Boolean =
    e match
      case w: WvletLangException =>
        w.statusCode == StatusCode.RESOURCE_EXHAUSTED
      case _ =>
        false

  /**
    * The RESOURCE_EXHAUSTED error of a query that ran the process out of heap (`e`), naming its
    * peak tracked memory and how to give the engine more heap or fail such queries earlier
    */
  def outOfHeap(memory: MemoryContext, e: OutOfMemoryError): WvletLangException =
    val tracked =
      if memory.isTracking then
        s" (peak tracked memory ${mb(memory.peakBytes)})"
      else
        ""
    val detail = Option(e.getMessage).filter(_.nonEmpty).map(m => s" (${m})").getOrElse("")
    StatusCode
      .RESOURCE_EXHAUSTED
      .newException(
        s"Query ran out of heap memory${detail}${tracked}. Give the process more heap " +
          "(-Xmx in JAVA_OPTS on the JVM, GC_MAXIMUM_HEAP_SIZE on Scala Native); a server can " +
          "also fail such queries earlier with --max-query-memory",
        e
      )

  /** The failure that the other tasks of a failed query raise ([[MemoryContext.abandon]]) */
  private[exec] val AbandonedMessage = "The query failed, so its remaining tasks were stopped"

  // Bytes a growing structure reserves ahead of its size, at least
  private val MinAheadBytes = 64L << 10

  /**
    * The reservation of one growing structure, used by one thread: [[ensure]] costs a comparison
    * until the structure outgrows what it reserved
    */
  final class Growing private[MemoryContext] (memory: MemoryContext, unitBytes: Long):
    private val minAheadUnits = math.max(1L, MinAheadBytes / math.max(1L, unitBytes))
    private var reservedUnits = 0L

    /** Reserve for `units` units, before they are allocated */
    def ensure(units: Long): Unit =
      if units > reservedUnits && memory.isTracking then
        val next = units + math.max(units / 4, minAheadUnits)
        memory.reserve((next - reservedUnits) * unitBytes)
        reservedUnits = next

  /** Estimated bytes of one value of type `t` in a vector or a group's key or state */
  private[engine] def valueBytes(t: PType): Long = width(t)

  /**
    * Estimated bytes of one group's `keys`, given a first input batch `b` (or null), read without
    * evaluating or gathering: a string column whose rows reference strings another holder counts
    * ([[StrVec.sharesStrings]]) costs a reference, a dictionary-coded one a reference plus its
    * dictionary's share per row; other keys as [[valueBytes]]
    */
  private[exec] def keyBytes(keys: Seq[VExpr], b: Batch): Long =
    keys
      .map {
        case ColRef(i, PType.Str, _) if b != null =>
          val src = b.deferredSource(i)
          (
            if src != null then
              src
            else
              b.column(i)
          ) match
            case s: StrVec =>
              stringKeyBytes(s)
            case _ =>
              width(PType.Str)
        case k =>
          width(k.ptype)
      }
      .sum

  private def stringKeyBytes(s: StrVec): Long =
    val distinct =
      if s.holdsEntries then
        s.entryStrings.length
      else if s.hasCodes && s.dictSize > 0 then
        s.dictSize
      else
        -1
    if s.sharesStrings then
      8L
    else if distinct >= 0 then
      math.min(width(PType.Str), 8L + width(PType.Str) * distinct / math.max(1, s.size))
    else
      width(PType.Str)

  private[exec] def mb(bytes: Long): String = f"${bytes.toDouble / (1024 * 1024)}%.1f MB"

  // Values sampled per vector, and elements per list or map, to estimate their sizes
  private val ValueSamples = 16
  // Strings sampled per vector to estimate their sizes
  private val StringSamples = 16
  // Bytes of a JVM String around its characters: object header, fields, and array header
  private val StringOverhead = 40

  /**
    * The estimated bytes of a batch's vectors: primitive arrays by width, strings from a sample of
    * their lengths. Deferred columns count their positions and a value width, without gathering
    */
  def estimatedBytes(b: Batch): Long =
    var total = 0L
    var i     = 0
    while i < b.numColumns do
      val src = b.deferredSource(i)
      total += (
        if src != null then
          b.size.toLong * (4 + width(src.ptype))
        else
          estimatedBytes(b.column(i))
      )
      i += 1
    total

  /** The estimated bytes of one vector */
  def estimatedBytes(v: Vec): Long =
    val n     = v.size.toLong
    val nulls =
      if v.nulls != null then
        v.nulls.length.toLong
      else
        0L
    val values =
      v match
        case s: StrVec =>
          if s.holdsEntries then
            // Codes into shared entries
            4L * n
          else if s.bytesView != null then
            // The rows' share of the source's UTF-8 bytes, their offsets, and a view's index
            val hb   = s.bytesView
            val rows =
              if hb.source == null then
                s.size
              else
                hb.source.size
            val avg =
              if rows > 0 then
                (hb.offsets(rows) - hb.offsets(0)).toDouble / rows
              else
                0.0
            (n * avg).toLong + 4L * n + (
              if hb.index != null then
                4L * n
              else
                0L
            )
          else if s.hasCodes then
            // Per-row references to the dictionary's strings, and their codes
            12L * n
          else if s.sharesStrings then
            // References to strings another holder counts: a dimension's rows gathered to many
            8L * n
          else
            n * (8L + sampledStringBytes(s))
        case o: ObjVec =>
          objectBytes(o)
        case _ =>
          n * width(v.ptype)
    values + nulls

  end estimatedBytes

  /**
    * The dictionaries that the string columns of some batches hold codes of. [[estimatedBytes]]
    * leaves them out, as their scan holds them: a holder that keeps the batches after it counts
    * them
    */
  final class Dictionaries:
    private val seen = java
      .util
      .Collections
      .newSetFromMap(java.util.IdentityHashMap[Array[String], java.lang.Boolean]())

    /** The estimated bytes of those of `b` that no batch before it had */
    def bytesOfNew(b: Batch): Long =
      b.columns
        .iterator
        .collect { case s: StrVec =>
          if s.holdsEntries then
            s.entryStrings
          else
            s.dict
        }
        .filter(d => d != null && seen.add(d))
        .map(d =>
          8L * d.length +
            sampledBytes(d.length)(i =>
              if d(i) == null then
                0L
              else
                StringOverhead + d(i).length
            )
        )
        .sum

  /**
    * The estimated bytes of a vector's values as objects of their own, as [[Vec.get]] returns them,
    * without the references to them: what a holder of single values keeps. Strings of a dictionary,
    * or that another holder counts, take nothing more
    */
  private[exec] def boxedBytes(v: Vec): Long =
    val n = v.size.toLong
    v match
      case s: StrVec =>
        if s.holdsEntries || s.hasCodes || s.sharesStrings then
          0L
        else if s.bytesView != null then
          n * StringOverhead + estimatedBytes(s)
        else
          n * sampledStringBytes(s)
      case o: ObjVec =>
        estimatedBytes(o)
      case _ =>
        v.ptype match
          case PType.Bool =>
            0L
          case _: PType.Decimal =>
            56L * n
          case _ =>
            16L * n

  /** [[boxedBytes]] of one row of `cols`, each of `n` rows, on average */
  private[exec] def boxedRowBytes(cols: Array[Vec], n: Int): Long =
    var total = 0L
    cols.foreach(c => total += boxedBytes(c))
    total / math.max(1, n)

  private def objectBytes(o: ObjVec): Long =
    val n     = o.size
    val bytes = o.binaryBytes
    if n == 0 then
      0L
    else if bytes != null then
      bytes.offsets(n).toLong - bytes.offsets(0) + 4L * n
    else if o.isHeld then
      // References to values another holder counts, and those of a few rows that took copies
      val copies =
        sampledBytes(n)(i =>
          o.values(i) match
            case f: FlatDoubles if f.length == f.heldLength =>
              heapBytes(f)
            case _ =>
              0L
        )
      8L * n + copies
    else
      // A constant, or a row that a join repeats, is one object in consecutive rows
      val vs   = o.values
      var runs = 1
      var i    = 1
      while i < n do
        if vs(i) ne vs(i - 1) then
          runs += 1
        i += 1
      8L * n + (sampledBytes(n)(i => heapBytes(vs(i))).toDouble * runs / n).toLong

  // The sum over `n` values of `bytesOf`, from a sample of them
  private def sampledBytes(n: Int)(bytesOf: Int => Long): Long =
    if n == 0 then
      0L
    else
      val count = math.min(n, ValueSamples)
      var sum   = 0L
      var i     = 0
      while i < count do
        sum += bytesOf((i.toLong * n / count).toInt)
        i += 1
      (sum.toDouble / count * n).toLong

  /**
    * The estimated bytes of one value beside its reference. A list that shares the array of its row
    * group counts its own part, so the lists of all rows count the array once
    */
  private def heapBytes(v: Any): Long =
    v match
      case null =>
        0L
      case f: FlatFloatList =>
        32L + 4L * f.length
      case f: FlatDoubleList =>
        32L + 8L * f.length
      case s: String =>
        StringOverhead + s.length.toLong
      case b: Blob =>
        32L + b.length
      case _: Range | _: collection.immutable.NumericRange[?] =>
        // Its elements are computed (`range`)
        64L
      case xs: collection.IndexedSeq[?] =>
        32L + 8L * xs.size + sampledBytes(xs.size)(i => heapBytes(xs(i)))
      case m: collection.Map[?, ?] =>
        // An entry's node, and its key and value
        val entries = m.iterator.take(ValueSamples).toIndexedSeq
        32L + 40L * m.size +
          sampledBytes(entries.size)(i => heapBytes(entries(i)._1) + heapBytes(entries(i)._2)) *
          m.size / math.max(1, entries.size)
      case xs: Iterable[?] =>
        val head = xs.iterator.take(ValueSamples).map(heapBytes(_) + 24L).toIndexedSeq
        32L + head.sum * xs.size / math.max(1, head.size)
      case _: Boolean =>
        0L
      case _: java.math.BigDecimal =>
        56L
      case _: java.lang.Number =>
        16L
      case _ =>
        56L

  private def width(t: PType): Long =
    t match
      case PType.Bool =>
        1L
      case PType.Int32 | PType.Date =>
        4L
      case PType.Str =>
        48L
      case _ =>
        8L

  private def sampledStringBytes(s: StrVec): Long =
    val n = s.size
    if n == 0 then
      0L
    else
      val step  = math.max(1, n / StringSamples)
      var sum   = 0L
      var count = 0
      var i     = 0
      while i < n && count < StringSamples do
        val x = s.str(i)
        if x != null then
          sum += x.length
        count += 1
        i += step
      StringOverhead + sum / count

end MemoryContext
