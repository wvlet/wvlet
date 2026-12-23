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
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.engine.EngineResult
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.expr.ColRef
import wvlet.lang.engine.expr.VExpr
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.vector.*
import wvlet.lang.model.plan.ExecuteQuery
import wvlet.lang.model.plan.ExecuteTasks
import wvlet.lang.model.plan.ExecutionPlan
import wvlet.lang.model.plan.Relation
import wvlet.uni.test.UniTest

import java.io.File
import java.nio.file.Files
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import scala.util.Random

/**
  * The Bloom filter of a spilled build filled by tasks (`spill_bloom_parallel_fill`)
  */
class BloomFillTest extends UniTest:
  private val runner    = ThreadPoolRunner(4)
  private val spillRoot = Files.createTempDirectory("wvlet-bloom-fill-test").toFile
  private val spillData = Files.createTempDirectory("wvlet-bloom-fill-data").toFile

  // The thresholds here are small
  override def beforeAll: Unit = BloomFill.minCapBytes = 0L

  override def afterAll: Unit =
    BloomFill.minCapBytes = BloomFill.MinCapBytes
    runner.shutdown()
    def rm(f: File): Unit =
      Option(f.listFiles()).foreach(_.foreach(rm))
      f.delete()
    rm(spillRoot)
    rm(spillData)

  private def memoryOf(threshold: Long, limit: Long = Long.MaxValue) = MemoryPool()
    .newQuery(limit)
    .withSpill(threshold, spillRoot.getPath)

  /** Queues its tasks until `runAll`, so that a test decides when they run */
  private class Held(override val parallelism: Int = 4) extends TaskRunner:
    val queued                                         = ConcurrentLinkedQueue[() => Any]()
    val cancelled                                      = AtomicInteger(0)
    def submit[A](task: () => A): TaskRunner.Handle[A] =
      queued.add(task)
      new TaskRunner.Handle[A]:
        def get(): A       = throw IllegalStateException("not awaited")
        def cancel(): Unit = cancelled.incrementAndGet()

    def runAll(): Unit =
      var t = queued.poll()
      while t != null do
        t()
        t = queued.poll()

  private val words                             = 1 << 12
  private val shift                             = 64 - 12
  private val longs                             = IndexedSeq(PType.Int64)
  private def keys(xs: Array[Long]): Array[Vec] = Array(LongVec(PType.Int64, xs, null))

  private def hashOf(types: IndexedSeq[PType], raw: Array[Vec], n: Int): Array[Int] = JoinSpill
    .seededHashes(GroupTable(types), raw, n, 7)

  private def batchBytes(n: Int) = BloomFill.bytesOf(keys(new Array[Long](n)), n)

  private def fillOf(
      r: TaskRunner,
      m: MemoryContext,
      cap: Long,
      bits: Array[Long] = new Array[Long](words)
  ) = BloomFill(bits, shift, longs, r, m, cap, minRows = 1)

  private def add(f: BloomFill, raw: Array[Vec], n: Int): Boolean = f.add(
    raw,
    n,
    hashOf(longs, raw, n)
  )

  private val joinSchema = Schema(
    IndexedSeq(
      Field("a", PType.Int64),
      Field("b", PType.Int32),
      Field("s", PType.Str),
      Field("v", PType.Int64)
    )
  )

  private def col(i: Int): VExpr = ColRef(i, joinSchema(i).ptype, joinSchema(i).name)

  /** Random rows, about one in eight keys NULL */
  private def randomBatch(r: Random, n: Int): Batch =
    def nulls = Array.fill(n)(r.nextInt(8) == 0)
    Batch(
      Array(
        LongVec(PType.Int64, Array.fill(n)(r.nextLong() >> r.nextInt(60)), nulls),
        IntVec(PType.Int32, Array.fill(n)(r.nextInt(1000)), nulls),
        StrVec(Array.fill(n)(s"key#${r.nextInt(5000)}"), nulls),
        LongVec(PType.Int64, Array.fill(n)(r.nextLong()), null)
      ),
      n
    )

  private def bitsOf(
      r: TaskRunner,
      ks: IndexedSeq[VExpr],
      batches: Seq[Batch],
      threshold: Long
  ): Array[Long] =
    val m = memoryOf(threshold)
    try
      val s = JoinSpill(joinSchema, ks, m, 0, probeBloom = true, fillRunner = r)
      batches.foreach(s.add)
      s.finish()
      val b = s.bloomWords
      s.discard()
      m.reservedBytes shouldBe 0L
      Option(b).map(_.clone()).orNull
    finally
      m.close()

  test("should set the bits the serial fill sets") {
    val rnd      = Random(42)
    var compared = 0
    for
      ks <- Seq(IndexedSeq(0), IndexedSeq(1), IndexedSeq(2), IndexedSeq(0, 1), IndexedSeq(2, 1, 0))
      sizes <- Seq(Seq(1, 17, 4096, 30000), Seq.fill(12)(5000))
      // Every batch evicted (a small threshold) or the filter kept with most rows in memory
      threshold <- Seq(8L << 20, 256L << 20)
    do
      val batches = sizes.map(randomBatch(rnd, _))
      val before  = BloomFill.batchesFilled.get()
      val serial  = bitsOf(TaskRunner.Sequential, ks.map(col), batches, threshold)
      BloomFill.batchesFilled.get() shouldBe before
      val parallel = bitsOf(runner, ks.map(col), batches, threshold)
      if serial != null then
        // Some batches of the smallest threshold don't fit its cap: the filter is the same either way
        java.util.Arrays.equals(parallel, serial) shouldBe true
        serial.exists(_ != 0L) shouldBe true
        compared += 1
      else
        parallel shouldBe null
    BloomFill.batchesFilled.get() > 0L shouldBe true
    // A build that evicted nothing keeps no filter
    compared >= 5 shouldBe true
  }

  test("should lose no bit when tasks set bits of the same words") {
    // Few words and one or two keys per task, so that tasks often write the same word
    val rnd = Random(5)
    (0 until 2000).foreach { _ =>
      val bits   = new Array[Long](8)
      val serial = new Array[Long](8)
      val m      = memoryOf(1L << 30)
      val f      = BloomFill(bits, 61, longs, runner, m, BloomFill.MaxBytes, minRows = 1)
      (0 until 8).foreach { _ =>
        val raw = keys(Array.fill(2)(rnd.nextLong()))
        val h   = hashOf(longs, raw, 2)
        JoinSpill
          .bloomHashes(IndexedSeq.empty, raw, 2, h)
          .foreach(x => serial((x >>> 61).toInt) |= RowKeyFilter.maskOf(x))
        f.add(raw, 2, h) shouldBe true
      }
      f.drain()
      java.util.Arrays.equals(bits, serial) shouldBe true
      m.reservedBytes shouldBe 0L
      m.close()
    }
  }

  test("should choose the cap from the spill threshold") {
    BloomFill.capBytes(6L << 30) shouldBe (64L << 20)
    BloomFill.capBytes(4L << 30) shouldBe (64L << 20)
    BloomFill.capBytes(256L << 20) shouldBe (4L << 20)
    BloomFill.capBytes(Long.MaxValue) shouldBe (64L << 20)
  }

  test("should hold at most the cap in flight, at sizes around it") {
    val n    = 1000
    val size = batchBytes(n)
    val raw  = keys(Array.tabulate(n)(_.toLong))
    Seq(size - 1, size, size + 1, 2 * size - 1, 2 * size, 3 * size + size / 2).foreach { cap =>
      val m    = memoryOf(1L << 30)
      val held = Held()
      val f    = fillOf(held, m, cap)
      var peak = 0L
      val done = (0 until 7).map { _ =>
        val r = add(f, raw, n)
        peak = math.max(peak, m.reservedBytes)
        r
      }
      // A batch over the cap is the caller's; every other one is filled (here by the waiting caller)
      done.forall(_ == (size <= cap)) shouldBe true
      peak shouldBe (cap / size) * size
      peak <= cap shouldBe true
      f.drain()
      m.reservedBytes shouldBe 0L
      m.close()
    }
  }

  test("should return what ended batches held before reserving the next one") {
    val m    = memoryOf(1L << 30)
    val held = Held()
    val f    = fillOf(held, m, BloomFill.MaxBytes)
    val raw  = keys(Array(1L, 2L))
    (0 until 5).foreach { _ =>
      add(f, raw, 2) shouldBe true
      // Only the batch just added is in flight
      m.reservedBytes shouldBe batchBytes(2)
      held.runAll()
    }
    f.drain()
    m.close()
  }

  test("should fill small batches on the calling thread") {
    val m          = memoryOf(1L << 30)
    val bits       = new Array[Long](words)
    val f          = BloomFill(bits, shift, longs, Held(), m, BloomFill.MaxBytes)
    val filled     = BloomFill.batchesFilled.get()
    def of(n: Int) = add(f, keys(Array.tabulate(n)(_.toLong)), n)
    of(BloomFill.MinRows - 1) shouldBe true
    BloomFill.batchesFilled.get() shouldBe filled
    bits.exists(_ != 0L) shouldBe true
    m.reservedBytes shouldBe 0L
    of(BloomFill.MinRows) shouldBe true
    BloomFill.batchesFilled.get() shouldBe filled + 1
    f.abort()
    m.close()
  }

  test("should fill on the reading thread under the smallest cap") {
    def fillFor(threshold: Long) =
      val m = memoryOf(threshold)
      try BloomFill.of(new Array[Long](words), shift, longs, Held(), m)
      finally m.close()
    try
      BloomFill.minCapBytes = BloomFill.MinCapBytes
      fillFor(256L << 20) shouldBe null
      fillFor((2L << 30) - 64) shouldBe null
      (fillFor(2L << 30) != null) shouldBe true
      // The benched heaps: 3776 MB of threshold at 8 GB, and the 64 MB cap from 4 GB up
      fillFor(3776L << 20).capBytes shouldBe (59L << 20)
      fillFor(5824L << 20).capBytes shouldBe (64L << 20)
    finally
      BloomFill.minCapBytes = 0L
  }

  test("should keep at most twice the parallelism of batches in flight") {
    val raw = keys(Array(1L, 2L))
    val m   = memoryOf(1L << 30)
    val f   = fillOf(Held(), m, BloomFill.MaxBytes)
    (0 until 50).foreach { _ =>
      add(f, raw, 2) shouldBe true
      m.reservedBytes <= 8 * batchBytes(2) shouldBe true
    }
    m.reservedBytes shouldBe 8 * batchBytes(2)
    f.abort()
    m.reservedBytes shouldBe 0L
    m.close()
  }

  test("should leave a batch the query has no room for to the caller, with no task in flight") {
    val n    = 1000
    val size = batchBytes(n)
    val raw  = keys(Array.tabulate(n)(_.toLong))
    val m    = memoryOf(1L << 30, limit = 3 * size + 10)
    val bits = new Array[Long](words)
    val held = Held()
    val f    = fillOf(held, m, BloomFill.MaxBytes, bits)
    add(f, raw, n) shouldBe true
    add(f, raw, n) shouldBe true
    val other = m.child()
    other.reserve(size)
    bits.forall(_ == 0L) shouldBe true
    // Refused, and nothing is thrown
    add(f, raw, n) shouldBe false
    // The earlier batches are in the filter, so the caller may set bits without atomics
    bits.exists(_ != 0L) shouldBe true
    m.reservedBytes shouldBe size
    other.release()
    add(f, raw, n) shouldBe true
    f.drain()
    m.reservedBytes shouldBe 0L
    m.close()
  }

  test("should fill on the calling thread without a runner of several tasks") {
    val m = memoryOf(1L << 30)
    BloomFill.of(new Array[Long](words), shift, longs, TaskRunner.Sequential, m) shouldBe null
    BloomFill.of(new Array[Long](words), shift, longs, Held(1), m) shouldBe null
    (BloomFill.of(new Array[Long](words), shift, longs, Held(2), m) != null) shouldBe true
    m.close()
  }

  /** Runs each task on its own thread, and lets a test hold the tasks back */
  private class Gated(gate: CountDownLatch) extends TaskRunner:
    val started                                        = AtomicInteger(0)
    val ended                                          = AtomicInteger(0)
    def parallelism: Int                               = 4
    def submit[A](task: () => A): TaskRunner.Handle[A] = runner.submit { () =>
      started.incrementAndGet()
      gate.await(20, TimeUnit.SECONDS)
      try task()
      finally ended.incrementAndGet()
    }

  /** Key vectors whose null flags are too short, so that the task reading them fails */
  private def failing(n: Int): Array[Vec] = Array(
    LongVec(PType.Int64, Array.tabulate(n)(_.toLong), new Array[Boolean](n / 2))
  )

  test("should read the filter only after every task has ended") {
    val gate = CountDownLatch(1)
    val g    = Gated(gate)
    // Some partitions are evicted, so that the build keeps its filter
    val m   = memoryOf(8L << 20)
    val s   = JoinSpill(joinSchema, IndexedSeq(col(0)), m, 0, probeBloom = true, fillRunner = g)
    val rnd = Random(3)
    val bs  = Seq.fill(40)(randomBatch(rnd, 2000))
    Thread(() =>
      Thread.sleep(200)
      gate.countDown()
    ).start()
    bs.foreach(s.add)
    s.finish()
    val bits = s.bloomWords.clone()
    // No task is left that could still set a bit, and every key is there
    val serial = bitsOf(TaskRunner.Sequential, IndexedSeq(col(0)), bs, 8L << 20)
    java.util.Arrays.equals(bits, serial) shouldBe true
    s.discard()
    m.reservedBytes shouldBe 0L
    m.close()
  }

  test("should drop the filter at the row limit, after its tasks have ended") {
    val dropped                    = JoinSpill.bloomsDropped.get()
    def dropAt(r: TaskRunner): Int =
      val m = memoryOf(8L << 20)
      val s = JoinSpill(joinSchema, IndexedSeq(col(0)), m, 0, probeBloom = true, fillRunner = r)
      var i = 0
      val b = randomBatch(Random(9), 2000)
      while s.hasBloom && i < 100000 do
        s.add(b)
        i += 1
      s.discard()
      m.reservedBytes shouldBe 0L
      m.close()
      i
    val serial = dropAt(TaskRunner.Sequential)
    val filled = BloomFill.batchesFilled.get()
    dropAt(runner) shouldBe serial
    BloomFill.batchesFilled.get() > filled shouldBe true
    serial < 100000 shouldBe true
    JoinSpill.bloomsDropped.get() - dropped shouldBe 2L
  }

  test("should fail the build when a task fails, leaving no task running and nothing reserved") {
    val gate = CountDownLatch(1)
    val g    = Gated(gate)
    val m    = memoryOf(1L << 30)
    val f    = fillOf(g, m, BloomFill.MaxBytes)
    f.add(failing(100), 100, new Array[Int](100)) shouldBe true
    (0 until 5).foreach(_ => add(f, keys(Array.tabulate(100)(_.toLong)), 100) shouldBe true)
    gate.countDown()
    intercept[ArrayIndexOutOfBoundsException](f.drain())
    f.abort()
    m.reservedBytes shouldBe 0L
    m.close()
  }

  test("should wait for the running tasks and start no queued one when aborted") {
    val entered = CountDownLatch(1)
    val release = CountDownLatch(1)
    val running = AtomicInteger(0)
    val ran     = AtomicInteger(0)
    // The first task runs on its thread and stops inside; the others stay queued
    val held = Held()
    val r    =
      new TaskRunner:
        def parallelism: Int                               = 4
        def submit[A](task: () => A): TaskRunner.Handle[A] =
          if running.getAndIncrement() == 0 then
            runner.submit { () =>
              val a = task()
              a
            }
          else
            held.submit { () =>
              ran.incrementAndGet()
              task()
            }
    val m = memoryOf(1L << 30)
    // Its hashing waits: the key's hashCode is called by the task
    val slow =
      new Object:
        override def hashCode: Int =
          entered.countDown()
          release.await(20, TimeUnit.SECONDS)
          1
    val types          = IndexedSeq(PType.Int64, PType.AnyT)
    val bits           = new Array[Long](words)
    val f              = BloomFill(bits, shift, types, r, m, BloomFill.MaxBytes, minRows = 1)
    def two(x: AnyRef) = Array[Vec](
      LongVec(PType.Int64, Array(1L), null),
      ObjVec(PType.AnyT, Array[AnyRef](x), null)
    )
    f.add(two(slow), 1, Array(1)) shouldBe true
    (0 until 3).foreach(i => f.add(two(s"k${i}"), 1, Array(1)) shouldBe true)
    entered.await(20, TimeUnit.SECONDS) shouldBe true
    @volatile
    var aborted = false
    val t       = Thread { () =>
      f.abort()
      aborted = true
    }
    t.start()
    // Interrupts end its wait, not the abort
    (0 until 3).foreach { _ =>
      Thread.sleep(30)
      t.interrupt()
    }
    Thread.sleep(50)
    aborted shouldBe false
    m.reservedBytes > 0L shouldBe true
    release.countDown()
    t.join(20000)
    aborted shouldBe true
    m.reservedBytes shouldBe 0L
    // A queued task that is dequeued later does nothing
    val before = bits.clone()
    held.runAll()
    ran.get() shouldBe 3
    java.util.Arrays.equals(bits, before) shouldBe true
    held.cancelled.get() >= 3 shouldBe true
    m.close()
  }

  test("should give up the batches in flight when the build is discarded") {
    val held = Held()
    val m    = memoryOf(64L << 20)
    val s    = JoinSpill(joinSchema, IndexedSeq(col(0)), m, 0, probeBloom = true, fillRunner = held)
    (0 until 3).foreach(_ => s.add(randomBatch(Random(1), 2000)))
    val bits = s.bloomWords
    s.discard()
    m.reservedBytes shouldBe 0L
    held.runAll()
    bits.forall(_ == 0L) shouldBe true
    m.close()
  }

  test("should leave nothing reserved when a task can't be submitted") {
    val left = AtomicInteger(2)
    val r    =
      new TaskRunner:
        def parallelism: Int                               = 4
        def submit[A](task: () => A): TaskRunner.Handle[A] =
          if left.getAndDecrement() > 0 then
            runner.submit(task)
          else
            throw java.util.concurrent.RejectedExecutionException("shut down")
    val m = memoryOf(64L << 20)
    val s = JoinSpill(joinSchema, IndexedSeq(col(0)), m, 0, probeBloom = true, fillRunner = r)
    intercept[java.util.concurrent.RejectedExecutionException] {
      (0 until 3).foreach(_ => s.add(randomBatch(Random(1), 2000)))
    }
    s.discard()
    m.reservedBytes shouldBe 0L
    m.close()
  }

  // The tests of builds routed in tasks (`spill_build_routing_tasks`)

  private def routed(
      m: MemoryContext,
      ks: IndexedSeq[VExpr],
      r: TaskRunner,
      probeBloom: Boolean = true
  ) = JoinSpill(joinSchema, ks, m, 0, probeBloom, routeRunner = r)

  private def rowsIn(b: Batch): Seq[String] = (0 until b.size).map(i =>
    b.columns.map(_.get(i)).mkString("|")
  )

  /** Every partition's rows in the order a join reads them, and the Bloom filter's words */
  private def partitionsOf(
      ks: IndexedSeq[VExpr],
      batches: Seq[Batch],
      threshold: Long,
      r: TaskRunner
  ): (IndexedSeq[Seq[String]], Seq[Long], Int) =
    val m = memoryOf(threshold)
    try
      val s = routed(m, ks, r)
      batches.foreach(s.add)
      val out = Array.fill(JoinSpill.Partitions)(Seq.empty[String])
      s.finish()
        .foreach { b =>
          val p = JoinSpill.partitionsOf(
            GroupTable(ks.map(_.ptype)),
            ks.map(_.eval(b)).toArray,
            b.size,
            s.seed
          )
          p.distinct.length shouldBe 1
          s.evicted(p(0)) shouldBe false
          out(p(0)) = out(p(0)) ++ rowsIn(b)
        }
      s.buildFiles
        .zipWithIndex
        .foreach { (f, p) =>
          if f != null then
            out(p) = f.read().flatMap(rowsIn).toSeq
        }
      val bits = Option(s.bloomWords).fold(Nil)(_.toSeq)
      val n    = s.evicted.count(identity)
      s.discard()
      m.reservedBytes shouldBe 0L
      (out.toIndexedSeq, bits, n)
    finally
      m.close()

  end partitionsOf

  test("should give every partition the rows of serial routing, in the same order") {
    val rnd     = Random(5)
    val batches =
      Seq(1, 17, 4096, 30000).map(randomBatch(rnd, _)) ++ Seq.fill(30)(randomBatch(rnd, 5000))
    for
      ks        <- Seq(IndexedSeq(0), IndexedSeq(2, 1))
      threshold <- Seq(8L << 20, 64L << 20, 1L << 30)
    do
      val before                = JoinSpill.batchesRouted.get()
      val (rows, bits, evicted) = partitionsOf(
        ks.map(col),
        batches,
        threshold,
        TaskRunner.Sequential
      )
      JoinSpill.batchesRouted.get() shouldBe before
      val (rows2, bits2, _) = partitionsOf(ks.map(col), batches, threshold, runner)
      rows2 shouldBe rows
      bits2 shouldBe bits
      evicted > 0 shouldBe threshold < (1L << 30)
      if threshold > (8L << 20) then
        JoinSpill.batchesRouted.get() > before shouldBe true
  }

  test("should give up the batches being routed when the build is discarded") {
    val held = Held()
    val m    = memoryOf(256L << 20)
    val s    = routed(m, IndexedSeq(col(0)), held)
    (0 until 3).foreach(_ => s.add(randomBatch(Random(1), 2000)))
    held.queued.size shouldBe 3
    val bits = s.bloomWords
    s.discard()
    m.reservedBytes shouldBe 0L
    held.runAll()
    bits.forall(_ == 0L) shouldBe true
    m.close()
  }

  test("should fail the build when routing a batch fails, leaving nothing reserved") {
    val m   = memoryOf(256L << 20)
    val s   = routed(m, IndexedSeq(col(0)), runner)
    val b   = randomBatch(Random(1), 2000)
    val bad = Batch(LongVec(PType.Int64, new Array[Long](10), null) +: b.columns.drop(1), b.size)
    s.add(b)
    s.add(bad)
    s.add(b)
    intercept[ArrayIndexOutOfBoundsException](s.finish())
    s.discard()
    m.reservedBytes shouldBe 0L
    m.close()
  }

  // The tests of whole queries: builds of 400K rows in batches of 10K, which fit the cap (512 KB)

  private val threshold = 32L << 20
  private val compiler  = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))
  private val base      = OptimizerOptions().withDisabled(
    Optimization.SpillAggregation,
    // Its tasks fill the filter too, without a BloomFill
    Optimization.SpillBuildRoutingTasks
  )

  private def writeParquet(name: String, columns: String, rows: Int, rowGroup: Int): String =
    val path = File(spillData, s"${name}.parquet").getPath
    val conn = java.sql.DriverManager.getConnection("jdbc:duckdb:")
    try
      val st = conn.createStatement()
      st.execute("set threads = 1")
      st.execute(
        s"copy (select ${columns} from range(${rows})) to '${path}' (format parquet, row_group_size ${rowGroup})"
      )
    finally
      conn.close()
    path

  private lazy val fact = writeParquet(
    "fact",
    "range::bigint as id, (range * 7 % 700000)::bigint as k, " +
      "case when range % 11 = 0 then null else (range % 1000)::int end as g",
    1000000,
    10000
  )

  private lazy val dim = writeParquet(
    "dim",
    "case when range % 97 = 0 then null else range::bigint end as k, (range % 1000)::int as g, " +
      "'name#' || range as name",
    400000,
    10000
  )

  private val pool = MemoryPool()

  private def engineOf(opts: OptimizerOptions) =
    val e = WvletEngine(optimizer = opts).withMemoryPool(pool).withSpillDirectory(spillRoot.getPath)
    e.catalog.registerParquet("fact", fact)
    e.catalog.registerParquet("dim", dim)
    e

  private def run(engine: WvletEngine, query: String): EngineResult =
    val unit = CompilationUnit.fromSqlString(query)
    val r    = compiler.compileSingleUnit(unit)
    r.reportAllErrors
    given ctx: Context                           = r.context
    def find(e: ExecutionPlan): Option[Relation] =
      e match
        case ExecuteQuery(q: Relation) =>
          Some(q)
        case ExecuteTasks(ts) =>
          ts.iterator.flatMap(find).nextOption()
        case _ =>
          None
    engine.execute(find(unit.executionPlan).get)

  private def rowsOf(r: EngineResult): RowBag = RowBag(r.rows)

  test("should return the rows of the serial fill and of no filter, with the toggle on and off") {
    val queries = Seq(
      // Keys of two columns hash by column. The tests above compare the fills of one column, and
      // JoinSpillTest the rows of every join kind
      "select f.id, d.name from fact f join dim d on f.k = d.k and f.g = d.g where f.id < 900000"
    )
    val inMemory                     = engineOf(base)
    def spilling(off: Optimization*) = engineOf(base.withDisabled(off*)).withSpillThreshold(
      threshold
    )
    val off     = spilling(Optimization.SpillBloomParallelFill)
    val on      = spilling()
    val noBloom = spilling(Optimization.SpillJoinProbeBloom)
    def skips(e: WvletEngine, q: String): (RowBag, Long, Long) =
      val b = BloomFill.batchesFilled.get()
      val s = JoinSpill.bloomSkippedRows.get()
      val r = rowsOf(run(e, q))
      (r, BloomFill.batchesFilled.get() - b, JoinSpill.bloomSkippedRows.get() - s)
    queries.foreach { q =>
      val expected             = rowsOf(run(inMemory, q))
      val e0                   = JoinSpill.partitionsEvicted.get()
      val (offRows, b0, skip0) = skips(off, q)
      JoinSpill.partitionsEvicted.get() > e0 shouldBe true
      val (onRows, b1, skip1) = skips(on, q)
      offRows shouldBe expected
      onRows shouldBe expected
      rowsOf(run(noBloom, q)) shouldBe expected
      // Nothing is filled in tasks with the toggle off. How many rows a filter rules out depends on
      // which partitions were evicted, so only the bits are compared (above)
      b0 shouldBe 0L
      b1 > 0L shouldBe true
      skip0 > 0L shouldBe true
      skip1 > 0L shouldBe true
    }
  }

  test("should return the rows of an in-memory join when tasks route the build") {
    val q = "select f.id, d.name from fact f join dim d on f.k = d.k and f.g = d.g"
    val e = engineOf(OptimizerOptions()).withSpillThreshold(threshold)
    val n = JoinSpill.batchesRouted.get()
    rowsOf(run(e, q)) shouldBe rowsOf(run(engineOf(base), q))
    JoinSpill.batchesRouted.get() > n shouldBe true
  }

  test("should leave nothing behind when the query is cancelled while tasks route the build") {
    cancelAtEachBatch(engineOf(OptimizerOptions()), JoinSpill.batchesRouted)
  }

  test("should leave nothing behind when the query is cancelled while tasks fill the filter") {
    cancelAtEachBatch(engineOf(base), BloomFill.batchesFilled)
  }

  /** Cancel a query once `batches` counted its i-th batch, for each of the first ones */
  private def cancelAtEachBatch(engine: WvletEngine, batches: AtomicLong): Unit =
    val on       = engine.withSpillThreshold(threshold)
    var canceled = 0
    (0 until 24).foreach { i =>
      @volatile
      var failure: Throwable = null
      val t                  = Thread { () =>
        try
          run(on, "select f.id, d.name from fact f join dim d on f.k = d.k")
          ()
        catch
          case e: Throwable =>
            failure = e
      }
      val b0 = batches.get()
      t.start()
      // Interrupted once the fill has handed out its i-th batch or a little later
      while batches.get() - b0 <= i && t.isAlive do
        Thread.onSpinWait()
      t.interrupt()
      t.join(30000)
      t.isAlive shouldBe false
      failure match
        case null                  =>
        case e: WvletLangException =>
          e.statusCode shouldBe StatusCode.QUERY_CANCELLED
          canceled += 1
        case e =>
          throw e
      // Its spill files are gone and its reservations returned; nothing still sets bits
      Option(spillRoot.list()).map(_.toSeq).getOrElse(Nil) shouldBe Nil
      pool.reservedBytes shouldBe 0L
    }
    canceled > 0 shouldBe true

  end cancelAtEachBatch

end BloomFillTest
