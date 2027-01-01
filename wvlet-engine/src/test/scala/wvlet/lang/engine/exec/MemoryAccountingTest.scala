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
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.engine.EngineResult
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.catalog.TpchGen
import wvlet.lang.engine.expr.*
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.vector.*
import wvlet.lang.model.plan.ExecuteQuery
import wvlet.lang.model.plan.ExecuteTasks
import wvlet.lang.model.plan.ExecutionPlan
import wvlet.lang.model.plan.Relation
import wvlet.uni.test.UniTest

import scala.concurrent.duration.*

/** Per-query memory reservations from a shared pool (`memory_accounting`), on JVM and Scala.js */
class MemoryAccountingTest extends UniTest:
  private val tables = TpchGen.tables(0.01)

  private def engineOf(pool: MemoryPool, opts: OptimizerOptions = OptimizerOptions()) =
    val e = WvletEngine(optimizer = opts).withMemoryPool(pool)
    tables.foreach(e.catalog.register)
    e

  private val compiler = Compiler(
    CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv("."), dbType = DBType.Wvlet)
  )

  /** Compile a query and pass its relation to `f` */
  private def withQuery[A](query: String)(f: Context ?=> Relation => A): A =
    val unit = CompilationUnit.fromWvletString(query)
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
    f(find(unit.executionPlan).get)

  private def run(engine: WvletEngine, query: String): EngineResult =
    withQuery(query)(engine.execute(_))

  /**
    * The operators of a query planned and drained under a context of the test's own, which is
    * returned: its peak is the most bytes they held at once, without the result batches
    */
  private def drainedIn(query: String, opts: OptimizerOptions): MemoryContext =
    val engine = engineOf(MemoryPool(), opts)
    val memory = MemoryPool().newQuery()
    withQuery(query) { r =>
      MemoryContext.withCurrent(memory) {
        val op = engine.physicalPlan(GenSQL.expand(r, summon[Context]))
        try op.drain()
        finally op.close()
      }
    }
    memory

  /**
    * The most bytes the operators of a query held at once while it ran. Holders that finished
    * return their bytes before the query ends, so nothing is left reserved after the drain
    */
  private def reservedBy(query: String): Long =
    val memory = drainedIn(query, OptimizerOptions())
    memory.reservedBytes shouldBe 0L
    memory.peakBytes

  private val joinQuery =
    """from lineitem
      |join orders on l_orderkey = o_orderkey
      |select l_orderkey, o_orderdate""".stripMargin

  private lazy val lineitemRows: Long =
    run(engineOf(MemoryPool()), "from lineitem select cnt = _.count").rows.next()(0) match
      case n: Long =>
        n
      case other =>
        fail(s"Unexpected count: ${other}")

  test("should return every reservation to the pool after a query") {
    val pool = MemoryPool()
    val r    = run(engineOf(pool), joinQuery)
    r.numRows.toLong shouldBe lineitemRows
    pool.reservedBytes shouldBe 0L
  }

  test("should fail a query over its memory limit and release its reservation") {
    val pool   = MemoryPool()
    val engine = engineOf(pool).withQueryMemoryLimit(64 * 1024)
    val e      = intercept[WvletLangException] {
      run(engine, joinQuery)
    }
    e.statusCode shouldBe StatusCode.RESOURCE_EXHAUSTED
    e.getMessage shouldContain "memory limit"
    pool.reservedBytes shouldBe 0L
    // The engine still runs queries within the limit
    run(engine, "from orders select o_orderkey limit 3").numRows shouldBe 3
    pool.reservedBytes shouldBe 0L
  }

  test("should count nothing with memory_accounting off") {
    val pool   = MemoryPool()
    val engine = engineOf(pool, OptimizerOptions().withDisabled(Optimization.MemoryAccounting))
      .withQueryMemoryLimit(1024)
    run(engine, joinQuery).numRows.toLong shouldBe lineitemRows
    pool.reservedBytes shouldBe 0L
  }

  test("should count a context's reservations in its pool until it closes") {
    val pool = MemoryPool(capacityBytes = 100)
    val a    = pool.newQuery()
    val b    = pool.newQuery(limitBytes = 50)
    a.reserve(60)
    b.reserve(30)
    pool.reservedBytes shouldBe 90L
    pool.isOverCapacity shouldBe false
    a.reserve(20)
    pool.isOverCapacity shouldBe true
    val e = intercept[WvletLangException] {
      b.reserve(21)
    }
    e.statusCode shouldBe StatusCode.RESOURCE_EXHAUSTED
    b.close()
    b.close()
    pool.reservedBytes shouldBe 80L
    a.close()
    pool.reservedBytes shouldBe 0L
  }

  test("should kill the largest query once the pool stays over its capacity") {
    val pool = MemoryPool(capacityBytes = 100, killDelay = Some(Duration.Zero))
    val a    = pool.newQuery()
    val b    = pool.newQuery()
    a.reserve(80)
    // Over the capacity: the largest query is killed, not the one reserving
    b.reserve(30)
    a.isKilled shouldBe true
    b.isKilled shouldBe false
    val e = intercept[WvletLangException] {
      a.checkKilled()
    }
    e.statusCode shouldBe StatusCode.RESOURCE_EXHAUSTED
    e.getMessage shouldContain "killed to free memory"
    // One victim at a time: none while the killed query is still open
    b.reserve(100)
    b.isKilled shouldBe false
    a.close()
    pool.openQueries shouldBe 1
    // A single query over the capacity frees nothing for others
    b.reserve(100)
    b.isKilled shouldBe false
    b.close()
    pool.reservedBytes shouldBe 0L
    pool.openQueries shouldBe 0
  }

  test("should not kill before the delay or without a delay") {
    Seq(Some(1.hour), None).foreach { delay =>
      val pool = MemoryPool(capacityBytes = 100, killDelay = delay)
      val a    = pool.newQuery()
      val b    = pool.newQuery()
      a.reserve(80)
      b.reserve(30)
      pool.killLargestIfStillOver() shouldBe None
      a.isKilled shouldBe false
      a.close()
      b.close()
    }
  }

  test("should fail a running query the low-memory killer chose") {
    val pool  = MemoryPool(capacityBytes = 1, killDelay = Some(Duration.Zero))
    val other = pool.newQuery()
    other.reserve(1)
    val e = intercept[WvletLangException] {
      run(engineOf(pool), joinQuery)
    }
    e.statusCode shouldBe StatusCode.RESOURCE_EXHAUSTED
    e.getMessage shouldContain "killed to free memory"
    other.isKilled shouldBe false
    pool.reservedBytes shouldBe 1L
    other.close()
  }

  test("should let a query finish when the killer chose another one") {
    val pool  = MemoryPool(capacityBytes = 1, killDelay = Some(Duration.Zero))
    val other = pool.newQuery()
    other.reserve(1L << 40)
    run(engineOf(pool), joinQuery).numRows.toLong shouldBe lineitemRows
    other.isKilled shouldBe true
    other.close()
    pool.reservedBytes shouldBe 0L
  }

  test("should keep a query's peak reservation after it closes") {
    val pool = MemoryPool()
    val c    = pool.newQuery()
    c.reserve(60)
    c.reserve(30)
    c.close()
    c.reserve(10)
    c.peakBytes shouldBe 90L
    MemoryContext.NoOp.peakBytes shouldBe 0L
  }

  test("should turn an OutOfMemoryError into RESOURCE_EXHAUSTED and release the query's memory") {
    // A table whose scan runs the heap out, after the join build below reserved memory
    object OutOfHeap extends TableSource:
      def name: String                          = "out_of_heap"
      def schema: Schema                        = Schema(IndexedSeq(Field("k", PType.Int64)))
      def scan(spec: ScanSpec): Iterator[Batch] = Iterator.continually(
        throw OutOfMemoryError("Java heap space")
      )
    val pool   = MemoryPool()
    val engine = engineOf(pool)
    engine.catalog.register(OutOfHeap)
    val e = intercept[WvletLangException] {
      run(engine, "from out_of_heap join orders on k = o_orderkey select k, o_orderdate")
    }
    e.statusCode shouldBe StatusCode.RESOURCE_EXHAUSTED
    e.getMessage shouldContain "ran out of heap memory"
    e.getMessage shouldContain "Java heap space"
    e.getMessage shouldContain "-Xmx"
    e.getCause shouldMatch { case _: OutOfMemoryError =>
    }
    pool.reservedBytes shouldBe 0L
  }

  test("should stop a failed query's other tasks and run the next query normally") {
    val pool                  = MemoryPool()
    val engine                = engineOf(pool)
    var failed: MemoryContext = null
    val e                     = intercept[WvletLangException] {
      withQuery("from orders select o_orderkey") { r =>
        engine.runQuery(r) { (op, memory) =>
          failed = memory
          throw OutOfMemoryError("Java heap space")
        }
      }
    }
    e.statusCode shouldBe StatusCode.RESOURCE_EXHAUSTED
    // Tasks still running for the failed query fail at their next check
    failed.isKilled shouldBe true
    intercept[WvletLangException](failed.checkKilled()).statusCode shouldBe
      StatusCode.RESOURCE_EXHAUSTED
    pool.reservedBytes shouldBe 0L
    pool.openQueries shouldBe 0
    // The shared untracked context is never marked
    MemoryContext.NoOp.abandon()
    MemoryContext.NoOp.isKilled shouldBe false
    // The next query in the same engine runs as usual
    withQuery("from orders select o_orderkey") { r =>
      engine.execute(r).numRows shouldBe 15000
    }
  }

  test("should return a child's reservations on release, once") {
    val pool  = MemoryPool()
    val q     = pool.newQuery(limitBytes = 100)
    val child = q.child()
    val inner = child.child()
    q.reserve(10)
    child.reserve(20)
    inner.reserve(30)
    (q.reservedBytes, child.reservedBytes, inner.reservedBytes) shouldBe (60L, 50L, 30L)
    pool.reservedBytes shouldBe 60L
    // A child's reservations count in the query's limit
    intercept[WvletLangException] {
      inner.reserve(41)
    }.statusCode shouldBe StatusCode.RESOURCE_EXHAUSTED
    inner.release()
    inner.release()
    // The failed reservation stays in the query until it closes
    (q.reservedBytes, child.reservedBytes) shouldBe (71L, 20L)
    pool.reservedBytes shouldBe 71L
    q.peakBytes shouldBe 101L
    q.close()
    pool.reservedBytes shouldBe 0L
    // Releases after the query closed return nothing
    child.release()
    pool.reservedBytes shouldBe 0L
    MemoryContext.NoOp.child() shouldBeTheSameInstanceAs MemoryContext.NoOp
    // A child released after its parent returns nothing more
    val q2    = pool.newQuery()
    val outer = q2.child()
    val leaf  = outer.child()
    leaf.reserve(5)
    outer.release()
    leaf.release()
    (q2.reservedBytes, pool.reservedBytes) shouldBe (0L, 0L)
    q2.close()
  }

  test("should release join builds, distincts, set operations, and nested-loop builds early") {
    Seq(
      // The serial join and the parallel pipeline both free their builds
      joinQuery,
      "from orders select distinct o_custkey",
      "from orders select o_custkey intersect { from customer select c_custkey }",
      "from orders select o_custkey except { from customer select c_custkey }",
      """from orders
        |join customer on o_custkey < c_custkey and c_custkey < 3
        |select o_orderkey""".stripMargin
    ).foreach { q =>
      reservedBy(q) shouldMatch {
        case n: Long if n > 0 =>
      }
    }
  }

  test("should give new engines the process pool and its per-query limit") {
    val prev = MemoryPool.process
    val pool = MemoryPool(queryLimitBytes = 64 * 1024)
    MemoryPool.setProcessPool(pool)
    try
      val engine = WvletEngine()
      tables.foreach(engine.catalog.register)
      engine.memoryPool shouldBeTheSameInstanceAs pool
      intercept[WvletLangException] {
        run(engine, joinQuery)
      }.statusCode shouldBe StatusCode.RESOURCE_EXHAUSTED
      pool.reservedBytes shouldBe 0L
    finally
      MemoryPool.setProcessPool(prev)
  }

  test("should scope the current context to a block") {
    val c = MemoryPool().newQuery()
    MemoryContext.current shouldBeTheSameInstanceAs MemoryContext.NoOp
    MemoryContext.withCurrent(c) {
      MemoryContext.current shouldBeTheSameInstanceAs c
    }
    MemoryContext.current shouldBeTheSameInstanceAs MemoryContext.NoOp
    MemoryContext.NoOp.reserve(Long.MaxValue)
    MemoryContext.NoOp.reservedBytes shouldBe 0L
  }

  test("should estimate vector sizes by width and sampled string lengths") {
    MemoryContext.estimatedBytes(IntVec(PType.Int32, Array(1, 2, 3), null)) shouldBe 12L
    MemoryContext.estimatedBytes(LongVec(PType.Int64, Array(1L, 2L), Array(false, true))) shouldBe
      18L
    // Two 8-byte references plus two strings of 40 bytes of overhead and 5 characters on average
    MemoryContext.estimatedBytes(StrVec(Array("abcd", "efghij"), null)) shouldBe 2L * (8 + 45)
  }

  test("should count references, not strings, for gathered and grouped strings") {
    val plain = StrVec(Array("abcd", "efghij", "klm"), null)
    // A gather holds references to the same Strings
    val gathered = plain.gather(Array(0, 0, 1, 2), 4).asInstanceOf[StrVec]
    gathered.sharesStrings shouldBe true
    MemoryContext.estimatedBytes(gathered) shouldBe 4L * 8
    // A filter keeps each row once, in order: the strings are its own once the source is dropped
    plain.gather(Array(0, 2), 2).asInstanceOf[StrVec].sharesStrings shouldBe false
    // A group key referencing shared strings holds one reference; other string keys 48 bytes
    val key = IndexedSeq(ColRef(0, PType.Str, "s"))
    MemoryContext.keyBytes(key, Batch(Array[Vec](gathered), 4)) shouldBe 8L
    MemoryContext.keyBytes(key, Batch(Array[Vec](plain), 3)) shouldBe 48L
    MemoryContext.keyBytes(key, null) shouldBe 48L
  }

  test("should reserve a join build's index at its real size once built") {
    val n    = 20000
    val keys = Array[Vec](
      LongVec(PType.Int64, Array.tabulate(n)(i => i * 7919L), null),
      LongVec(PType.Int64, Array.tabulate(n)(i => i % 13L), null)
    )
    val schema = Schema(IndexedSeq(Field("a", PType.Int64), Field("b", PType.Int64)))
    val batch  = Batch(keys, n)
    Seq(true, false).foreach { flat =>
      val pool = MemoryPool()
      val q    = pool.newQuery()
      val jb   =
        MemoryContext.withCurrent(q)(
          JoinBuild(
            BatchesOp(schema, Seq(batch)),
            // A flat table takes one key
            IndexedSeq(ColRef(0, PType.Int64, "a"), ColRef(1, PType.Int64, "b")).take(
              if flat then
                1
              else
                2
            ),
            packKeys = false,
            flatTable = flat
          )
        )
      jb.directIndex = false
      jb.ensureBuilt()
      jb.usesFlatTable shouldBe flat
      // The slots of either table, and the hashes and key copies of the per-partition ones, are
      // past the 12 bytes per row reserved before the build
      q.reservedBytes shouldMatch {
        case r: Long if r > MemoryContext.estimatedBytes(batch) + n * JoinBuild.IndexBytesPerRow =>
      }
      jb.free()
      q.reservedBytes shouldBe 0L
      q.close()
    }
  }

  test("should reserve nothing for a query without large holders") {
    reservedBy("from orders select o_orderkey") shouldBe 0L
  }

  test("should reserve bytes for join builds, aggregations, sorts, windows, and shared CTEs") {
    reservedBy(joinQuery) shouldMatch {
      case n: Long if n > 0 =>
    }
    reservedBy("from orders group by o_custkey select o_custkey, n = _.count") shouldMatch {
      case n: Long if n > 0 =>
    }
    reservedBy("from orders select o_orderkey order by o_orderdate") shouldMatch {
      case n: Long if n > 0 =>
    }
    reservedBy(
      "from orders select o_orderkey, rank() over (partition by o_custkey order by o_orderdate) as r"
    ) shouldMatch {
      case n: Long if n > 0 =>
    }
    reservedBy("""with c as { from orders where o_orderkey < 100 select o_orderkey }
        |from c
        |concat { from c }""".stripMargin) shouldMatch {
      case n: Long if n > 0 =>
    }
  }

  private val sharedCTE =
    """with c as { from orders where o_orderkey < 20000 select o_orderkey, o_custkey }
      |from c
      |join c as d on c.o_custkey = d.o_custkey
      |select c.o_orderkey""".stripMargin

  test("should return a shared CTE result's memory once its last reader finishes") {
    val on = drainedIn(sharedCTE, OptimizerOptions())
    on.peakBytes shouldMatch {
      case n: Long if n > 0 =>
    }
    on.reservedBytes shouldBe 0L
    // Off, the result is held until the query ends
    val off = drainedIn(sharedCTE, OptimizerOptions().withDisabled(Optimization.ReleaseCTEResults))
    off.reservedBytes shouldMatch {
      case n: Long if n > 0 =>
    }
    // The rows are the same either way
    val rows = Seq(
      OptimizerOptions(),
      OptimizerOptions().withDisabled(Optimization.ReleaseCTEResults)
    ).map(o => run(engineOf(MemoryPool(), o), sharedCTE).numRows)
    rows.distinct.size shouldBe 1
  }

  test("should release a CTE read by the body of a CTE computed while planning") {
    // Joins read b, so planning computes it (and its read of a) before the query runs
    val q =
      """with a as { from orders where o_orderkey < 20000 select o_orderkey, o_custkey }
        |with b as { from a where o_custkey < 500 select o_custkey }
        |from b
        |join customer on b.o_custkey = c_custkey
        |select k = c_custkey
        |concat { from b join customer on b.o_custkey = c_custkey select k = c_nationkey }
        |concat { from a select k = o_custkey }""".stripMargin
    drainedIn(q, OptimizerOptions()).reservedBytes shouldBe 0L
  }

  test("should read a shared CTE result in full after a reader stopped early") {
    val q =
      """with c as { from orders where o_orderkey < 20000 select o_orderkey }
        |from c
        |limit 1
        |concat { from c }""".stripMargin
    val all = run(engineOf(MemoryPool()), "from orders where o_orderkey < 20000 select o_orderkey")
    run(engineOf(MemoryPool()), q).numRows shouldBe all.numRows + 1
  }

  test("should count the groups of a partitioned aggregation's partitions") {
    // Runs tasks on the calling thread, but partitions as a parallel runner does
    object PartitioningRunner extends TaskRunner:
      def parallelism: Int                               = 4
      def submit[A](task: () => A): TaskRunner.Handle[A] = TaskRunner.Sequential.submit(task)
    val n      = 10000
    val keys   = LongVec(PType.Int64, Array.tabulate(n)(_.toLong), null)
    val schema = Schema(IndexedSeq(Field("k", PType.Int64)))
    val input  = Batch(Array[Vec](keys), n)
    val memory = MemoryPool().newQuery()
    val op     =
      MemoryContext.withCurrent(memory) {
        PartitionedAggOp(
          BatchesOp(schema, Seq(input)),
          IndexedSeq(ColRef(0, PType.Int64, "k")),
          IndexedSeq(AggCall("count_star", Nil, false, None, PType.Int64)),
          Schema(IndexedSeq(Field("k", PType.Int64), Field("n", PType.Int64))),
          PartitioningRunner,
          minParallelRows = 1
        )
      }
    op.drain().map(_.size).sum shouldBe n
    // Returned once the aggregation emitted its groups
    memory.reservedBytes shouldBe 0L
    // The input, and the partitions' groups: a partition's table returns its bytes once drained,
    // while its output (16 bytes per group) stays counted until the aggregation emits it
    memory.peakBytes shouldMatch {
      case b: Long if b >= MemoryContext.estimatedBytes(input) + 16L * n =>
    }
  }

  test("should fail a query past the limit that its tasks and pages share") {
    val pool   = MemoryPool()
    val shared = SharedMemoryLimit(100)
    val a      = pool.newQuery(shared = Some(shared))
    val b      = pool.newQuery(shared = Some(shared))
    val other  = pool.newQuery(shared = Some(SharedMemoryLimit(100)))
    a.reserve(60)
    other.reserve(100)
    val held = b.child()
    held.reserve(30)
    shared.add(10)
    shared.bytes shouldBe 100L
    b.reserveIfRoom(1) shouldBe false
    // Refused by the task's own limit, so it leaves the shared one as it was
    val small = SharedMemoryLimit(100)
    pool.newQuery(10, Some(small)).reserveIfRoom(11) shouldBe false
    small.bytes shouldBe 0L
    intercept[WvletLangException](b.reserve(1)).statusCode shouldBe StatusCode.RESOURCE_EXHAUSTED
    b.close()
    shared.bytes shouldBe 70L
    // What other tasks give back can be used again
    a.reserveIfRoom(30) shouldBe true
    shared.add(-10)
    a.close()
    shared.bytes shouldBe 0L
    other.close()
    pool.reservedBytes shouldBe 0L
  }

end MemoryAccountingTest
