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
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.engine.EngineResult
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.catalog.TpchGen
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

/**
  * Hash join builds past the spill threshold spill their partitions that don't fit (`spill_join`)
  */
class JoinSpillTest extends UniTest:
  private val tables = TpchGen.tables(0.01)
  // A build whose partitions are all refused splits into a file per 64 * 64 key hashes, so few keys
  // keep the number of files (slow to create on some machines) small
  private val smallTables = TpchGen.tables(0.002)
  private val spillRoot   = Files.createTempDirectory("wvlet-join-spill-test").toFile

  override def afterAll: Unit =
    def rm(f: File): Unit =
      Option(f.listFiles()).foreach(_.foreach(rm))
      f.delete()
    rm(spillRoot)

  // Aggregations keep their input in memory, so only joins spill
  private def engineOf(
      opts: OptimizerOptions = OptimizerOptions().withDisabled(Optimization.SpillAggregation),
      small: Boolean = false
  ) =
    val e = WvletEngine(optimizer = opts)
      .withMemoryPool(MemoryPool())
      .withSpillDirectory(spillRoot.getPath)
    (
      if small then
        smallTables
      else
        tables
    ).foreach(e.catalog.register)
    e

  private val compiler = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))

  private def run(engine: WvletEngine, query: String): EngineResult =
    withRelation(query)(engine.execute(_))

  private def withRelation[A](query: String)(f: Context ?=> Relation => A): A =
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
    f(find(unit.executionPlan).get)

  private def rowsOf(r: EngineResult): RowBag = RowBag(r.rows)

  /** The partitions the joins of `body` wrote out and joined */
  private def spills[A](body: => A): (A, Long, Long) =
    val evicted = JoinSpill.partitionsEvicted.get()
    val joined  = JoinSpill.partitionsJoined.get()
    val a       = body
    (a, JoinSpill.partitionsEvicted.get() - evicted, JoinSpill.partitionsJoined.get() - joined)

  private def spillFolders: Seq[String] = Option(spillRoot.list()).map(_.toSeq).getOrElse(Nil)

  private val queries = Seq(
    // Inner, one key
    "select o_orderkey, o_custkey, l_linenumber, l_quantity from lineitem join orders " +
      "on l_orderkey = o_orderkey",
    // Two keys and a residual condition
    "select l_orderkey, l_linenumber, ps_availqty from lineitem join partsupp " +
      "on l_partkey = ps_partkey and l_suppkey = ps_suppkey and ps_availqty > l_quantity * 50",
    // A string key
    "select p1.p_partkey, p2.p_partkey from part p1 join part p2 on p1.p_type = p2.p_type " +
      "where p1.p_size < 5",
    // Several joins in one pipeline
    "select c_name, o_orderdate, l_extendedprice from lineitem join orders on l_orderkey = " +
      "o_orderkey join customer on o_custkey = c_custkey where l_quantity > 30",
    // Outer joins
    "select c_custkey, o_orderkey from customer left join orders on c_custkey = o_custkey",
    "select c_custkey, o_orderkey from orders right join customer on o_custkey = c_custkey",
    "select c_custkey, o_orderkey from (select * from customer where c_custkey % 2 = 0) c " +
      "full join (select * from orders where o_orderkey % 3 = 0) o on c_custkey = o_custkey",
    // Semi and anti joins
    "select o_orderkey from orders where o_custkey in (select c_custkey from customer " +
      "where c_acctbal > 0)",
    "select o_orderkey from orders where not exists (select 1 from lineitem " +
      "where l_orderkey = o_orderkey and l_shipdate > date '1998-06-01')",
    // NULL probe keys
    "select c_custkey, k from customer left join (select case when o_orderkey % 2 = 0 then " +
      "null else o_custkey end k from orders) on c_custkey = k"
  )

  // Each key has about 1M pairs, so a spilled partition's join emits several batches
  test("should give the same rows when spilled partitions emit bounded batches") {
    val orders = "(select * from orders where o_orderkey < 20000)"
    val q      =
      s"select count(*), sum(a.o_orderkey * 3 + b.o_custkey) from ${orders} a join ${orders} b " +
        "on a.o_orderpriority = b.o_orderpriority"
    val unbounded = engineOf(
      OptimizerOptions().withDisabled(Optimization.SpillAggregation, Optimization.BoundHashJoins)
    )
    val expected             = rowsOf(run(unbounded, q))
    val (actual, evicted, _) = spills(rowsOf(run(engineOf().withSpillThreshold(16L * 1024), q)))
    actual shouldBe expected
    (evicted > 0) shouldBe true
  }

  test("should give the same rows when join builds spill as when they fit") {
    val inMemory = engineOf(small = true)
    val small    = engineOf(small = true).withSpillThreshold(4L * 1024)
    val large    = engineOf(small = true).withSpillThreshold(16L * 1024)
    queries.foreach { q =>
      val expected             = rowsOf(run(inMemory, q))
      val (actual, evicted, _) = spills(rowsOf(run(small, q)))
      actual shouldBe expected
      // Every join kind spills
      evicted > 0 shouldBe true
      // Some joins are run again where fewer partitions are refused
      if q == queries.head || q == queries(2) || q == queries(3) then
        val (actual, evicted, _) = spills(rowsOf(run(large, q)))
        actual shouldBe expected
        evicted > 0 shouldBe true
        if q == queries(2) then
          // The build has some partitions written out, and the rest in memory
          evicted < JoinSpill.Partitions shouldBe true
    }
    spillFolders shouldBe Nil
  }

  /** A Parquet file of DuckDB's `select` over range(rows), in row groups of `rowGroup` rows */
  private def writeParquet(name: String, select: String, rows: Int, rowGroup: Int): String =
    val path = spillRoot.toPath.getParent.resolve(s"${spillRoot.getName}-${name}.parquet")
    Class.forName("org.duckdb.DuckDBDriver")
    val conn = java.sql.DriverManager.getConnection("jdbc:duckdb:")
    try
      val st = conn.createStatement()
      try st.execute(
          s"copy (select ${select} from range(${rows})) to '${path}' " +
            s"(format parquet, row_group_size ${rowGroup})"
        )
      finally st.close()
    finally
      conn.close()
    path.toFile.deleteOnExit()
    path.toString

  test("should join spilled partitions after a parallel probe, as tasks without outer joins") {
    // A probe of 25 row groups runs as parts, after which the spill tail joins the spilled
    // partitions: a task per partition when one build spilled and no join is right / full
    val fact = writeParquet(
      "fact",
      "range::bigint as id, (range % 720)::bigint as k, (range % 7)::bigint as g",
      50000,
      2048
    )
    val dim    = writeParquet("dim", "range::bigint as k, 'name#' || range as name", 600, 600)
    def engine =
      val e = engineOf()
      e.catalog.registerParquet("fact", fact)
      e.catalog.registerParquet("dim", dim)
      e
    val inMemory = engine
    val spilling = engine.withSpillThreshold(8L * 1024)
    val split    = JoinSpill.splitTails.get()
    Seq(
      "select f.id, d.name from fact f join dim d on f.k = d.k",
      "select f.id, d.name from fact f left join dim d on f.k = d.k",
      "select f.id, d.name from fact f full join dim d on f.k = d.k",
      "select id from fact where k in (select k from dim where k % 3 = 0)",
      "select id from fact f where not exists (select 1 from dim d where d.k = f.k and d.k % 2 = 0)",
      "select f.id, d.name, e.name from fact f join dim d on f.k = d.k " +
        "join dim e on f.id % 600 = e.k",
      "select f.g, count(*), max(d.name) from fact f join dim d on f.k = d.k group by f.g"
    ).foreach { q =>
      val expected                  = rowsOf(run(inMemory, q))
      val (actual, evicted, joined) = spills(rowsOf(run(spilling, q)))
      debug(s"${q}: ${evicted} partitions evicted, ${joined} joined")
      evicted > 0 shouldBe true
      actual shouldBe expected
    }
    JoinSpill.splitTails.get() > split shouldBe true
    spillFolders shouldBe Nil
  }

  test("should build spilled partitions in split tail tasks without waiting on queued tasks") {
    // Every partition build is large enough to build in tasks: a split tail's tasks hold every
    // worker, so builds in tasks of the same runner would wait forever (TPC-H q9, SF10, 1536m)
    val fact = writeParquet(
      "fact2",
      "range::bigint as id, (range % 60000)::bigint as k",
      200000,
      10000
    )
    val dim    = writeParquet("dim2", "range::bigint as k, 'name#' || range as name", 50000, 50000)
    def engine =
      val e = engineOf()
      e.catalog.registerParquet("fact", fact)
      e.catalog.registerParquet("dim", dim)
      e
    val q        = "select f.id, d.name from fact f join dim d on f.k = d.k"
    val expected = rowsOf(run(engine, q))
    val spilling = engine.withSpillThreshold(512L * 1024)
    val key      = "wvlet.engine.partitionedJoinMinRows"
    val split    = JoinSpill.splitTails.get()
    val pool     = java.util.concurrent.Executors.newSingleThreadExecutor()
    System.setProperty(key, "1")
    try
      val f = pool.submit(() => rowsOf(run(spilling, q)))
      f.get(120, java.util.concurrent.TimeUnit.SECONDS) shouldBe expected
    finally
      System.clearProperty(key)
      pool.shutdownNow()
    JoinSpill.splitTails.get() > split shouldBe true
  }

  test("should join the partitions of several spilled builds in stages of tasks") {
    val fact = writeParquet(
      "fact4",
      "range::bigint as id, (range % 720)::bigint as k, (range % 7)::bigint as g",
      50000,
      2048
    )
    val dim  = writeParquet("dim4", "range::bigint as k, 'name#' || range as name", 600, 600)
    val base = OptimizerOptions().withDisabled(Optimization.SpillAggregation)
    def engine(opts: OptimizerOptions) =
      val e = engineOf(opts)
      e.catalog.registerParquet("fact", fact)
      e.catalog.registerParquet("dim", dim)
      e
    val inMemory = engine(base)
    val staged   = engine(base).withSpillThreshold(16L * 1024)
    val serial   = engine(base.withDisabled(Optimization.ParallelSpillStages)).withSpillThreshold(
      16L * 1024
    )
    // Builds without a local runner could wait for tasks behind the tail's: never staged
    val sharedBuilds = engine(base.withDisabled(Optimization.SpillTailLocalBuilds))
      .withSpillThreshold(16L * 1024)
    // The stages also probe builds that are not spilled, below and above the spilled ones
    val small   = "left join (select k, name from dim where k < 40) s on f.g = s.k"
    val queries = Seq(
      "select f.id, d.name, e.name from fact f join dim d on f.k = d.k " +
        "join dim e on f.id % 600 = e.k",
      "select f.id, d.name, e.name from fact f left join dim d on f.k = d.k " +
        "left join dim e on f.id % 840 = e.k",
      "select f.id, d.name, e.name, s.name from fact f " + small +
        " left join dim d on f.k = d.k left join dim e on f.id % 840 = e.k",
      "select f.id, d.name, e.name, h.name from fact f left join dim d on f.k = d.k " +
        "left join dim e on f.id % 840 = e.k left join dim h on f.id % 660 = h.k",
      "select f.g, count(*), count(d.name), max(e.name) from fact f left join dim d on f.k = d.k " +
        "left join dim e on f.id % 840 = e.k group by f.g"
    )
    queries.foreach { q =>
      val expected = rowsOf(run(inMemory, q))
      val s0       = JoinSpill.stagedTails.get()
      rowsOf(run(staged, q)) shouldBe expected
      val s1 = JoinSpill.stagedTails.get()
      s1 > s0 shouldBe true
      // The paths without stages, on the query of the most kinds of builds
      if q == queries(2) then
        rowsOf(run(serial, q)) shouldBe expected
        rowsOf(run(sharedBuilds, q)) shouldBe expected
      JoinSpill.stagedTails.get() shouldBe s1
    }
    // A right / full join's unmatched rows come once, after every partition: not in stages
    val s2    = JoinSpill.stagedTails.get()
    val outer =
      "select f.id, d.name, e.k from fact f left join dim d on f.k = d.k " +
        "full join dim e on f.id % 840 = e.k"
    rowsOf(run(staged, outer)) shouldBe rowsOf(run(inMemory, outer))
    JoinSpill.stagedTails.get() shouldBe s2
    spillFolders shouldBe Nil
  }

  test("should not wait on queued tasks or keep reservations in staged spill tails") {
    val fact = writeParquet(
      "fact5",
      "range::bigint as id, (range % 60000)::bigint as k",
      200000,
      10000
    )
    val dim    = writeParquet("dim5", "range::bigint as k, 'name#' || range as name", 50000, 50000)
    val engine = engineOf()
    engine.catalog.registerParquet("fact", fact)
    engine.catalog.registerParquet("dim", dim)
    val q =
      "select f.id, d.name, e.name from fact f left join dim d on f.k = d.k " +
        "left join dim e on f.id % 70000 = e.k"
    val rows   = run(engine, q).numRows
    val key    = "wvlet.engine.partitionedJoinMinRows"
    val staged = JoinSpill.stagedTails.get()
    val pool   = java.util.concurrent.Executors.newSingleThreadExecutor()
    // Every partition's build is large enough to build in tasks
    System.setProperty(key, "1")
    try
      val f = pool.submit { () =>
        val memory = MemoryPool().newQuery().withSpill(512L * 1024, spillRoot.getPath)
        val n      =
          withRelation(q) { r =>
            MemoryContext.withCurrent(memory) {
              val op = engine.physicalPlan(GenSQL.expand(r, summon[Context]))
              try op.drain().map(_.size).sum
              finally op.close()
            }
          }
        val left = memory.reservedBytes
        memory.close()
        (n, left)
      }
      f.get(120, java.util.concurrent.TimeUnit.SECONDS) shouldBe (rows, 0L)
    finally
      System.clearProperty(key)
      pool.shutdownNow()
    JoinSpill.stagedTails.get() > staged shouldBe true
    spillFolders shouldBe Nil
  }

  test("should drop everything when closed, failed, or cancelled in the middle of a stage") {
    val fact = writeParquet(
      "fact6",
      "range::bigint as id, (range % 60000)::bigint as k",
      400000,
      10000
    )
    val dim    = writeParquet("dim6", "range::bigint as k, 'name#' || range as name", 50000, 50000)
    val engine = engineOf().withSpillThreshold(512L * 1024)
    engine.catalog.registerParquet("fact", fact)
    engine.catalog.registerParquet("dim", dim)
    val q =
      "select f.id, d.name, e.name from fact f left join dim d on f.k = d.k " +
        "left join dim e on f.id % 70000 = e.k"
    def files: Seq[String] = Option(spillRoot.listFiles())
      .toSeq
      .flatten
      .flatMap(d => Option(d.list()).toSeq.flatten)
    // Pulls rows until a stage has started, and one batch of it
    def intoStage(op: Operator): Unit =
      val s0 = JoinSpill.stagedTails.get()
      while JoinSpill.stagedTails.get() == s0 do
        (op.next() != null) shouldBe true
    // Whether some partition was joined after `body` returned
    def joinsAfter(body: => Unit): Boolean =
      body
      val joined = JoinSpill.partitionsJoined.get()
      Thread.sleep(300)
      JoinSpill.partitionsJoined.get() != joined

    // A limit above closes the pipeline while its first stage runs
    var context: MemoryContext = null
    var afterClose             = -1L
    joinsAfter {
      withRelation(q) { r =>
        engine.runQuery(r) { (op, memory) =>
          context = memory
          intoStage(op)
          files.nonEmpty shouldBe true
          op.close()
          files shouldBe Nil
          afterClose = memory.reservedBytes
        }
      }
    } shouldBe false
    afterClose shouldBe 0L
    context.reservedBytes shouldBe 0L
    spillFolders shouldBe Nil

    // The query fails, or its thread is interrupted
    Seq("fail", "cancel").foreach { how =>
      val error = StringBuilder()
      val late  = joinsAfter {
        val t = Thread(() =>
          try
            withRelation(q) { r =>
              engine.runQuery(r) { (op, memory) =>
                context = memory
                intoStage(op)
                if how == "fail" then
                  throw IllegalStateException("failed")
                Thread.currentThread().interrupt()
                op.drain(): Unit
              }
            }
          catch
            case e: WvletLangException =>
              error.append(e.statusCode.toString): Unit
            case e: Throwable =>
              error.append(e.getMessage): Unit
        )
        t.start()
        t.join(60000)
        t.isAlive shouldBe false
      }
      error.toString shouldBe (
        if how == "fail" then
          "INTERNAL_ERROR"
        else
          "QUERY_CANCELLED"
      )
      late shouldBe false
      context.reservedBytes shouldBe 0L
      spillFolders shouldBe Nil
    }
  }

  test("should split every partition of staged tails that is refused memory") {
    val fact = writeParquet(
      "fact7",
      "range::bigint as id, (range % 6000)::bigint as k",
      50000,
      5000
    )
    val dim    = writeParquet("dim7", "range::bigint as k, 'name#' || range as name", 5000, 5000)
    val engine = engineOf()
    engine.catalog.registerParquet("fact", fact)
    engine.catalog.registerParquet("dim", dim)
    val q =
      "select f.id, d.name, e.name from fact f left join dim d on f.k = d.k " +
        "left join dim e on f.id % 7000 = e.k"
    val expected                  = rowsOf(run(engine, q))
    val staged                    = JoinSpill.stagedTails.get()
    val (actual, evicted, joined) = spills(rowsOf(run(engine.withSpillThreshold(1), q)))
    actual shouldBe expected
    JoinSpill.stagedTails.get() > staged shouldBe true
    // Both builds' 64 partitions are refused, and so is what each of them splits into: those are
    // joined without spilling again, whatever the threshold
    evicted shouldBe joined
    debug(s"${evicted} partitions evicted")
    (evicted > 128) shouldBe true
    spillFolders shouldBe Nil
  }

  test("should join probe rows the Bloom filter rules out in memory, for every join kind") {
    // 39 of 40 probe keys have no build row: a spilled build's Bloom filter keeps those out of the
    // probe files, and the in-memory table drops them or emits them unmatched
    val fact = writeParquet(
      "fact3",
      "range::bigint as id, range::bigint as k, (range % 13)::bigint as k2",
      200000,
      10000
    )
    val dim = writeParquet(
      "dim3",
      "(range * 40)::bigint as k, ((range * 40) % 13)::bigint as k2, 'name#' || range as name",
      5000,
      5000
    )
    def engine(opts: OptimizerOptions) =
      val e = engineOf(opts)
      e.catalog.registerParquet("fact", fact)
      e.catalog.registerParquet("dim", dim)
      e
    val base     = OptimizerOptions().withDisabled(Optimization.SpillAggregation)
    val inMemory = engine(base)
    val bloom    = engine(base).withSpillThreshold(256L * 1024)
    val noBloom  = engine(base.withDisabled(Optimization.SpillJoinProbeBloom)).withSpillThreshold(
      256L * 1024
    )
    val queries = Seq(
      "select f.id, d.name from fact f join dim d on f.k = d.k",
      "select f.id, d.name from fact f left join dim d on f.k = d.k",
      "select id from fact f where not exists (select 1 from dim d where d.k = f.k)",
      "select id from fact where k in (select k from dim)",
      "select f.id, d.name from fact f full join dim d on f.k = d.k",
      // Keys of two columns hash by column for the filter
      "select f.id, d.name from fact f left join dim d on f.k = d.k and f.k2 = d.k2"
    )
    queries.foreach { q =>
      val expected                  = rowsOf(run(inMemory, q))
      val skipped                   = JoinSpill.bloomSkippedRows.get()
      val (actual, evicted, joined) = spills(rowsOf(run(bloom, q)))
      debug(s"${q}: ${evicted} partitions evicted, ${joined} joined")
      evicted > 0 shouldBe true
      actual shouldBe expected
      JoinSpill.bloomSkippedRows.get() > skipped shouldBe true
    }
    val before = JoinSpill.bloomSkippedRows.get()
    rowsOf(run(noBloom, queries.head)) shouldBe rowsOf(run(inMemory, queries.head))
    JoinSpill.bloomSkippedRows.get() shouldBe before
    spillFolders shouldBe Nil
  }

  test("should split a spilled partition again when it does not fit") {
    val inMemory = engineOf(small = true)
    // No headroom: every partition is written, and every partition's build splits once more
    val spilling = engineOf(small = true).withSpillThreshold(1)
    queries.foreach { q =>
      val expected                  = rowsOf(run(inMemory, q))
      val (actual, evicted, joined) = spills(rowsOf(run(spilling, q)))
      actual shouldBe expected
    }
    val (_, evicted, joined) = spills(run(spilling, queries.head))
    // The first split's partitions, then each one's own partitions
    evicted > JoinSpill.Partitions shouldBe true
    joined > JoinSpill.Partitions shouldBe true
    spillFolders shouldBe Nil
  }

  test("should match NULL keys of a NULL-equal join across spilled partitions") {
    val schema = Schema(IndexedSeq(Field("k", PType.Int64), Field("v", PType.Int64)))
    // Keys 0 until `keys`, NULL every `nullEvery` rows
    def input(rows: Int, keys: Int, nullEvery: Int): Seq[Batch] = (0 until rows)
      .grouped(1000)
      .map { r =>
        val n = r.size
        val k = LongVec(
          PType.Int64,
          r.map(i => (i % keys).toLong).toArray,
          r.map(_ % nullEvery == 0).toArray
        )
        val v = LongVec(PType.Int64, r.map(_.toLong).toArray, null)
        Batch(Array[Vec](k, v), n)
      }
      .toSeq
    val probe = input(20000, 3000, 7)
    val build = input(8000, 5000, 11)
    val key   = IndexedSeq[VExpr](ColRef(0, PType.Int64, "k"))
    def joined(kind: JoinKind, memory: MemoryContext): Seq[String] =
      MemoryContext
        .withCurrent(memory) {
          val j = HashJoinOp(
            IteratorOp(schema, () => probe.iterator, "probe"),
            IteratorOp(schema, () => build.iterator, "build"),
            key,
            key,
            kind,
            None,
            schema,
            nullsEqual = true
          ).withSpill(true)
          try j
              .drain()
              .flatMap(b =>
                (0 until b.size).map(i => s"${b.column(0).get(i)}|${b.column(1).get(i)}")
              )
          finally j.close()
        }
        .sorted
    Seq(JoinKind.Semi, JoinKind.Anti).foreach { kind =>
      val expected             = joined(kind, MemoryContext.NoOp)
      val memory               = MemoryPool().newQuery().withSpill(1, spillRoot.getPath)
      val (actual, evicted, _) = spills(joined(kind, memory))
      memory.close()
      evicted > 0 shouldBe true
      actual shouldBe expected
    }
    spillFolders shouldBe Nil
  }

  test("should hold the build in memory with spill_join off") {
    val engine = engineOf(
      OptimizerOptions()
        .withDisabled(Optimization.SpillAggregation)
        .withDisabled(Optimization.SpillJoin)
    ).withSpillThreshold(1)
    val (r, evicted, _) = spills(run(engine, queries.head))
    evicted shouldBe 0L
    r.numRows > 0 shouldBe true
  }

  test("should delete a query's spill files when it fails") {
    // Spills past 1 byte, then fails at the 256 KB limit (its gathered c_name rows count as
    // references to the customer build's strings)
    val engine = engineOf().withSpillThreshold(1).withQueryMemoryLimit(256L << 10)
    val e      = intercept[WvletLangException](run(engine, queries(3)))
    e.statusCode shouldBe StatusCode.RESOURCE_EXHAUSTED
    spillFolders shouldBe Nil
  }

  test("should return every reservation of a spilled join once drained") {
    val engine             = engineOf()
    val memory             = MemoryPool().newQuery().withSpill(256L * 1024, spillRoot.getPath)
    val (rows, evicted, _) = spills {
      withRelation(queries(3)) { r =>
        MemoryContext.withCurrent(memory) {
          val op = engine.physicalPlan(GenSQL.expand(r, summon[Context]))
          try op.drain().map(_.size).sum
          finally op.close()
        }
      }
    }
    evicted > 0 shouldBe true
    rows > 0 shouldBe true
    memory.reservedBytes shouldBe 0L
    memory.close()
    spillFolders shouldBe Nil
  }

end JoinSpillTest
