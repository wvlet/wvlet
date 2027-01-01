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
package wvlet.lang.engine.distributed

import wvlet.lang.compiler.*
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.engine.EngineResult
import wvlet.lang.engine.EngineTPCHBench
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.runtime.Stats
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest
import java.util.concurrent.atomic.AtomicLong

/** [[LocalCluster]]: which stages stay in this process, and runs that lose a worker */
class LocalClusterTest extends UniTest:

  private def eventually(cond: => Boolean): Unit =
    val deadline = System.currentTimeMillis() + 10000
    while !cond && System.currentTimeMillis() < deadline do
      Thread.sleep(10)
    cond shouldBe true

  private val compiler = Compiler(
    CompilerOptions(sourceFolders = List("spec/tpch"), workEnv = WorkEnv("spec/tpch"))
  )

  private def engine(o: OptimizerOptions = OptimizerOptions()): WvletEngine =
    val e = WvletEngine(baseDir = "spec/tpch", optimizer = o)
    EngineTPCHBench
      .tables
      .foreach(t => e.catalog.registerParquet(t, s"spec/tpch/data/${t}.parquet"))
    e

  private def withQuery[A](name: String)(f: Context ?=> wvlet.lang.model.plan.Relation => A): A =
    val unit      = compiler.localCompilationUnits.find(_.sourceFile.fileName == s"${name}.wv").get
    given Context = compiler.compileSingleUnit(unit).context
    f(EngineTPCHBench.queryOf(unit).get)

  private def withSql[A](sql: String)(f: Context ?=> wvlet.lang.model.plan.Relation => A): A =
    val unit = CompilationUnit(SourceFile.fromString("q.sql", sql))
    val c    = Compiler(
      CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv("spec/tpch"), dbType = DBType.Wvlet)
    )
    given Context = c.compileSingleUnit(unit).context
    f(EngineTPCHBench.queryOf(unit).get)

  private def rows(e: WvletEngine, query: String): Seq[String] =
    withQuery(query)(q =>
      e.execute(GenSQL.expand(q, summon[Context])).toExternalRows().map(_.mkString("|")).sorted
    )

  test("should run q15's scalar subquery on the cluster, sharing its aggregation of lineitem") {
    val expected = rows(engine(), "q15")
    // Stages, and those that read lineitem
    def stages(o: OptimizerOptions): (Int, Int) =
      val e       = engine(o)
      val cluster = LocalCluster(e, ClusterOptions().withWorkers(2))
      try
        val dist = e.withAccelerator(ClusterAccelerator(cluster))
        rows(dist, "q15") shouldBe expected
        // The plan the query runs, after the planner shares its equal scans
        withQuery("q15") { q =>
          val text  = dist.physicalPlan(GenSQL.expand(q, summon[Context])).explain()
          val lines = text.linesIterator.toSeq
          (lines.count(_.trim.startsWith("Stage ")), lines.count(_.contains("Scan[lineitem]")))
        }
      finally
        cluster.close()
    val on  = stages(OptimizerOptions())
    val off = stages(OptimizerOptions().withDisabled(Optimization.DistributedScalarSubqueryJoins))
    (on._1 > off._1) shouldBe true
    // The join and the max read one shared aggregation of lineitem
    on._2 shouldBe 1
    stages(OptimizerOptions().withDisabled(Optimization.DistributedSharedSubplans))._2 shouldBe 2
  }

  test("should aggregate DISTINCT values on the cluster as the local engine does") {
    val e       = engine()
    val cluster = LocalCluster(e, ClusterOptions().withWorkers(2).withChunkRows(500))
    try
      val dist = e.withAccelerator(ClusterAccelerator(cluster))
      Seq(
        "count(distinct l_suppkey), count(*), count(l_comment), avg(l_quantity), min(l_shipdate)",
        "sum(distinct l_linenumber), avg(distinct l_linenumber), max(distinct l_linenumber)",
        """count(distinct l_suppkey) filter (where l_tax > 0.05), sum(l_tax),
          |count(distinct l_suppkey) filter (where l_quantity < 3), count(distinct l_suppkey),
          |count(*) filter (where l_tax > 0.05)""".stripMargin,
        "count(distinct nullif(l_linenumber, 1)), count(nullif(l_linenumber, 1)), sum(l_orderkey)",
        "count(distinct upper(l_shipmode)), avg(l_orderkey), avg(l_discount)"
      ).foreach { calls =>
        // Some rows, and none: counts are 0 then, and other calls NULL
        Seq("l_orderkey < 5000", "l_orderkey < 0").foreach { where =>
          withSql(s"select ${calls} from lineitem where ${where}") { q =>
            val sql                                 = GenSQL.expand(q, summon[Context])
            def rowsOf(x: WvletEngine): Seq[String] = x
              .execute(sql)
              .toExternalRows()
              .map(_.mkString("|"))
            rowsOf(dist) shouldBe rowsOf(e)
          }
        }
      }
    finally
      cluster.close()
  }

  test("should draw a volatile key once per row on the cluster") {
    val e       = engine(OptimizerOptions().withDisabled(Optimization.DistributedModeSelection))
    val cluster = LocalCluster(
      e,
      ClusterOptions().withWorkers(2).withTasks(3).withBuckets(8).withChunkRows(500)
    )
    try
      val dist = e.withAccelerator(ClusterAccelerator(cluster))
      // One row per group, and the first row of each partition
      Seq(
        "select (random() * 4)::int as g, median(l_quantity) as v from lineitem group by 1",
        "select (random() * 4)::int as g, sum(l_quantity) as v from lineitem group by 1",
        """select r from (
          |  select row_number() over (partition by (random() * 4)::int order by l_orderkey) as r
          |  from lineitem) s
          |where r = 1""".stripMargin
      ).foreach { sql =>
        withSql(sql) { q =>
          dist.execute(GenSQL.expand(q, summon[Context])).toExternalRows().size shouldBe 5
        }
      }
      // Each task cuts its rows to the first ones by the key that the coordinator sorts by
      withSql("select l_orderkey from lineitem order by random() limit 10") { q =>
        val plan  = dist.physicalPlan(GenSQL.expand(q, summon[Context])).explain()
        val sorts = plan.linesIterator.filter(_.contains("Sort(")).toSeq
        sorts.nonEmpty shouldBe true
        sorts.filter(_.contains("random()")) shouldBe Nil
      }
    finally
      cluster.close()
  }

  test("should run a query over TIME and BINARY values on the cluster") {
    val e       = engine(OptimizerOptions().withDisabled(Optimization.DistributedModeSelection))
    val cluster = LocalCluster(e, ClusterOptions().withWorkers(2).withTasks(2))
    try
      val dist = e.withAccelerator(ClusterAccelerator(cluster))
      Seq(
        "select l_shipmode::blob as b, max('10:20:30'::time) as t, count(*) as c from lineitem group by 1",
        """select l_orderkey, array_agg(l_shipmode::blob order by l_linenumber) as bs
          |from lineitem where l_orderkey < 40 group by l_orderkey""".stripMargin
      ).foreach { sql =>
        withSql(sql) { q =>
          val x                                   = GenSQL.expand(q, summon[Context])
          def rowsOf(e: WvletEngine): Seq[String] =
            e.execute(x).toExternalRows().map(_.mkString("|")).sorted
          dist.physicalPlan(x).explain() shouldContain "Distributed"
          rowsOf(dist) shouldBe rowsOf(e)
        }
      }
    finally
      cluster.close()
  }

  test("should filter only the read of a CTE that a join filter is for") {
    // Both reads join on another column of the same scan
    val sql =
      """with x as (select o_orderkey as k, o_custkey as c from orders)
        |select u.i, u.a, u.b
        |from (select 1 as i, k as a, c as b from x union all select 2, c, k from x) u
        |join customer on u.a = c_custkey where c_nationkey = 3""".stripMargin
    val e       = engine(OptimizerOptions().withDisabled(Optimization.DistributedModeSelection))
    val cluster = LocalCluster(
      e,
      ClusterOptions().withWorkers(2).withBroadcastRows(5000).withBroadcastBytes(0)
    )
    try
      val dist = e.withAccelerator(ClusterAccelerator(cluster))
      withSql(sql) { q =>
        val x                                   = GenSQL.expand(q, summon[Context])
        def rowsOf(e: WvletEngine): Seq[String] =
          e.execute(x).toExternalRows().map(_.mkString("|")).sorted
        val local = rowsOf(e)
        local.count(_.startsWith("1|")) shouldBe 12
        rowsOf(dist) shouldBe local
      }
    finally
      cluster.close()
  }

  test("should reject a grouped scalar subquery on the cluster, as the local engine does") {
    val e       = engine()
    val cluster = LocalCluster(e, ClusterOptions().withWorkers(2))
    try
      val dist = e.withAccelerator(ClusterAccelerator(cluster))
      withSql(
        """select n_name from nation n join region r on n.n_regionkey = r.r_regionkey
          |where n_nationkey = (
          |  select max(c_nationkey) from customer group by c_mktsegment having count(*) > 0)"""
          .stripMargin
      ) { q =>
        intercept[wvlet.lang.api.WvletLangException] {
          dist.execute(GenSQL.expand(q, summon[Context])).toExternalRows()
        }.getMessage shouldContain "more than one row"
      }
    finally
      cluster.close()
  }

  test("should filter q18's orders by its HAVING build with distributed_having_build_filters") {
    val expected                           = rows(engine(), "q18")
    def filters(o: OptimizerOptions): Long =
      val e = engine(o)
      // Partitioned joins, as at SF1000, where the HAVING build isn't known to be small
      val cluster = LocalCluster(
        e,
        ClusterOptions().withWorkers(2).withBroadcastRows(0).withBroadcastBytes(0)
      )
      try
        rows(e.withAccelerator(ClusterAccelerator(cluster)), "q18") shouldBe expected
        cluster.stats.joinFilters.get()
      finally
        cluster.close()
    val base = OptimizerOptions().withDisabled(
      Optimization.DistributedModeSelection,
      Optimization.DistributedAdaptiveBroadcast
    )
    (
      filters(base) > filters(base.withDisabled(Optimization.DistributedHavingBuildFilters))
    ) shouldBe true
  }

  test("should filter a broadcast candidate's probe when its build stays partitioned") {
    // Join filters and broadcast switches of the join of lineitem and the parts of one brand, its right input
    def run(candidateFilters: Boolean, broadcastRows: Double): (Long, Long) =
      val sql =
        """select l_orderkey, l_linenumber from lineitem
          |where l_partkey in (select p_partkey from part where p_brand = 'Brand#12')""".stripMargin
      val on      = OptimizerOptions().withDisabled(Optimization.DistributedModeSelection)
      val options =
        if candidateFilters then
          on
        else
          on.withDisabled(Optimization.DistributedCandidateJoinFilters)
      val e       = engine(options)
      val cluster = LocalCluster(
        e,
        ClusterOptions()
          .withWorkers(2)
          .withBroadcastRows(0)
          .withBroadcastBytes(0)
          .withAdaptiveBroadcastRows(broadcastRows)
      )
      try
        withSql(sql) { q =>
          val expanded               = GenSQL.expand(q, summon[Context])
          def sorted(x: WvletEngine) =
            x.execute(expanded).toExternalRows().map(_.mkString("|")).sorted
          sorted(e.withAccelerator(ClusterAccelerator(cluster))) shouldBe sorted(engine())
        }
        (cluster.stats.joinFilters.get(), cluster.stats.broadcastSwitches.get())
      finally
        cluster.close()

    end run

    run(candidateFilters = true, broadcastRows = 0) shouldBe (1L, 0L)
    run(candidateFilters = false, broadcastRows = 0) shouldBe (0L, 0L)
    // The build is broadcast: the probe merges into the join, whose filter is dropped
    run(candidateFilters = true, broadcastRows = 1e6) shouldBe (0L, 1L)
  }

  test("should say which stages can't leave this process") {
    val e       = engine()
    val cluster = LocalCluster(e)
    try
      withSql("select table_name from information_schema.tables") { q =>
        val plan = cluster.prepare(e.runtimePlan(GenSQL.expand(q, summon[Context])))
        debug(plan.explain)
        plan.processBound.values.mkString shouldContain "MemTable"
        plan.explain shouldContain "runs only in this process"
      }
    finally cluster.close()
  }

  test("should run workers on pools of their own and count exchange pages") {
    val local   = rows(engine(), "q3")
    val e       = engine()
    val cluster = LocalCluster(
      e,
      ClusterOptions()
        .withWorkers(2)
        .withWorkerThreads(2)
        .withBroadcastRows(0)
        .withBroadcastBytes(0)
        .withChunkRows(500)
    )
    try
      rows(e.withAccelerator(ClusterAccelerator(cluster)), "q3") shouldBe local
      val c = cluster.counters.toMap
      (c("pages") > 0) shouldBe true
      (c("page_bytes") > 0) shouldBe true
      (c("page_rows") > 0) shouldBe true
      (c("sink_nanos") > 0) shouldBe true
      (c("fragment_decode_nanos") > 0) shouldBe true
      c("result_rows") shouldBe local.size.toLong
    finally
      cluster.close()
  }

  test("should run a lost worker's replayable tasks again") {
    val local = rows(engine(), "q3")
    // Stage 0 (a probe side) would merge into its join under distributed_adaptive_broadcast
    val e       = engine(OptimizerOptions().withDisabled(Optimization.DistributedAdaptiveBroadcast))
    val cluster = LocalCluster(
      e,
      ClusterOptions()
        .withWorkers(3)
        .withSlots(1)
        .withBroadcastRows(0)
        .withBroadcastBytes(0)
        .withChunkRows(500)
        .withPageRows(100)
        .withHeartbeatMillis(20)
    )
    try
      // The worker that starts the first attempt of task 1 of the first stage dies
      cluster.setOnTaskStart { (stage, task, attempt, worker) =>
        if stage == 0 && task == 1 && attempt == 1 then
          cluster.killWorker(worker)
      }
      rows(e.withAccelerator(ClusterAccelerator(cluster)), "q3") shouldBe local
      cluster.stats.lostWorkers.get() shouldBe 1L
      cluster.stats.taskRetries.get() >= 1L shouldBe true
      cluster.stats.queryRetries.get() shouldBe 0L
    finally
      cluster.close()
  }

  test("should run the query again when a worker with a consumer task is lost") {
    val local   = rows(engine(), "q1")
    val e       = engine()
    val cluster = LocalCluster(
      e,
      ClusterOptions()
        .withWorkers(3)
        .withSlots(1)
        .withChunkRows(500)
        .withPageRows(100)
        .withHeartbeatMillis(20)
    )
    try
      // The first worker to start a task that reads an exchange dies
      val killed = java.util.concurrent.atomic.AtomicBoolean(false)
      cluster.setOnTaskStart { (stage, task, attempt, worker) =>
        if stage > 0 && killed.compareAndSet(false, true) then
          cluster.killWorker(worker)
      }
      rows(e.withAccelerator(ClusterAccelerator(cluster)), "q1") shouldBe local
      // A parallel read can run the query again before the lease expires
      eventually(cluster.stats.lostWorkers.get() == 1L)
      cluster.stats.queryRetries.get() shouldBe 1L
    finally
      cluster.close()
  }

  test("should lease held probes and their builds first, the largest probe's first") {
    // Each join's probe (partsupp, then lineitem) waits for a Bloom filter of its part build
    val sql =
      """select a.n, b.n from
        |(select count(*) as n from partsupp join part on ps_partkey = p_partkey
        |  where p_name like 'forest%') a
        |cross join
        |(select count(*) as n from lineitem join part on l_partkey = p_partkey
        |  where p_name like 'forest%') b""".stripMargin
    def run(o: OptimizerOptions): (Seq[String], Seq[Int], ClusterPlan) =
      val e       = engine(o.withDisabled(Optimization.DistributedAdaptiveBroadcast))
      val cluster = LocalCluster(
        e,
        ClusterOptions().withWorkers(1).withSlots(1).withBroadcastRows(0).withBroadcastBytes(0)
      )
      try
        val started = java.util.concurrent.ConcurrentLinkedQueue[Int]()
        cluster.setOnTaskStart((stage, _, _, _) => started.add(stage))
        withSql(sql) { q =>
          val r = e
            .withAccelerator(ClusterAccelerator(cluster))
            .execute(GenSQL.expand(q, summon[Context]))
            .toExternalRows()
            .map(_.mkString("|"))
          (
            r,
            started.toArray.toSeq.map(_.asInstanceOf[Int]).distinct,
            cluster.prepare(e.runtimePlan(GenSQL.expand(q, summon[Context])))
          )
        }
      finally
        cluster.close()
    val (expected, _, _) = run(
      OptimizerOptions().withDisabled(Optimization.DistributedBloomJoinFilters)
    )
    val (got, order, plan) = run(OptimizerOptions())
    got shouldBe expected
    val held = JoinFilters
      .candidates(plan.stages, Double.MaxValue)
      .map(_.head)
      .filter(JoinFilters.worthWaiting(plan.stages, _, JoinFilters.LargeBloomProbeRatio))
      .sortBy(f => -Stats.rows(plan.stages.stages(f.probe).plan))
    debug(plan.explain)
    // Without distributed_build_first_leases, lineitem's build is deferred behind the partsupp probe
    held.size shouldBe 2
    val builds = held.map(f => order.indexOf(f.build))
    builds shouldBe builds.sorted
    val probes = held.map(f => order.indexOf(f.probe))
    probes shouldBe probes.sorted
    builds.head < probes.head shouldBe true
  }

  test("should not let a long query's queued tasks hold up a short query") {
    // The number of the long query's tasks that started after the short one came, before it ended
    def longTasksMeanwhile(o: OptimizerOptions): Int =
      val e       = engine(o)
      val cluster = LocalCluster(e, ClusterOptions().withWorkers(1).withSlots(1).withTasks(16))
      try
        val dist    = e.withAccelerator(ClusterAccelerator(cluster))
        val started = java.util.concurrent.CountDownLatch(1)
        val both    = java.util.concurrent.CountDownLatch(1)
        cluster.setOnTaskStart { (_, _, _, _) =>
          started.countDown()
          both.await(30, java.util.concurrent.TimeUnit.SECONDS)
        }
        val long = java.util.concurrent.CompletableFuture.supplyAsync(() => rows(dist, "q9"))
        started.await(30, java.util.concurrent.TimeUnit.SECONDS) shouldBe true
        val short = java.util.concurrent.CompletableFuture.supplyAsync(() => rows(dist, "q6"))
        eventually(cluster.coordinator.status("auto").runningQueries == 2)
        both.countDown()
        short.get(30, java.util.concurrent.TimeUnit.SECONDS) shouldBe rows(engine(), "q6")
        long.get(30, java.util.concurrent.TimeUnit.SECONDS) shouldBe rows(engine(), "q9")
        val spans = cluster.coordinator.taskSpans(0, Long.MaxValue)
        val ids   = spans.map(_.clusterQueryId).distinct
        ids.size shouldBe 2
        val shortEnd = spans.lastIndexWhere(_.clusterQueryId == ids(1))
        spans.take(shortEnd).count(_.clusterQueryId == ids.head) - 1
      finally
        cluster.close()
      end try
    end longTasksMeanwhile

    val fair   = longTasksMeanwhile(OptimizerOptions())
    val unfair = longTasksMeanwhile(
      OptimizerOptions().withDisabled(Optimization.DistributedFairLeases)
    )
    debug(s"${fair} of the long query's tasks ran first with fair leases, ${unfair} without")
    fair < unfair / 2 shouldBe true
  }

  test("should return a result that doesn't fit in the coordinator's memory from a file") {
    val spill = java.nio.file.Files.createTempDirectory("wvlet-cluster-result").toFile
    val e     = engine().withSpillDirectory(spill.getPath)
    val sql   = "select l_orderkey, l_comment, l_shipdate, l_quantity, l_shipmode from lineitem"
    def files = Option(spill.listFiles()).toSeq.flatten.filterNot(_.getName.contains("exchange"))
    withSql(sql) { q =>
      val r        = GenSQL.expand(q, summon[Context])
      val expected = engine().execute(r).toExternalRows().map(_.mkString("|")).sorted
      val cluster = LocalCluster(e, ClusterOptions().withWorkers(2).withResultMemoryBytes(1L << 16))
      try
        val p      = e.runtimePlan(r)
        val result = cluster.run(cluster.prepare(p), ClusterCancel())
        files.nonEmpty shouldBe true
        EngineResult(p.schema, result.batches.toIndexedSeq)
          .toExternalRows()
          .map(_.mkString("|"))
          .sorted shouldBe expected
        result.close()
        files shouldBe Nil
        // The operator deletes the file with the query
        e.withAccelerator(ClusterAccelerator(cluster)).execute(r).numRows shouldBe expected.size
        files shouldBe Nil
        // A result in memory doesn't count toward the query's limit, as its reader counts its rows
        val roomy = LocalCluster(e, ClusterOptions().withWorkers(2))
        try
          var read = 0
          e.withAccelerator(ClusterAccelerator(roomy))
            .withQueryMemoryLimit(1L << 20)
            .executeInto(r) { (_, next) =>
              Iterator.continually(next()).takeWhile(_ != null).foreach(b => read += b.nn.size)
            }
          read shouldBe expected.size
        finally
          roomy.close()
      finally
        cluster.close()
        FileSystem.deleteRecursively(IOPath.parse(spill.getPath))
    }
  }

  test("should compute a CTE with a volatile function once for all of its readers") {
    val e       = engine(OptimizerOptions().withDisabled(Optimization.DistributedModeSelection))
    val cluster = LocalCluster(e, ClusterOptions().withWorkers(2).withTasks(2))
    try
      val dist = e.withAccelerator(ClusterAccelerator(cluster))
      withSql("""with t as (select o_orderkey as k, random() as r from orders)
          |select count(*) as c from t a join t b on a.k = b.k where a.r = b.r""".stripMargin) {
        q =>
          val x = GenSQL.expand(q, summon[Context])
          dist.physicalPlan(x).explain() shouldContain "Distributed"
          dist.execute(x).toExternalRows().map(_.mkString("|")) shouldBe Seq("15000")
      }
    finally
      cluster.close()
  }

  test("should report every counter of a cluster by name") {
    val stats  = ClusterStats()
    val fields = classOf[ClusterStats].getDeclaredFields.filter(_.getType == classOf[AtomicLong])
    fields.foreach { f =>
      f.setAccessible(true)
      f.get(stats).asInstanceOf[AtomicLong].set(7)
    }
    stats.counters.count(_._2 == 7) shouldBe fields.length
  }

end LocalClusterTest
