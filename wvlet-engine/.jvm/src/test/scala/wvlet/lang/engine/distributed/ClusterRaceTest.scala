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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.api.v1.query.QueryOutcome
import wvlet.lang.compiler.*
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.compiler.query.InputMeter
import wvlet.lang.compiler.query.QueryResources
import wvlet.lang.engine.EngineTPCHBench
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.exec.Operator
import wvlet.lang.engine.exec.QueryToken
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.vector.*
import wvlet.uni.test.UniTest

import java.util.concurrent.CompletableFuture
import java.util.concurrent.CountDownLatch
import java.util.concurrent.ExecutionException
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicLong

/** [[RaceOp]]: a query run on the local engine and a cluster at once (`distributed_race_local`) */
class ClusterRaceTest extends UniTest:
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

  private def rows(e: WvletEngine, query: String): Seq[String] =
    withQuery(query)(q =>
      e.execute(GenSQL.expand(q, summon[Context])).toExternalRows().map(_.mkString("|")).sorted
    )

  private def options: ClusterOptions = ClusterOptions()
    .withWorkers(2)
    .withWorkerThreads(2)
    .withBroadcastRows(0)
    .withBroadcastBytes(0)
    .withChunkRows(500)
    .withPageRows(100)
    .withHeartbeatMillis(20)

  // A cluster query of q3 and its rows as a ClusterOp
  private def clusterOp(e: WvletEngine, cluster: LocalCluster): ClusterOp =
    withQuery("q3") { q =>
      val p = e.runtimePlan(GenSQL.expand(q, summon[Context]))
      ClusterOp(cluster, cluster.prepare(p), p.schema)
    }

  private def strings(schema: Schema, batches: Seq[Batch]): Seq[String] =
    wvlet.lang.engine.EngineResult(schema, batches).toExternalRows().map(_.mkString("|")).sorted

  // Wait until the cluster's workers dropped every attempt (they learn of an ended query from a
  // heartbeat)
  private def awaitDropped(cluster: LocalCluster): Unit =
    val deadline = System.currentTimeMillis() + 10_000
    while cluster.liveAttempts > 0 && System.currentTimeMillis() < deadline do
      Thread.sleep(10)
    cluster.liveAttempts shouldBe 0
    cluster.spoolFiles shouldBe 0

  test("should return the local rows and cancel the cluster query when the local side wins") {
    val e       = engine()
    val cluster = LocalCluster(e, options)
    try
      val expected = rows(engine(), "q3")
      val started  = CountDownLatch(1)
      // Every cluster task stalls, so the local side finishes first
      cluster.setOnTaskStart { (_, _, _, _) =>
        started.countDown()
        Thread.sleep(200)
      }
      val remote = clusterOp(e, cluster)
      val q3     =
        withQuery("q3")(q => e.noAccelerator().physicalPlan(GenSQL.expand(q, summon[Context])))
      // Under load the local side could finish before a cluster task starts: it waits for one
      val local =
        new Operator:
          def schema: Schema               = q3.schema
          protected def nextBatch(): Batch =
            started.await(10, TimeUnit.SECONDS)
            q3.next()
          override def close(): Unit = q3.close()
      val race = RaceOp(local, remote)
      val out  = QueryToken.asQuery(_ => race.drain())
      race.winner shouldBe ExecutionMode.Local
      strings(race.schema, out) shouldBe expected
      started.getCount shouldBe 0
      awaitDropped(cluster)
    finally
      cluster.close()
  }

  test("should run the local side alone when the cluster side's thread can't start") {
    val e       = engine()
    val cluster = LocalCluster(e, options)
    try
      val remote                            = clusterOp(e, cluster)
      val expected                          = rows(engine(), "q3")
      def noThread(r: Runnable): Thread     = throw OutOfMemoryError("no threads left")
      def race(local: Operator): Seq[Batch] = CompletableFuture
        .supplyAsync(() => QueryToken.asQuery(_ => RaceOp(local, remote, noThread).drain()))
        .get(30, TimeUnit.SECONDS)
      val q3 =
        withQuery("q3")(q => e.noAccelerator().physicalPlan(GenSQL.expand(q, summon[Context])))
      strings(q3.schema, race(q3)) shouldBe expected
      // Both sides failed: the query fails instead of waiting for the cluster's rows
      val failing =
        new Operator:
          def schema: Schema               = remote.schema
          protected def nextBatch(): Batch = throw IllegalStateException("local failure")
      intercept[ExecutionException](race(failing)).getCause.getMessage shouldBe "local failure"
    finally
      cluster.close()
  }

  test("should return the cluster rows and stop the local side when the cluster wins") {
    val e       = engine()
    val cluster = LocalCluster(e, options)
    try
      val remote   = clusterOp(e, cluster)
      val expected = strings(remote.schema, cluster.execute(remote.plan))
      // A local side that never finishes until its query is cancelled
      val closed = AtomicBoolean(false)
      val local  =
        new Operator:
          def schema: Schema               = remote.schema
          protected def nextBatch(): Batch =
            while true do
              QueryToken.check()
              Thread.sleep(5)
            null
          override def close(): Unit = closed.set(true)
      val race = RaceOp(local, remote)
      val out  = QueryToken.asQuery(_ => race.drain())
      race.winner shouldBe ExecutionMode.Distributed
      strings(race.schema, out) shouldBe expected
      closed.get() shouldBe true
      // The local side's cancellation doesn't leave the thread interrupted
      Thread.currentThread().isInterrupted shouldBe false
      awaitDropped(cluster)
    finally
      cluster.close()
  }

  private class Limit(max: Long) extends InputMeter:
    val sum                              = AtomicLong()
    override def read(bytes: Long): Unit = sum.addAndGet(bytes)
    override def check(): Unit           =
      if sum.get() > max then
        throw overLimit

  private def overLimit: WvletLangException = StatusCode
    .RESOURCE_EXHAUSTED
    .newException(s"The query read more than ${QueryOutcome.MaxQueryInput} allows")

  test("should count what the cluster reads in a race for the limits of the query") {
    val e       = engine()
    val cluster = LocalCluster(e, options)
    try
      def run(limit: Limit): Seq[Batch] =
        val remote = clusterOp(e, cluster)
        val local  =
          new Operator:
            def schema: Schema               = remote.schema
            protected def nextBatch(): Batch =
              while true do
                QueryToken.check()
                Thread.sleep(5)
              null
        QueryToken.asCountedQuery(QueryResources(limit))(_ => RaceOp(local, remote).drain())
      val all = Limit(Long.MaxValue)
      run(all).nonEmpty shouldBe true
      all.sum.get() > 1000L shouldBe true
      intercept[WvletLangException](run(Limit(1000))).statusCode shouldBe
        StatusCode.RESOURCE_EXHAUSTED
      awaitDropped(cluster)
    finally
      cluster.close()
  }

  test("should not wait for the cluster when the local side is stopped at a limit") {
    val e       = engine()
    val cluster = LocalCluster(e, options)
    try
      def run(failure: Throwable): Seq[Batch] =
        val remote = clusterOp(e, cluster)
        val local  =
          new Operator:
            def schema: Schema               = remote.schema
            protected def nextBatch(): Batch = throw failure
        QueryToken.asQuery(_ => RaceOp(local, remote).drain())
      // No task of the cluster ends before the race does
      val ended = CountDownLatch(1)
      cluster.setOnTaskStart((_, _, _, _) => ended.await(30, TimeUnit.SECONDS))
      try
        CompletableFuture
          .supplyAsync(() => intercept[WvletLangException](run(overLimit)).statusCode)
          .get(10, TimeUnit.SECONDS) shouldBe StatusCode.RESOURCE_EXHAUSTED
      finally ended.countDown()
      awaitDropped(cluster)
      // The cluster's rows replace those of a local side that failed otherwise
      run(IllegalStateException("broken")).nonEmpty shouldBe true
    finally
      cluster.close()
  }

  test("should stop both sides when the query's thread is interrupted") {
    val e       = engine()
    val cluster = LocalCluster(e, options)
    val started = CountDownLatch(1)
    val stopped = CountDownLatch(1)
    try
      cluster.setOnTaskStart { (_, _, _, _) =>
        started.countDown()
        stopped.await(30, TimeUnit.SECONDS)
      }
      val remote = clusterOp(e, cluster)
      val local  =
        new Operator:
          def schema: Schema               = remote.schema
          protected def nextBatch(): Batch =
            while true do
              QueryToken.check()
              Thread.sleep(5)
            null
      val failure = java.util.concurrent.atomic.AtomicReference[Throwable]()
      val t       = Thread(() =>
        try
          QueryToken.asQuery(_ => RaceOp(local, remote).drain())
          ()
        catch
          case x: Throwable =>
            failure.set(x)
      )
      t.start()
      // The cluster side runs, and can't win
      started.await(10, TimeUnit.SECONDS) shouldBe true
      t.interrupt()
      t.join(10_000)
      t.isAlive shouldBe false
      failure.get().getMessage shouldContain "cancelled"
      stopped.countDown()
      awaitDropped(cluster)
    finally
      stopped.countDown()
      cluster.close()
    end try
  }

  test("should race a query planned near the threshold") {
    val local   = rows(engine(), "q3")
    val e       = engine()
    val cluster = LocalCluster(e, options)
    try
      val race = ModeOptions().withMode(ExecutionMode.Race)
      val a    = ClusterAccelerator(cluster, race)
      val r    = e.withAccelerator(a)
      rows(r, "q3") shouldBe local
      withQuery("q3")(q => r.explain(GenSQL.expand(q, summon[Context]))) shouldContain "Race"
      awaitDropped(cluster)
    finally
      cluster.close()
  }

  test("should run a forced race on the cluster without distributed_race_local") {
    val e       = engine(OptimizerOptions().withDisabled(Optimization.DistributedRaceLocal))
    val cluster = LocalCluster(e, options)
    try
      val r = e.withAccelerator(
        ClusterAccelerator(cluster, ModeOptions().withMode(ExecutionMode.Race))
      )
      val plan = withQuery("q6")(q => r.explain(GenSQL.expand(q, summon[Context])))
      plan shouldContain "Distributed"
      (plan.contains("Race")) shouldBe false
    finally
      cluster.close()
  }

  test("should race queries whose estimates are close") {
    val o = ModeOptions()
      .withDistributeBytes(0)
      .withScanBytesPerMilli(1)
      .withClusterCost(2)
      .withClusterStartMillis(0)
    // local 4000 / 4 = 1000 ms, cluster 2 x 4000 / 6 = 1333 ms: within 1.5x
    val near = InputSize(4000, 1, 0)
    ModeSelector(o, 4, 6, false, races = true).decide(near).mode shouldBe ExecutionMode.Race
    ModeSelector(o, 4, 6, false, races = false).decide(near).mode shouldBe ExecutionMode.Local
    // cluster 2 x 4000 / 64 = 125 ms: far below
    ModeSelector(o, 4, 64, false, races = true).decide(near).mode shouldBe ExecutionMode.Distributed
  }

end ClusterRaceTest
