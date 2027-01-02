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

import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.*
import wvlet.lang.engine.EngineTPCHBench
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.model.plan.Relation

import java.nio.file.Files
import java.nio.file.Path
import java.sql.DriverManager
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean

/** Tests of writes whose queries run on a cluster */
trait ClusterWriteSuite extends ClusterSuite:
  private val compiler = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))

  protected def writeOptions: ClusterOptions = ClusterOptions()
    .withWorkers(3)
    .withSlots(1)
    .withTasks(3)
    .withBuckets(4)
    .withPageRows(100)
    .withChunkRows(500)
    .withHeartbeatMillis(20)
    .withLeaseMillis(300)

  /** Re-planning would merge the few rows of these queries into one task */
  protected val keepBuckets: OptimizerOptions = OptimizerOptions().withDisabled(
    Optimization.DistributedAdaptiveBuckets
  )

  /**
    * Writes the rows `0 until rows` of `columns`, expressions over `i`, to a new folder `to`, in
    * several files and row groups, so that every query has several leaf tasks
    */
  protected def writeSource(
      to: Path,
      rows: Int,
      files: Int = 4,
      columns: String = "i::bigint as id, (i % 7)::bigint as k, 'n' || i as name"
  ): Path =
    Files.createDirectory(to)
    val c = DriverManager.getConnection("jdbc:duckdb:")
    try (0 until files).foreach { i =>
        c.createStatement()
          .execute(s"""copy (select ${columns}
               |from range(${i * rows / files}, ${(i + 1) * rows / files}) t(i))
               |to '${to}/part-${i}.parquet' (format parquet, row_group_size 2048)""".stripMargin)
      }
    finally c.close()
    to

  protected def relation(query: String): (Relation, Context) =
    val unit = CompilationUnit.fromWvletString(query)
    val r    = compiler.compileSingleUnit(unit)
    if r.hasFailures then
      fail(r.failureReport.values.mkString("\n"))
    (EngineTPCHBench.queryOf(unit).get, r.context)

  protected def failure(run: => Any): WvletLangException = intercept[WvletLangException](run)

  /** Runs `change` once, while the query of a write runs on `cluster` */
  protected def during(cluster: LocalCluster)(change: => Unit): Unit =
    val once = AtomicBoolean(false)
    cluster.setOnAttemptStart((_, _) =>
      if once.compareAndSet(false, true) then
        change
    )

  /** Runs `write`, interrupts it while every attempt is about to start, and checks that it stops */
  protected def interrupted(cluster: LocalCluster)(write: => Unit): Unit =
    val caller    = Thread.currentThread()
    val once      = AtomicBoolean(false)
    val cancelled = CountDownLatch(1)
    cluster.setOnAttemptStart { (_, _) =>
      if once.compareAndSet(false, true) then
        caller.interrupt()
      cancelled.await(10, TimeUnit.SECONDS)
    }
    val stopped =
      try
        write
        false
      catch
        case _: Exception =>
          true
      finally
        cancelled.countDown()
        Thread.interrupted()
    stopped shouldBe true

end ClusterWriteSuite
