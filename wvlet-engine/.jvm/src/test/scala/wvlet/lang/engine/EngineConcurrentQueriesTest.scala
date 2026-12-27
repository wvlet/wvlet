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
package wvlet.lang.engine

import wvlet.lang.compiler.*
import wvlet.lang.engine.catalog.TpchGen
import wvlet.lang.engine.exec.MemoryPool
import wvlet.lang.engine.exec.RowBag
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.util.concurrent.Callable
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import scala.jdk.CollectionConverters.*

/** Threads that run the TPC-H queries on one engine get the rows of one query at a time */
class EngineConcurrentQueriesTest extends UniTest:
  private val specPath = "spec/tpch"
  private val tables   = TpchGen.tables(0.01)

  private val compiler = Compiler(
    CompilerOptions(
      sourceFolders = List(specPath),
      workEnv = WorkEnv(specPath),
      dbType = DBType.Wvlet
    )
  )

  // Compiled one at a time, as the threads share the compiler
  private val queries = compiler
    .localCompilationUnits
    .filter(_.sourceFile.fileName.matches("q\\d+\\.wv"))
    .map(u => (u, compiler.compileSingleUnit(u).context))

  private val spilledQueries = AtomicInteger()

  private def run(engine: WvletEngine, i: Int): (String, RowBag) =
    val (unit, ctx) = queries(i)
    given Context   = ctx
    val q           = EngineTPCHBench.queryOf(unit).get
    val rows        =
      engine.runQuery(q) { (op, memory) =>
        val r = RowBag(EngineResult(op.schema, memory.drain(op)).rows)
        if memory.spilledBytes > 0 then
          spilledQueries.incrementAndGet()
        r
      }
    unit.sourceFile.fileName -> rows

  // One query at a time, in memory
  private lazy val expected =
    val engine = WvletEngine(baseDir = specPath)
    tables.foreach(engine.catalog.register)
    queries.indices.map(run(engine, _))

  /** The number of queries that spilled in `threads` threads that each run every query */
  private def check(threads: Int, setup: WvletEngine => WvletEngine): Int =
    expected.count(_._2.nonEmpty) > 15 shouldBe true
    val pool   = MemoryPool()
    val engine = setup(WvletEngine(baseDir = specPath).withMemoryPool(pool))
    tables.foreach(engine.catalog.register)
    spilledQueries.set(0)
    val service = Executors.newFixedThreadPool(threads)
    try
      // Each thread starts at another query, so that different ones run together
      val tasks = (0 until threads).map { t =>
        val task: Callable[Seq[(String, RowBag)]] =
          () =>
            queries
              .indices
              .map { k =>
                val i = (k + t * 4) % queries.size
                i -> run(engine, i)
              }
              .sortBy(_._1)
              .map(_._2)
        task
      }
      service
        .invokeAll(tasks.asJava, 120, TimeUnit.SECONDS)
        .asScala
        .foreach(f => f.get() shouldBe expected)
    finally
      service.shutdownNow()
    pool.reservedBytes shouldBe 0L
    spilledQueries.get()

  end check

  test("should return the same rows with several queries at a time") {
    check(6, identity) shouldBe 0
  }

  test("should return the same rows with several spilling queries at a time") {
    val dir = Files.createTempDirectory("wvlet-concurrent-spill")
    try
      val n = check(3, _.withSpillThreshold(1024L * 1024).withSpillDirectory(dir.toString))
      debug(s"${n} queries spilled")
      n > 0 shouldBe true
      Option(dir.toFile.list()).fold(0)(_.length) shouldBe 0
    finally
      FileSystem.deleteRecursively(IOPath.parse(dir.toString))
  }

end EngineConcurrentQueriesTest
