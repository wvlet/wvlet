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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.*
import wvlet.lang.compiler.planner.ExecutionPlanner
import wvlet.lang.engine.exec.MemoryPool
import wvlet.lang.engine.exec.QueryToken
import wvlet.lang.engine.exec.TaskRunner
import wvlet.lang.model.plan.*
import wvlet.uni.test.UniTest

import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean

class EngineCancelTest extends UniTest:
  private val compiler = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))

  private def execute(engine: WvletEngine, q: String): EngineResult =
    val unit           = CompilationUnit.fromWvletString(q)
    val r              = compiler.compileSingleUnit(unit)
    given ctx: Context = r.context
    engine.execute(queryOf(ExecutionPlanner.plan(unit, ctx)).getOrElse(fail("No query")))

  private def queryOf(e: ExecutionPlan): Option[Relation] =
    e match
      case ExecuteQuery(q: Relation) =>
        Some(q)
      case ExecuteTasks(ts) =>
        ts.iterator.flatMap(queryOf).nextOption()
      case _ =>
        None

  /** Run q on a thread, interrupt it after delayMs, and return its error and the wait in ms */
  private def interrupted(
      q: String,
      delayMs: Long,
      engine: WvletEngine = WvletEngine()
  ): (Option[Throwable], Boolean, Long) =
    var error: Option[Throwable] = None
    var flag                     = false
    val t                        =
      new Thread:
        override def run(): Unit =
          try
            execute(engine, q)
          catch
            case e: Throwable =>
              error = Some(e)
              flag = Thread.currentThread().isInterrupted
    t.setDaemon(true)
    t.start()
    t.join(delayMs)
    val start = System.nanoTime()
    t.interrupt()
    t.join(30000)
    t.isAlive shouldBe false
    (error, flag, (System.nanoTime() - start) / 1000000)

  // Each runs for many seconds; the limit is generous for loaded CI machines
  private val queries = Seq(
    "cross join" ->
      "from tpch.sf1.lineitem as a join tpch.sf1.lineitem as b on a.l_orderkey < b.l_partkey and a.l_comment < b.l_comment agg _.count as c",
    "caller aggregation" -> "from tpch.sf10.lineitem agg count(distinct l_comment) as c",
    "hash join"          ->
      "from tpch.sf10.lineitem as a join tpch.sf10.lineitem as b on a.l_orderkey = b.l_orderkey agg _.count as c",
    "subquery" ->
      "from tpch.sf10.orders where o_totalprice > (from tpch.sf10.lineitem group by l_orderkey agg l_extendedprice.sum as s agg s.max as m) agg _.count as c",
    "sort"   -> "from tpch.sf1.lineitem select l_comment order by l_comment",
    "result" -> "from tpch.sf10.lineitem select l_comment"
  )

  for
    (name, q) <- queries
    delay     <- Seq(200L, 600L)
  do
    test(s"should stop an interrupted ${name} after ${delay} ms") {
      val (error, flag, waited) = interrupted(q, delay)
      error match
        case Some(e: WvletLangException) =>
          e.statusCode shouldBe StatusCode.QUERY_CANCELLED
        case other =>
          fail(s"Expected QUERY_CANCELLED, but got ${other}")
      flag shouldBe true
      debug(s"${name}: ${waited} ms")
      (waited < 5000) shouldBe true
    }

  test("should stop a query at its timeout") {
    val start = System.nanoTime()
    val e     = intercept[WvletLangException] {
      QueryCancel.withTimeout(Some(300))(execute(WvletEngine(), queries.head._2))
    }
    e.statusCode shouldBe StatusCode.OPERATION_TIMED_OUT
    e.getMessage shouldContain "timeout of 300ms"
    ((System.nanoTime() - start) / 1000000 < 5300) shouldBe true
    // The next query isn't stopped by the timeout's interrupt
    Thread.currentThread().isInterrupted shouldBe false
    execute(WvletEngine(), "from tpch.tiny.orders agg _.count as c").rows.next().head shouldBe
      15000L
  }

  test("should run the next query on the same engine after a cancel") {
    val pool   = MemoryPool()
    val engine = WvletEngine().withMemoryPool(pool)
    interrupted(queries.head._2, 300, engine)._1 match
      case Some(e: WvletLangException) =>
        e.statusCode shouldBe StatusCode.QUERY_CANCELLED
      case other =>
        fail(s"Expected QUERY_CANCELLED, but got ${other}")
    pool.reservedBytes shouldBe 0L
    // The table of the canceled query, so that this one may reuse what that one has opened
    val count = "from tpch.sf1.lineitem agg _.count as c, l_orderkey.sum as s"
    execute(engine, count).rows.toSeq shouldBe execute(WvletEngine(), count).rows.toSeq
  }

  private def onThread(body: => Unit): Thread =
    val t =
      new Thread:
        override def run(): Unit = body
    t.setDaemon(true)
    t.start()
    t

  test("should report a cancel that the query's code caught") {
    var result = ""
    val t      = onThread {
      try
        QueryToken.asQuery { _ =>
          try
            while true do
              QueryToken.check()
          catch
            case scala.util.control.NonFatal(_) =>
        }
        result = "finished"
      catch
        case e: WvletLangException =>
          result = s"${e.statusCode} ${Thread.currentThread().isInterrupted}"
    }
    Thread.sleep(50)
    t.interrupt()
    t.join(5000)
    result shouldBe "QUERY_CANCELLED true"
  }

  test("should wait for running tasks while closing, and report the interrupt after") {
    var result   = ""
    val finished = AtomicBoolean(false)
    val closing  = CountDownLatch(1)
    val t        = onThread {
      try
        QueryToken.asQuery { token =>
          val h = TaskRunner
            .default
            .submit { () =>
              Thread.sleep(400)
              finished.set(true)
            }
          QueryToken.closing(token) {
            closing.countDown()
            h.get()
          }
        }
      catch
        case e: WvletLangException =>
          result = s"${e.statusCode} ${finished.get()}"
    }
    closing.await(10, TimeUnit.SECONDS)
    Thread.sleep(50)
    t.interrupt()
    t.join(10000)
    result shouldBe "QUERY_CANCELLED true"
  }

  test("should stop the tasks of a failed query") {
    val runner  = TaskRunner.default
    val stopped = CountDownLatch(1)
    val running = CountDownLatch(1)
    intercept[IllegalStateException] {
      QueryToken.asQuery { _ =>
        runner.submit { () =>
          running.countDown()
          try
            while true do
              QueryToken.check()
          catch
            case e: WvletLangException =>
              stopped.countDown()
        }
        running.await(10, TimeUnit.SECONDS)
        throw IllegalStateException("failed")
      }
    }
    stopped.await(5, TimeUnit.SECONDS) shouldBe true
  }

  test("should keep a query running after a nested query failed") {
    QueryToken.asQuery { _ =>
      intercept[IllegalStateException] {
        QueryToken.asQuery(_ => throw IllegalStateException("inner"))
      }
      QueryToken.check()
      1
    } shouldBe 1
  }

end EngineCancelTest
