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
package wvlet.lang.embedded

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.udf.UserFunction
import wvlet.uni.test.UniTest

import java.util.concurrent.CompletableFuture
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit

class WvletEmbedCancelTest extends UniTest:
  // Runs for minutes unless cancelled. `started` tells when it runs
  private val slow =
    """from tpch.sf1.lineitem as a
      |where started(a.l_orderkey)
      |join tpch.sf1.lineitem as b on a.l_orderkey < b.l_partkey and a.l_comment < b.l_comment
      |agg _.count as c""".stripMargin

  private def openEngine(): (WvletEmbed, CountDownLatch) =
    val engine  = WvletEmbed.open()
    val started = CountDownLatch(1)
    engine.registerFunction(
      UserFunction.scalarRows("started", Seq("x" -> "long"), "boolean", deterministic = false) {
        _ =>
          started.countDown()
          true
      }
    )
    (engine, started)

  test("should stop a running query on cancel, and keep the engine usable") {
    val (engine, started) = openEngine()
    try
      val call = CompletableFuture.supplyAsync { () =>
        val error =
          try
            engine.query(slow)
            None
          catch
            case e: WvletLangException =>
              Some(e)
        (error, Thread.currentThread().isInterrupted)
      }
      started.await(60, TimeUnit.SECONDS) shouldBe true
      engine.cancel()
      val (error, interrupted) = call.get(60, TimeUnit.SECONDS)
      error.map(_.statusCode) shouldBe Some(StatusCode.QUERY_CANCELLED)
      interrupted shouldBe false
      engine.query("select 1 as x").rows.map(_.map(_.toString)) shouldBe Seq(Seq("1"))
    finally
      engine.close()
  }

  test("should do nothing on cancel when no query runs") {
    val engine = WvletEmbed.open()
    try
      engine.cancel()
      engine.query("select 1 as x").rows.map(_.map(_.toString)) shouldBe Seq(Seq("1"))
      Thread.currentThread().isInterrupted shouldBe false
    finally
      engine.close()
  }

  test("should cancel a running query on close") {
    val (engine, started) = openEngine()
    val call              = CompletableFuture.runAsync(() => engine.query(slow))
    started.await(60, TimeUnit.SECONDS) shouldBe true
    engine.close()
    val e = intercept[java.util.concurrent.ExecutionException](call.get(60, TimeUnit.SECONDS))
    e.getCause match
      case w: WvletLangException =>
        w.statusCode shouldBe StatusCode.QUERY_CANCELLED
      case other =>
        fail(s"Expected QUERY_CANCELLED, but got ${other}")
  }

end WvletEmbedCancelTest
