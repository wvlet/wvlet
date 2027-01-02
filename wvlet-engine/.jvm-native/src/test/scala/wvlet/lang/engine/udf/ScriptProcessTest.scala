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
package wvlet.lang.engine.udf

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.query.QueryMetric
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.compiler.udf.UdfPolicy
import wvlet.lang.engine.exec.QueryProgress
import wvlet.lang.engine.exec.CancelledQuery
import wvlet.lang.model.expr.UdfScript
import wvlet.uni.test.UniTest

import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.nio.file.Path

class ScriptProcessTest extends UniTest:
  /** A shell script with this body */
  private def scriptOf(body: String): Path =
    val script = Files.createTempDirectory("wvlet-script-process").resolve("f.sh")
    Files.write(script, s"#!/bin/sh\n${body}\n".getBytes(StandardCharsets.UTF_8))
    script.toFile.setExecutable(true)
    script

  /** Runs `f` with a process of a shell script with this body */
  private def withScript[A](body: String, policy: UdfPolicy = UdfPolicy.default)(
      f: ScriptProcess => A
  ): A =
    val script = scriptOf(body)
    val p      = ScriptProcess.start(ScriptProcess.Launch("f", script.toString, script), policy)
    try f(p)
    finally p.kill()

  test("should fail a script that writes two lines for the last row of its last batch") {
    withScript("while read l; do printf '1\\n2\\n'; done") { p =>
      val e = intercept[WvletLangException](p.call(IndexedSeq("[1]")))
      e.statusCode shouldBe StatusCode.UDF_ERROR
      e.getMessage shouldContain "wrote more lines than the rows it read"
    }
  }

  test("should give the lines of a script that answers all rows at once") {
    withScript("read a; read b; read c; printf '%s\\n%s\\n%s\\n' $a $b $c; read d; echo \"$d$d\"") {
      p =>
        p.call(IndexedSeq("1", "é", "3")) shouldBe IndexedSeq("1", "é", "3")
        val long = "x" * 20000
        p.call(IndexedSeq(long)) shouldBe IndexedSeq(long + long)
    }
  }

  test("should stop reading a script that writes on without end") {
    withScript(
      "read l; echo 1; sleep 0.5; exec yes 1",
      UdfPolicy.default.withMaxOutputBytes(1000)
    ) { p =>
      p.call(IndexedSeq("[1]")) shouldBe IndexedSeq("1")
      Thread.sleep(2000)
      p.waitingLines < 20000 shouldBe true
      intercept[WvletLangException](p.call(IndexedSeq("[1]"))).getMessage shouldContain
        "wrote more lines than the rows it read"
    }
  }

  test("should tell the exit code of a script that ended before its first batch") {
    withScript("exit 3") { p =>
      while p.isAlive do
        Thread.sleep(10)
      // Its output is read to the end by then
      Thread.sleep(200)
      val e = intercept[WvletLangException](p.call(IndexedSeq("[1]")))
      e.statusCode shouldBe StatusCode.UDF_ERROR
      e.getMessage shouldContain "exited with code 3"
    }
  }

  test("should limit the bytes that a script writes for one batch") {
    val policy = UdfPolicy.default.withMaxOutputBytes(1000)
    withScript(s"while read l; do echo ${"x" * 200}; done", policy) { p =>
      // Within the limit
      p.call(IndexedSeq("1", "2", "3", "4")).size shouldBe 4
      val e = intercept[WvletLangException](p.call((1 to 10).map(_.toString)))
      e.statusCode shouldBe StatusCode.UDF_ERROR
      e.getMessage shouldContain "wrote more than 1000 bytes for one batch"
    }
    withScript(s"while read l; do echo ${"x" * 2000}; done", policy) { p =>
      intercept[WvletLangException](p.call(IndexedSeq("1"))).getMessage shouldContain
        "wrote a line longer than 1000 bytes"
    }
  }

  // Waits for the process to end, which a kill does a moment later
  private def awaitEnd(pid: String): Unit =
    def isAlive: Boolean = ProcessBuilder("kill", "-0", pid).start().waitFor() == 0
    val deadline         = System.nanoTime() + 20000000000L
    while isAlive do
      if System.nanoTime() > deadline then
        fail(s"Process ${pid} still runs")
      Thread.sleep(20)

  test("should stop waiting for a script when the query is cancelled") {
    // Answers once, then never again
    withScript("read l; echo $l; read l; exec sleep 60") { p =>
      p.call(IndexedSeq("1"))
      val start = System.nanoTime()
      val e     = intercept[WvletLangException] {
        CancelledQuery.run { t =>
          // Progress is reported by a check that passes, so the call waits once before it stops
          t.progress = QueryProgress(
            new QueryProgressMonitor:
              override def reportProgress(metric: QueryMetric): Unit = t.cancel()
              override def close(): Unit                             = {}
            ,
            0
          )
          p.call(IndexedSeq("2"))
        }
      }
      e.statusCode shouldBe StatusCode.QUERY_CANCELLED
      // Not at the end of the script or at its time limit, which are 60 seconds
      System.nanoTime() - start < 30000000000L shouldBe true
    }
  }

  test("should stop an idle process to stay within the limit of processes") {
    val scripts = Seq.fill(2)(scriptOf("while read l; do echo $$; done"))
    val policy  = UdfPolicy
      .default
      .withEnabled(true)
      .withAllowedDirs(scripts.map(_.getParent.toString))
      .withMaxProcesses(1)
    val pool = ScriptProcessPool()
    UdfPolicy.resetProcessPolicyForTest(policy)
    try
      val pids = scripts
        .zipWithIndex
        .map { (s, i) =>
          pool.function(s"f${i}", UdfScript(s.toString, Nil), "long", Nil) match
            case f: UserScalarFunction =>
              f.eval(IndexedSeq.empty, 1).get(0).toString
            case other =>
              fail(s"Not a scalar function: ${other}")
        }
      pids.distinct.size shouldBe 2
      // Before the pool closes, which stops all
      awaitEnd(pids.head)
    finally
      pool.close()
      UdfPolicy.resetProcessPolicyForTest()
  }

end ScriptProcessTest
