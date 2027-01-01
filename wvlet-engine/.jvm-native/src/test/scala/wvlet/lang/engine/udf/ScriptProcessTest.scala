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
import wvlet.lang.compiler.udf.UdfPolicy
import wvlet.uni.test.UniTest

import java.nio.charset.StandardCharsets
import java.nio.file.Files

class ScriptProcessTest extends UniTest:
  /** Runs `f` with a process of a shell script with this body */
  private def withScript[A](body: String, policy: UdfPolicy = UdfPolicy.default)(
      f: ScriptProcess => A
  ): A =
    val script = Files.createTempDirectory("wvlet-script-process").resolve("f.sh")
    Files.write(script, s"#!/bin/sh\n${body}\n".getBytes(StandardCharsets.UTF_8))
    script.toFile.setExecutable(true)
    val p = ScriptProcess.start(ScriptProcess.Launch("f", script.toString, script), policy)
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
    val script = Files.createTempDirectory("wvlet-script-process").resolve("crash.sh")
    Files.write(script, "#!/bin/sh\nexit 3\n".getBytes(StandardCharsets.UTF_8))
    script.toFile.setExecutable(true)
    val p = ScriptProcess.start(
      ScriptProcess.Launch("crash", script.toString, script),
      UdfPolicy.default
    )
    try
      while p.isAlive do
        Thread.sleep(10)
      // Its output is read to the end by then
      Thread.sleep(200)
      val e = intercept[WvletLangException](p.call(IndexedSeq("[1]")))
      e.statusCode shouldBe StatusCode.UDF_ERROR
      e.getMessage shouldContain "exited with code 3"
    finally
      p.kill()
  }

end ScriptProcessTest
