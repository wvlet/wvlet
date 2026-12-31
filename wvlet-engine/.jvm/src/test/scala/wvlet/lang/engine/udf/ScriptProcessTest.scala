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
