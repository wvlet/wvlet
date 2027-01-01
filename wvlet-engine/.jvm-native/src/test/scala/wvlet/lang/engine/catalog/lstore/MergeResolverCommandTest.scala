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
package wvlet.lang.engine.catalog.lstore

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.uni.test.UniTest

/** The limits of the command that a merge resolver runs */
class MergeResolverCommandTest extends UniTest:
  private def statusOf(command: String, timeoutMillis: Long): StatusCode =
    intercept[WvletLangException](MergeResolver.runCommand(command, Nil, timeoutMillis)).statusCode

  test("should return the lines of a command that ends") {
    MergeResolver.runCommand("cat", Seq("a", "b"), 60000) shouldBe Seq("a", "b")
  }

  test("should return what a child writes after the command ended") {
    MergeResolver.runCommand("(sleep 1; echo late) & echo x", Nil, 60000) shouldBe Seq("x", "late")
  }

  test("should return long lines and empty ones, but none at the end") {
    val long  = "é" * 100001
    val lines = Seq(long, "", s"${long}x", "b")
    MergeResolver.runCommand("cat", lines ++ Seq("", ""), 60000) shouldBe lines
  }

  test("should fail when a command runs over its time") {
    statusOf("sleep 30", 200) shouldBe StatusCode.OPERATION_TIMED_OUT
  }

  test("should not wait for a child that keeps the output open") {
    statusOf("sleep 30 & echo x", 200) shouldBe StatusCode.OPERATION_TIMED_OUT
  }

  test("should stop a command that runs over its time") {
    val pid = java.nio.file.Files.createTempFile("resolver", ".pid")
    try
      statusOf(s"exec sh -c 'echo $$$$ > ${pid}; exec sleep 30'", 1000) shouldBe
        StatusCode.OPERATION_TIMED_OUT
      val alive = s"kill -0 $$(cat ${pid}) 2>/dev/null && echo alive || echo gone"
      MergeResolver.runCommand(alive, Nil, 60000) shouldBe Seq("gone")
    finally
      java.nio.file.Files.delete(pid)
  }

  test("should fail with the exit code and the error output of a command") {
    val e = intercept[WvletLangException](
      MergeResolver.runCommand("echo why >&2; exit 7", Nil, 60000)
    )
    e.getMessage shouldContain "exited with 7"
    e.getMessage shouldContain "why"
  }

  test("should return the output of a command that writes many errors") {
    val errors = "head -c 1000000 /dev/zero | tr '\\0' e >&2"
    MergeResolver.runCommand(s"${errors}; echo x", Nil, 60000) shouldBe Seq("x")
  }

  test("should fail when a command writes without end") {
    statusOf("yes", 60000) shouldBe StatusCode.INVALID_ARGUMENT
  }

end MergeResolverCommandTest
