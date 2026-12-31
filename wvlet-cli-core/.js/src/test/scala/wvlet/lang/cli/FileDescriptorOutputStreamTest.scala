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
package wvlet.lang.cli

import wvlet.uni.io.IO
import wvlet.uni.test.UniTest

import java.io.PrintStream
import scala.scalajs.js

class FileDescriptorOutputStreamTest extends UniTest:
  private val fs   = js.Dynamic.global.process.getBuiltinModule("node:fs")
  private val file = s"${IO.createTempDirectory(prefix = "fd-output").path}/out.txt"

  private def withOutput[A](flags: String)(body: PrintStream => A): A =
    val fd = fs.openSync(file, flags).asInstanceOf[Int]
    try body(PrintStream(FileDescriptorOutputStream(fd), true, "UTF-8"))
    finally fs.closeSync(fd)

  test("write all text at once, and report errors") {
    val line = "日本語 text " * 10000
    withOutput("w") { out =>
      out.println(line)
      out.print("end")
      out.checkError() shouldBe false
      // Written although the event loop didn't run
      fs.readFileSync(file, "utf8").asInstanceOf[String] shouldBe s"${line}\nend"
    }
    withOutput("r") { out =>
      out.println(line)
      out.checkError() shouldBe true
    }
  }

end FileDescriptorOutputStreamTest
