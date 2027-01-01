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
package wvlet.lang.compiler.analyzer

import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.WorkEnv
import wvlet.uni.test.UniTest

class LongChainTest extends UniTest:

  // With a stack that holds the chain. On a small one, the compiler stops before the work begins
  private def compile(text: String): Unit =
    val compiler = Compiler(CompilerOptions(workEnv = WorkEnv(".")))
    val thread   = Thread(
      null,
      () => compiler.compileSingleUnit(CompilationUnit.fromWvletString(text)),
      "long-chain",
      1L << 30
    )
    thread.setDaemon(true)
    thread.start()
    thread.join(20000)
    thread.isAlive shouldBe false

  test("should take time in proportion to the length of a chain of names or calls") {
    compile(s"from t select a${".b" * 10000}")
    compile(s"from t select a${".no_such_fn(1)" * 10000}")
  }

end LongChainTest
