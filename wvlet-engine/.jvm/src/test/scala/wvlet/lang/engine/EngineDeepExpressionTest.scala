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
import wvlet.uni.test.UniTest

/**
  * A deep expression compiles and runs within a 1 MB thread stack, the JVM's default on Linux, so a
  * recursion that grows its frames shows up here rather than as a flaky overflow elsewhere
  */
class EngineDeepExpressionTest extends UniTest:
  private def onStack[A](stackBytes: Long)(body: => A): Either[Throwable, A] =
    var result: Either[Throwable, A] = Left(IllegalStateException("not run"))
    val t                            = Thread(
      null,
      () =>
        result =
          try
            Right(body)
          catch
            case e: Throwable =>
              Left(e)
      ,
      "deep-expression",
      stackBytes
    )
    t.start()
    t.join()
    result

  private def compile(sql: String): (wvlet.lang.model.plan.Relation, Context) =
    val compiler = Compiler(
      CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv("."), dbType = DBType.Wvlet)
    )
    val unit = CompilationUnit.fromSqlString(sql)
    val r    = compiler.compileSingleUnit(unit)
    r.failureReport.headOption.foreach((_, e) => throw e)
    (EngineTPCHBench.queryOf(unit).get, r.context)

  private def sum(n: Int): String = s"select ${(1 to n).mkString(" + ")} as x"

  test("should run a sum of 800 terms on a 1 MB stack") {
    val n = 800
    onStack(1L << 20) {
      val (rel, ctx) = compile(sum(n))
      WvletEngine().execute(rel)(using ctx)
    } match
      case Right(r) =>
        r.rows.toList.map(_.head.toString) shouldBe List(s"${n.toLong * (n + 1) / 2}")
      case Left(e) =>
        fail(s"${e.getClass.getSimpleName}: ${e.getMessage}")
  }

  test("should fail planning past the stack with a depth error, not a StackOverflowError") {
    val Right((rel, ctx)) = onStack(64L << 20)(compile(sum(900))): @unchecked
    onStack(128L << 10)(WvletEngine().execute(rel)(using ctx)) match
      case Left(e: WvletLangException) =>
        e.statusCode shouldBe StatusCode.EXPRESSION_DEPTH_LIMIT_EXCEEDED
        e.getMessage shouldContain "Max expression depth limit exceeded"
      case other =>
        fail(s"Expected a depth error, but got ${other}")
  }

end EngineDeepExpressionTest
