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
package wvlet.lang.compiler.lsp

import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.CompileResult
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.parser.ParserPhase
import wvlet.lang.model.plan.LogicalPlan

import scala.util.DynamicVariable

/**
  * The errors that editor support drops, since half-written text has them all the time. A bug among
  * them only shows as a missing candidate, so tests observe them here
  */
private[lsp] object IgnoredErrors:
  private val observer = DynamicVariable[Throwable => Unit](_ => ())

  def ignore(e: Throwable): Unit = observer.value(e)

  /** The statements of the unit that parse */
  def parse(unit: CompilationUnit): LogicalPlan =
    val parsed = ParserPhase.parseIntact(unit)
    parsed.errors.foreach(ignore)
    parsed.plan

  /** Types the unit as far as possible */
  def compile(compiler: Compiler, unit: CompilationUnit): CompileResult =
    try
      val result = compiler.compileSingleUnit(unit)
      result.failureReport.values.foreach(ignore)
      result
    finally
      unit.syntaxErrors.foreach(ignore)

  def observe[A](onError: Throwable => Unit)(body: => A): A = observer.withValue(onError)(body)

end IgnoredErrors
