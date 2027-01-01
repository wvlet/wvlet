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
package wvlet.lang.runner

import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler

/** The results of every statement, or the first error */
private[runner] def debugResults(
    compiler: Compiler,
    executor: QueryExecutor,
    statement: String
): Seq[QueryResult] =
  val unit   = CompilationUnit.fromWvletString(statement)
  val result = compiler.compileSingleUnit(unit)
  if result.hasFailures then
    throw result.failureException
  // A debug run evaluates `test` lines, as `wvlet run` does
  val all = executor.executeSingle(unit, result.context.withDebugRun(true)).flatten
  all.flatMap(_.getError).headOption.foreach(throw _)
  all

/** The rows of the last statement as TSV lines without the header, or the first error */
private[runner] def debugRows(
    compiler: Compiler,
    executor: QueryExecutor,
    statement: String
): Seq[String] = debugResults(compiler, executor, statement)
  .lastOption
  .map(_.toTSV.linesIterator.drop(1).filter(_.nonEmpty).toList)
  .getOrElse(Nil)
