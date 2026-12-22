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
import wvlet.lang.compiler.QueryCancel
import wvlet.lang.engine.exec.MemoryContext
import wvlet.lang.engine.plan.ColumnNotFound
import wvlet.uni.cloud.parquet.ParquetException

import scala.util.control.NonFatal

/** The errors users see for what fails inside the engine */
object QueryErrors:
  // By name, since Scala.js has neither of the JDK's
  private val fileNotFoundNames = Set("NoSuchFileException", "FileNotFoundException")

  /**
    * The error of a query that failed with `e`: a [[WvletLangException]] with a status code and `e`
    * as its cause, except for fatal errors and [[ColumnNotFound]], which callers handle
    */
  private[engine] def of(memory: MemoryContext, e: Throwable): Throwable =
    e match
      case _: WvletLangException | _: ColumnNotFound =>
        e
      case e: OutOfMemoryError =>
        MemoryContext.outOfHeap(memory, e)
      case _: StackOverflowError =>
        StatusCode
          .EXPRESSION_DEPTH_LIMIT_EXCEEDED
          .newException(
            "Max expression depth limit exceeded: the query is nested too deeply to plan or run"
          )
      case e: ArithmeticException =>
        NumberOutOfRange(e)
      case _: InterruptedException =>
        QueryCancel.cancelled()
      case e if fileNotFoundNames.contains(e.getClass.getSimpleName) =>
        StatusCode.FILE_NOT_FOUND.newException(s"No such file: ${e.getMessage}", e)
      case _: ParquetException | _: java.io.IOException =>
        StatusCode.QUERY_EXECUTION_FAILURE.newException(s"Could not read data: ${e.getMessage}", e)
      case NonFatal(_) =>
        StatusCode
          .INTERNAL_ERROR
          .newException(
            s"The wvlet engine failed unexpectedly (${e.getClass.getSimpleName}: ${e
                .getMessage}). " +
              "This is a bug: please report it with the query at https://github.com/wvlet/wvlet/issues",
            e
          )
      case _ =>
        e

end QueryErrors
