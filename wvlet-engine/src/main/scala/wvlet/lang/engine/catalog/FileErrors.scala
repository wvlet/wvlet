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

package wvlet.lang.engine.catalog

import wvlet.lang.api.StatusCode
import wvlet.lang.engine.QueryErrors
import wvlet.uni.cloud.parquet.ParquetException
import wvlet.uni.json.JSONParseException

import java.io.IOException

/** Names the file in the errors of its readers, which only say what is wrong with its bytes */
private[engine] object FileErrors:

  /** What `body` reads of the file or table at `path` */
  def naming[A](path: String)(body: => A): A =
    try
      body
    catch
      // Its subclasses have errors of their own, and callers look for them
      case e: ParquetException if e.getClass == classOf[ParquetException] && !names(e, path) =>
        throw ParquetException(s"${e.getMessage} (in ${RemoteFiles.display(path)})", e)
      case e: JSONParseException =>
        throw unreadable(path, "is not valid JSON", e)

  /** What `body` reads of the text file at `path`, which may be gzipped */
  def namingText[A](path: String)(body: => A): A =
    try
      naming(path)(body)
    catch
      case e: IOException if !QueryErrors.isMissingFile(e) =>
        throw unreadable(
          path,
          if TextInput.isGzip(path) then
            "can't be unzipped"
          else
            "can't be read"
          ,
          e
        )

  /** The rows of the file or table at `path` */
  def namingRows[A](path: String, rows: => Iterator[A]): Iterator[A] =
    val it = naming(path)(rows)
    new Iterator[A]:
      def hasNext: Boolean = naming(path)(it.hasNext)
      def next(): A        = naming(path)(it.next())

  // The last part alone may be a word of any message, such as data
  private def names(e: Exception, path: String): Boolean = Option(e.getMessage).exists(
    _.contains(path)
  )

  private def unreadable(path: String, problem: String, e: Exception) = StatusCode
    .QUERY_EXECUTION_FAILURE
    .newException(s"${RemoteFiles.display(path)} ${problem}: ${e.getMessage}", e)

end FileErrors
