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
package wvlet.lang.server

import wvlet.lang.compiler.SharedAppendLogHandler
import wvlet.uni.log.FileLogHandlerConfig
import wvlet.uni.log.LogFormatter.BareFormatter
import wvlet.uni.log.LogLevel
import wvlet.uni.log.Logger

import java.nio.file.Files
import java.nio.file.Path

/** The log of a test, kept in a file */
object CapturedLog:
  /** Log lines of the server, the runner, and the compiler as `body` runs, at every level */
  def of(file: Path)(body: => Unit): String =
    val handler = SharedAppendLogHandler(
      FileLogHandlerConfig(file.toString).withFormatter(BareFormatter).noRotation
    )
    val loggers = Seq("server", "runner", "compiler", "engine").map(m => Logger(s"wvlet.lang.${m}"))
    val levels  = loggers.map(_.getLogLevel)
    loggers.foreach { l =>
      l.addHandler(handler)
      l.setLogLevel(LogLevel.TRACE)
    }
    try
      body
      Files.readString(file)
    finally
      loggers
        .zip(levels)
        .foreach { (l, level) =>
          l.clearHandlers
          l.setLogLevel(level)
        }
      handler.close()

end CapturedLog
