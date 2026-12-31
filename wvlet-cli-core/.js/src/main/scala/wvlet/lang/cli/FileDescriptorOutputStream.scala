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

import wvlet.lang.runner.compat.Sleep

import java.io.IOException
import java.io.OutputStream
import scala.scalajs.js

/**
  * Writes to a file descriptor before it returns. `console.log` writes a pipe on macOS only when
  * the event loop runs, which a command that loops or exits doesn't let happen, and it reports no
  * error
  */
private[cli] class FileDescriptorOutputStream(fd: Int) extends OutputStream:
  private val fs = js.Dynamic.global.process.getBuiltinModule("node:fs")

  override def write(b: Int): Unit = write(Array(b.toByte), 0, 1)

  override def write(b: Array[Byte], off: Int, len: Int): Unit =
    val bytes = js.typedarray.Uint8Array(js.typedarray.byteArray2Int8Array(b).buffer, off, len)
    var start = 0
    while start < len do
      try
        start += fs.writeSync(fd, bytes, start, len - start).asInstanceOf[Int]
      catch
        case js.JavaScriptException(e) =>
          val error = e.asInstanceOf[js.Dynamic]
          // The reader of a non-blocking pipe is behind
          if error.code.asInstanceOf[js.UndefOr[String]].contains("EAGAIN") then
            Sleep.sleepMillis(5)
          else
            throw IOException(s"${error.message}")

end FileDescriptorOutputStream
