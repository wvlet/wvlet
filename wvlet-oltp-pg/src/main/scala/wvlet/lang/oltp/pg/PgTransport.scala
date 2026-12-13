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
package wvlet.lang.oltp.pg

/** A connected client socket: blocking reads and buffered writes */
trait PgSocket extends AutoCloseable:
  /** Reads up to `len` bytes into `buf` at `off`; returns -1 at the end of the stream */
  def read(buf: Array[Byte], off: Int, len: Int): Int
  def write(buf: Array[Byte], off: Int, len: Int): Unit
  def flush(): Unit

/** A listening TCP socket */
trait PgListener extends AutoCloseable:
  /** The bound port, which differs from the requested one when that was 0 */
  def port: Int

  /** Waits for the next connection; throws once the listener is closed */
  def accept(): PgSocket

object PgListener:
  /** Listens on `host`:`port`; port 0 picks a free one */
  def bind(host: String, port: Int): PgListener = PgTransportCompat.bind(host, port)
