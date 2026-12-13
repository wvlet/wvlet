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

import java.io.BufferedInputStream
import java.io.BufferedOutputStream
import java.net.InetAddress
import java.net.InetSocketAddress
import java.net.ServerSocket
import java.net.Socket

/**
  * java.net sockets, which the JVM and Scala Native's javalib both provide. uni has no public TCP
  * listener yet; its socket classes are internal to its HTTP server.
  */
private[pg] object PgTransportCompat:
  def bind(host: String, port: Int): PgListener =
    val server = ServerSocket()
    server.setReuseAddress(true)
    server.bind(InetSocketAddress(InetAddress.getByName(host), port), 128)
    JavaNetListener(server)

private class JavaNetListener(server: ServerSocket) extends PgListener:
  override def port: Int = server.getLocalPort

  override def accept(): PgSocket =
    val s = server.accept()
    s.setTcpNoDelay(true)
    JavaNetSocket(s)

  override def close(): Unit = server.close()

private class JavaNetSocket(socket: Socket) extends PgSocket:
  private val in  = BufferedInputStream(socket.getInputStream, 16 * 1024)
  private val out = BufferedOutputStream(socket.getOutputStream, 16 * 1024)

  override def read(buf: Array[Byte], off: Int, len: Int): Int   = in.read(buf, off, len)
  override def write(buf: Array[Byte], off: Int, len: Int): Unit =
    // Scala Native's socket stream fails on an empty write
    if len > 0 then
      out.write(buf, off, len)

  override def flush(): Unit = out.flush()
  override def close(): Unit = socket.close()
