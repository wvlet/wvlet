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

import wvlet.lang.oltp.OltpStore
import wvlet.uni.log.LogSupport

import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import scala.jdk.CollectionConverters.*

/** How clients log in */
enum PgAuth:
  /** No password */
  case Trust

  /** A clear-text password, checked against `passwords(user)` */
  case Cleartext(passwords: String => Option[String])

  /** PostgreSQL's salted md5 exchange, checked against `passwords(user)` */
  case Md5(passwords: String => Option[String])

/**
  * Settings of a [[PgServer]].
  *
  * @param host
  *   the address to listen on; the default accepts local connections only
  * @param port
  *   the port; 0 picks a free one
  * @param tables
  *   the tables clients can read and write
  * @param maxConnections
  *   connections beyond this are refused with SQLSTATE 53300
  * @param maxMessageBytes
  *   the largest message a client may send
  * @param serverVersion
  *   the version reported to clients, which drivers parse for feature checks
  */
case class PgServerConfig(
    host: String = "127.0.0.1",
    port: Int = 5433,
    tables: Seq[PgTable] = Nil,
    auth: PgAuth = PgAuth.Trust,
    maxConnections: Int = 256,
    maxMessageBytes: Int = 64 << 20,
    serverVersion: String = "16.0"
):
  def withHost(h: String): PgServerConfig          = copy(host = h)
  def withPort(p: Int): PgServerConfig             = copy(port = p)
  def withTables(t: Seq[PgTable]): PgServerConfig  = copy(tables = t)
  def withAuth(a: PgAuth): PgServerConfig          = copy(auth = a)
  def withMaxConnections(n: Int): PgServerConfig   = copy(maxConnections = n)
  def withMaxMessageBytes(n: Int): PgServerConfig  = copy(maxMessageBytes = n)
  def withServerVersion(v: String): PgServerConfig = copy(serverVersion = v)

/**
  * A PostgreSQL wire protocol (3.0) front end of an [[OltpStore]]: each connection is a session on
  * its own thread, and its transactions are OLTP transactions. Closing the server closes its
  * sessions but not the store.
  */
class PgServer private (store: OltpStore, val config: PgServerConfig)
    extends AutoCloseable
    with LogSupport:
  private val catalog   = PgCatalog(config.tables)
  private val listener  = PgListener.bind(config.host, config.port)
  private val sessions  = ConcurrentHashMap.newKeySet[PgSession]()
  private val closed    = AtomicBoolean(false)
  private val processId = AtomicInteger(0)
  private val acceptor  = Thread(() => acceptLoop(), s"pg-accept-${listener.port}")

  /** The port clients connect to */
  def port: Int = listener.port

  private def acceptLoop(): Unit =
    while !closed.get() do
      try
        val socket = listener.accept()
        val id     = processId.incrementAndGet()
        val s      = PgSession(socket, store, catalog, config, id)
        val admit  = sessions.size < config.maxConnections
        if admit then
          sessions.add(s)
          // close() may have run between accept() and add()
          if closed.get() then
            s.close()
        val t = Thread(
          () =>
            if admit then
              try s.run()
              finally sessions.remove(s)
            else
              s.refuse(
                PgError(SqlState.TooManyConnections, "sorry, too many clients already", "FATAL")
              )
          ,
          s"pg-session-${id}"
        )
        t.setDaemon(true)
        t.start()
      catch
        case e: Exception if closed.get() =>
          ()
        case e: Exception =>
          warn(s"Failed to accept a connection: ${e.getMessage}")

  override def close(): Unit =
    if closed.compareAndSet(false, true) then
      listener.close()
      sessions.asScala.foreach(_.close())
      acceptor.join()

end PgServer

object PgServer:
  /** Listens for clients of `store` until closed */
  def start(store: OltpStore, config: PgServerConfig): PgServer =
    val s = PgServer(store, config)
    s.acceptor.setDaemon(true)
    s.acceptor.start()
    s
