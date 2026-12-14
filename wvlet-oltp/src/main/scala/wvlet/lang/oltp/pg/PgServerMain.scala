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

import wvlet.lang.oltp.Isolation
import wvlet.lang.oltp.OltpConfig
import wvlet.lang.oltp.OltpStore
import wvlet.lang.oltp.StoreLock
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath

/**
  * Serves an OLTP store to PostgreSQL clients:
  *
  * {{{
  * PgServerMain --schema=tables.sql [--dir=store] [--host=127.0.0.1] [--port=5433]
  *              [--auth=trust|cleartext|md5 --user=name] [--iso=si|ssi]
  * }}}
  *
  * `--schema` names a file of `create table` and `create index` statements (see [[PgSchema]]).
  * Without `--dir` the store stays in memory. With cleartext or md5 auth, `--user` may log in with
  * the password in the `WVLET_PG_PASSWORD` environment variable. `--iso` picks the store's
  * isolation: snapshot isolation (the default) or serializable snapshot isolation. A store folder
  * is locked while the server runs, so a Wvlet process can't open it at the same time.
  */
object PgServerMain:
  case class Options(
      schema: Option[String] = None,
      dir: Option[String] = None,
      host: String = "127.0.0.1",
      port: Int = 5433,
      auth: String = "trust",
      user: Option[String] = None,
      isolation: Isolation = Isolation.SI
  )

  def parse(args: Seq[String]): Options =
    args.foldLeft(Options()) { (o, arg) =>
      arg.stripPrefix("--").split("=", 2) match
        case Array("schema", v) =>
          o.copy(schema = Some(v))
        case Array("dir", v) =>
          o.copy(dir = Some(v))
        case Array("host", v) =>
          o.copy(host = v)
        case Array("port", v) =>
          o.copy(port = v.toInt)
        case Array("auth", v) =>
          o.copy(auth = v)
        case Array("user", v) =>
          o.copy(user = Some(v))
        case Array("iso", v) =>
          o.copy(isolation = Isolation.valueOf(v.toUpperCase))
        case _ =>
          throw IllegalArgumentException(s"Unknown option: ${arg}")
    }

  /** The server config for `o`, given a lookup of environment variables */
  def config(o: Options, env: String => Option[String]): PgServerConfig =
    val schema = o
      .schema
      .getOrElse(throw IllegalArgumentException("--schema=<file of create table statements>"))
    val tables = PgSchema.parse(FileSystem.readString(IOPath.parse(schema)))
    def passwords: String => Option[String] =
      val user = o
        .user
        .getOrElse(throw IllegalArgumentException(s"--auth=${o.auth} needs --user=<name>"))
      val password = env("WVLET_PG_PASSWORD").getOrElse(
        throw IllegalArgumentException(s"--auth=${o.auth} needs WVLET_PG_PASSWORD")
      )
      u => Option.when(u == user)(password)
    val auth =
      o.auth match
        case "trust" =>
          PgAuth.Trust
        case "cleartext" =>
          PgAuth.Cleartext(passwords)
        case "md5" =>
          PgAuth.Md5(passwords)
        case other =>
          throw IllegalArgumentException(s"Unknown --auth=${other}: use trust, cleartext, or md5")
    PgServerConfig().withHost(o.host).withPort(o.port).withTables(tables).withAuth(auth)

  /**
    * Opens the store `o` names: in memory, or in its folder with the folder's [[StoreLock]] held
    * until the returned lock is released
    */
  def openStore(o: Options): (OltpStore, Option[StoreLock]) =
    val sc = OltpConfig().withIsolation(o.isolation)
    o.dir match
      case Some(d) =>
        val (store, lock) = StoreLock.openWith(d)(OltpStore.open(IOPath.parse(d), sc))
        (store, Some(lock))
      case None =>
        (OltpStore.inMemory(sc), None)

  def main(args: Array[String]): Unit =
    val o             = parse(args.toSeq)
    val conf          = config(o, sys.env.get)
    val (store, lock) = openStore(o)
    val server        = PgServer.start(store, conf)
    println(
      s"Serving ${conf.tables.map(_.name).mkString(", ")} on ${o.host}:${server.port} " +
        s"(${o.dir.fold("in memory")(d => s"store ${d}")}, auth ${o.auth}, ${o.isolation})"
    )
    // The acceptor is a daemon thread: keep the process alive until it is killed, and the lock
    // reachable, since a collected channel may close its file and drop the lock
    try Thread.sleep(Long.MaxValue)
    finally lock.foreach(_.release())

end PgServerMain
