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
package wvlet.lang.jdbc

import wvlet.lang.BuildInfo
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.{ConnectorConfig, Profile}
import wvlet.lang.compiler.WvletHome
import wvlet.lang.embedded.QueryLanguage
import wvlet.lang.embedded.WvletEmbed
import wvlet.lang.embedded.WvletEmbedConfig
import wvlet.lang.runner.connector.WvletStatementClient

import java.net.URLDecoder
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.nio.file.Paths
import java.sql.Connection
import java.sql.Driver
import java.sql.DriverPropertyInfo
import java.sql.SQLException
import java.util.Properties
import java.util.logging.Logger
import scala.util.control.NonFatal

/**
  * The JDBC driver of Wvlet, registered as [[WvletDriver]]:
  *   - `jdbc:wvlet:<folder>` opens an engine in the application's process, the way `jdbc:duckdb:`
  *     does. Relative file paths in queries resolve against the folder (the current folder when it
  *     is empty)
  *   - `jdbc:wvlet://host[:port]` connects to a Wvlet server over its native query protocol
  *
  * Properties, given in the URL (`jdbc:wvlet:data?init=setup.wv`) or as connection properties:
  *   - `language`: `auto` (default; SQL or Wvlet, detected per text), `sql`, or `wvlet`
  *   - `init` (in-process only): a Wvlet file, relative to the folder, run when the connection
  *     opens, e.g. to define the models tools list
  *   - `stream_results` (in-process only): read rows from the running query as the result set is
  *     read
  *   - `history` (in-process only): `false` keeps the connection's queries out of the query history
  *   - `token` (server only): the server's bearer token or API key; `password` is read when it is
  *     unset, for tools that only ask for a user and a password
  *   - `profile`: a profile whose connectors queries can reach, from `~/.wvlet/profiles.json` for
  *     an in-process engine, or the server's profile of that name
  *   - `ssl` (server only): whether to connect with HTTPS (port 443 by default) or HTTP (port
  *     9090). HTTPS unless the server is on this machine
  *
  * @param findProfile
  *   looks up the profile of an in-process engine
  */
class WvletDriverImpl private[jdbc] (findProfile: String => Option[Profile]) extends Driver:
  def this() = this(name => Profile.getProfile(name))

  override def acceptsURL(url: String): Boolean =
    url != null && url.startsWith(WvletDriverImpl.Prefix)

  override def connect(url: String, info: Properties): Connection =
    if !acceptsURL(url) then
      // DriverManager asks every driver; null means the URL is another driver's
      null
    else
      val (folder, params)                      = WvletDriverImpl.parseUrl(url)
      def property(key: String): Option[String] = params
        .get(key)
        .orElse(Option(info).flatMap(i => Option(i.getProperty(key))))
        .filter(_.nonEmpty)
      val language = property("language")
        .map(l =>
          QueryLanguage
            .of(l)
            .getOrElse(throw SQLException(s"Unknown language: ${l}. Use auto, sql, or wvlet"))
        )
        .getOrElse(QueryLanguage.Auto)
      if folder.startsWith("//") then
        connectRemote(url, folder.stripPrefix("//"), property, language)
      else
        connectEmbedded(url, folder, property, language)

  private def connectRemote(
      url: String,
      authority: String,
      property: String => Option[String],
      language: QueryLanguage
  ): Connection =
    Seq("init", "stream_results", "history")
      .filter(property(_).isDefined)
      .foreach(p => throw SQLException(s"${p} applies only to jdbc:wvlet:<folder>", "08001"))
    val client = WvletStatementClient(
      serverUri(authority, property),
      token = property("token").orElse(property("password")),
      profile = property("profile"),
      source = Some("wvlet-jdbc")
    )
    WvletConnection(RemoteBackend(client), url, language)

  end connectRemote

  /** The URL of the server at `authority`, which is `host[:port]` */
  private[jdbc] def serverUri(authority: String, property: String => Option[String]): String =
    val sslSetting = property("ssl").map { v =>
      v.toBooleanOption
        .getOrElse(throw SQLException(s"Invalid ssl: ${v}. Use true or false", "08001"))
    }
    val hostPort = authority.stripSuffix("/")
    // The message names only the address: the URL may carry the token
    def invalid = SQLException(
      s"Invalid server address: ${hostPort}. Use jdbc:wvlet://host[:port]",
      "08001"
    )
    val uri =
      try
        java.net.URI(s"https://${hostPort}")
      catch
        case _: java.net.URISyntaxException =>
          throw invalid
    if uri.getHost == null || Option(uri.getRawPath).exists(_.nonEmpty) || uri.getUserInfo != null
    then
      throw invalid
    val ssl    = sslSetting.getOrElse(ConnectorConfig.serverUsesHttps(uri.getHost))
    val scheme =
      if ssl then
        "https"
      else
        "http"
    val port =
      if uri.getPort >= 0 then
        uri.getPort
      else if ssl then
        443
      else
        WvletDriverImpl.DefaultServerPort
    s"${scheme}://${uri.getHost}:${port}"

  end serverUri

  private def connectEmbedded(
      url: String,
      folder: String,
      property: String => Option[String],
      language: QueryLanguage
  ): Connection =
    val baseDir =
      if folder.isEmpty then
        "."
      else
        folder
    if !Files.isDirectory(Paths.get(baseDir)) then
      throw SQLException(s"Not a folder: ${baseDir}", "08001")
    val config = WvletEmbedConfig(baseDir)
      .withClient("jdbc")
      .withHistory(booleanOf("history", property).getOrElse(true))
    val engine =
      property("profile") match
        case Some(name) =>
          openWithProfile(config, name)
        case None =>
          WvletEmbed.open(config)
    try
      property("init").foreach { init =>
        val path = Paths.get(baseDir).resolve(init)
        if !Files.isRegularFile(path) then
          throw SQLException(s"The init file is not found: ${path}", "08001")
        try
          engine.query(Files.readString(path), QueryLanguage.Wvlet)
        catch
          case e: WvletLangException =>
            throw SQLException(
              s"The init file ${init} failed: ${e.getMessage}",
              "08001",
              WvletConnection.toSQLException(e)
            )
          case NonFatal(e) =>
            throw SQLException(s"The init file ${init} failed: ${e}", "08001", e)
      }
      val streamResults = booleanOf("stream_results", property).getOrElse(false)
      WvletConnection(EmbeddedBackend(engine), url, language, streamResults)
    catch
      case NonFatal(e) =>
        engine.close()
        throw e

  end connectEmbedded

  private def booleanOf(name: String, property: String => Option[String]): Option[Boolean] =
    property(name).map(v =>
      v.toBooleanOption
        .getOrElse(throw SQLException(s"Invalid ${name}: ${v}. Use true or false", "08001"))
    )

  private def openWithProfile(config: WvletEmbedConfig, name: String): WvletEmbed =
    try
      val profile = findProfile(name).getOrElse(
        throw SQLException(s"No profile '${name}' in ${WvletHome.pathOf("profiles.json")}", "08001")
      )
      WvletEmbed.open(config.withProfile(profile))
    catch
      case e: WvletLangException =>
        throw SQLException(
          s"Can't open profile '${name}': ${e.getMessage}",
          "08001",
          WvletConnection.toSQLException(e)
        )
      case e: SQLException =>
        throw e
      case NonFatal(e) =>
        // E.g. a syntax error in the profile file
        throw SQLException(s"Can't open profile '${name}': ${e}", "08001", e)

  override def getPropertyInfo(url: String, info: Properties): Array[DriverPropertyInfo] =
    val init = DriverPropertyInfo("init", null)
    init.description = "A Wvlet file run when the connection opens, relative to the folder"
    val language = DriverPropertyInfo("language", "auto")
    language.description = "The language of query text: auto, sql, or wvlet"
    language.choices = Array("auto", "sql", "wvlet")
    val stream = DriverPropertyInfo("stream_results", "false")
    stream.description =
      "Read rows from the running query as the result set is read, instead of after it ends"
    stream.choices = Array("true", "false")
    val history = DriverPropertyInfo("history", "true")
    history.description = "Whether to record queries in the query history of this computer's user"
    history.choices = Array("true", "false")
    val token = DriverPropertyInfo("token", null)
    token.description = "jdbc:wvlet://host only: the server's bearer token or API key"
    val profile = DriverPropertyInfo("profile", null)
    profile.description =
      "The profile to run queries with, from profiles.json in WVLET_HOME (default: ~/.wvlet), or the server's"
    val ssl = DriverPropertyInfo("ssl", null)
    ssl.description =
      "jdbc:wvlet://host only: connect with HTTPS. By default true, except for this machine"
    ssl.choices = Array("true", "false")
    Array(init, language, stream, history, token, profile, ssl)

  override def getMajorVersion: Int     = WvletDriverImpl.versionPart(0)
  override def getMinorVersion: Int     = WvletDriverImpl.versionPart(1)
  override def jdbcCompliant(): Boolean = false
  override def getParentLogger: Logger  = Logger.getLogger("wvlet.lang.jdbc")

end WvletDriverImpl

object WvletDriverImpl:
  val Prefix = "jdbc:wvlet:"

  /** The port of `jdbc:wvlet://host` without one and without HTTPS: the server's default */
  val DefaultServerPort = 9090

  /** The Wvlet version, e.g. `2026.12.1` */
  def version: String = BuildInfo.version

  private[jdbc] def versionPart(i: Int): Int = version
    .split("[.+-]")
    .lift(i)
    .flatMap(_.toIntOption)
    .getOrElse(0)

  /** The folder and the URL parameters of `jdbc:wvlet:<folder>?k=v&...` */
  private[jdbc] def parseUrl(url: String): (String, Map[String, String]) =
    val rest = url.stripPrefix(Prefix)
    rest.split("\\?", 2) match
      case Array(folder, query) =>
        val params =
          query
            .split("&")
            .filter(_.nonEmpty)
            .map { kv =>
              kv.split("=", 2) match
                case Array(k, v) =>
                  decode(k) -> decode(v)
                case Array(k) =>
                  decode(k) -> ""
            }
            .toMap
        (folder, params)
      case _ =>
        (rest, Map.empty)

  private def decode(s: String): String = URLDecoder.decode(s, StandardCharsets.UTF_8)

end WvletDriverImpl
