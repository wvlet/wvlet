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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.UrlRedaction
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.WvletHome
import wvlet.lang.server.job.ConfigReader
import wvlet.lang.server.auth.ApiTokens
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.json.JSON.JSONArray
import wvlet.uni.json.JSON.JSONBoolean
import wvlet.uni.json.JSON.JSONValue
import wvlet.uni.log.LogSupport

import java.io.IOException
import java.nio.file.Files
import java.nio.file.LinkOption
import java.nio.file.NoSuchFileException
import java.nio.file.Path
import java.nio.file.attribute.BasicFileAttributes

/**
  * The files of `wvlet server`, each with a fixed name in the `server` folder of [[WvletHome]]. The
  * work folder may be a project that someone else wrote, so the server takes no settings from it.
  *
  * A file that is there but can't be read stops the server. A missing one is only a file that the
  * operator never made when the whole folder is missing, or when `server.jsonc` says so: see
  * [[WvletServerConfig.checkAuthentication]].
  */
class ServerFiles(folder: String) extends LogSupport:
  import ServerFiles.*

  private val settingsPath = pathOf(Settings)
  private val reader       = ConfigReader(s"server settings file ${settingsPath}")

  /** The configuration of a server with these files and these options */
  def load(options: WvletServerOptions): WvletServerConfig =
    if !isThere(folder) then
      options.over(WvletServerConfig())
    else
      if !Files.isDirectory(Path.of(folder)) then
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"The server's settings folder ${folder} is not a folder")
      val files = WvletServerConfig(
        settingsFolder = Some(folder),
        apiKeys = find(ApiKeys),
        accessPolicy = find(AccessPolicy),
        queues = find(Queues),
        machines = find(Machines),
        locations = find(Locations),
        // `create database` makes the file
        databases = Some(pathOf(Databases)).filter(p =>
          isThere(p) || isThere(pathOf(AccessPolicy))
        ),
        clusterWorkerLauncher = find(Workers)
      )
      info(s"Server settings: ${folder}")
      options.over(
        read().foldLeft(files) { case (c, (setting, value)) =>
          setting.set(c, SettingValue(value, setting.key, reader))
        }
      )

  private def pathOf(name: String): String = s"${folder}/${name}"

  private def find(name: String): Option[String] = Some(pathOf(name)).filter(isThere)

  private def read(): Seq[(Setting, JSONValue)] =
    if !isThere(settingsPath) then
      Nil
    else
      val text =
        try
          FileSystem.readString(IOPath.parse(settingsPath))
        catch
          case e: IOException =>
            reader.fail(s"can't read it (${e})")
      val fields = reader.parse(text, settings.map(_.key).toSet ++ elsewhere.keySet)
      elsewhere
        .find((key, _) => fields.contains(key))
        .foreach((key, hint) => reader.fail(s"${key} can't be in it. ${hint}"))
      settings.flatMap(s => fields.get(s.key).map(s -> _))

end ServerFiles

object ServerFiles:
  val Settings: String     = "server.jsonc"
  val ApiKeys: String      = "api-keys.json"
  val AccessPolicy: String = "access.json"
  val Queues: String       = "queues.jsonc"
  val Machines: String     = "machines.jsonc"
  val Workers: String      = "workers.jsonc"
  val Locations: String    = "locations.jsonc"
  val Databases: String    = "databases.json"

  /** The files of this user */
  def ofUser(): ServerFiles = of(WvletHome.path, WvletHome.isSet)

  /**
    * The files in the base folder `home`. A `chosen` folder that is missing fails, and so does a
    * link to nowhere: the disk with the files may be missing
    */
  private[server] def of(home: String, chosen: Boolean): ServerFiles =
    if (chosen || isThere(home)) && !Files.isDirectory(Path.of(home)) then
      throw StatusCode
        .FILE_NOT_FOUND
        .newException(
          s"The folder of your Wvlet files, ${home}, doesn't exist. Create it, or correct " +
            WvletHome.EnvName
        )
    ServerFiles(s"${home}/server")

  /**
    * Whether there is a file, folder, or link at the path. It fails when that can't be known, such
    * as in a folder of another user: taking the file for missing could open the server
    */
  private def isThere(path: String): Boolean =
    try
      Files.readAttributes(Path.of(path), classOf[BasicFileAttributes], LinkOption.NOFOLLOW_LINKS)
      true
    catch
      case _: NoSuchFileException =>
        false
      case e: IOException =>
        throw StatusCode.INVALID_ARGUMENT.newException(s"Can't look up the server's file: ${e}")

  /** What goes to another place than `server.jsonc` */
  private val elsewhere: Map[String, String] = Map(
    "authToken"             -> "It is a secret: set the environment variable WVLET_SERVER_TOKEN",
    "apiKeys"               -> s"The server reads ${ApiKeys} beside it",
    "accessPolicy"          -> s"The server reads ${AccessPolicy} beside it",
    "queues"                -> s"The server reads ${Queues} beside it",
    "machines"              -> s"The server reads ${Machines} beside it",
    "clusterWorkerLauncher" -> s"The server reads ${Workers} beside it",
    "locations"             -> s"The server reads ${Locations} beside it",
    "databases"             -> s"The server reads ${Databases} beside it"
  )

  /** A setting of `server.jsonc`. `set` checks the value, and puts it in the configuration */
  private[server] case class Setting(
      key: String,
      set: (WvletServerConfig, SettingValue) => WvletServerConfig
  )

  /** Reads the value of the setting `key` */
  private[server] class SettingValue(json: JSONValue, key: String, reader: ConfigReader):
    def text: String = checked(reader.textOf(json, key))

    def texts: Seq[String] =
      json match
        case JSONArray(vs) if vs.isEmpty =>
          Nil
        case _ =>
          reader.textsOf(json, key).map(checked)

    def int(max: Int): Int = reader.int(Some(json), key, max)

    def flag: Boolean =
      json match
        case JSONBoolean(b) =>
          b
        case _ =>
          reader.fail(s"${key} must be true or false")

    /** A text that `parse` accepts */
    def parsedBy(parse: String => Any): String =
      val s = text
      try
        parse(s)
      catch
        case e: WvletLangException =>
          reader.fail(s"${key}: ${e.getMessage}")
      s

    /** An absolute path. Servers with several work folders may share the file */
    def path: String =
      val s = text
      if !IOPath.parse(s).isAbsolute then
        reader.fail(s"${key} must be an absolute path, but is '${s}'")
      s

    /** Whether it is `none`, its only value */
    def none: Boolean =
      if text != "none" then
        reader.fail(s"${key} can only be \"none\"")
      true

    private def checked(s: String): String =
      if s.contains("${") then
        reader.fail(s"${key} has a variable, but the file can't read variables. Write its value")
      if UrlRedaction.redact(s) != s then
        reader.fail(
          s"${key} has a URL with a user name or parameters, which may hold a secret. Remove them"
        )
      s

  end SettingValue

  private val MaxPort = 65535

  import QueryManagerConfig.parseBytes
  import QueryManagerConfig.parseKillerDelay
  import QueryManagerConfig.parseRunTime
  import WvletServerConfig.*

  private[server] val settings: Seq[Setting] = Seq(
    Setting("port", (c, v) => c.copy(port = v.int(MaxPort))),
    Setting("host", (c, v) => c.copy(host = v.text)),
    Setting("allowedHosts", (c, v) => c.copy(allowedHosts = v.texts)),
    Setting("profile", (c, v) => c.copy(profile = Some(v.text))),
    Setting("catalog", (c, v) => c.copy(catalog = Some(v.text))),
    Setting("schema", (c, v) => c.copy(schema = Some(v.text))),
    Setting("authentication", (c, v) => c.copy(authenticationNone = v.none)),
    Setting("oidcIssuer", (c, v) => c.copy(oidcIssuer = Some(v.text))),
    Setting("oidcAudience", (c, v) => c.copy(oidcAudience = Some(v.text))),
    Setting("oidcClientId", (c, v) => c.copy(oidcClientId = Some(v.text))),
    Setting("oidcCliClientId", (c, v) => c.copy(oidcCliClientId = Some(v.text))),
    Setting("oidcUserClaim", (c, v) => c.copy(oidcUserClaim = v.text)),
    Setting("oidcGroupsClaim", (c, v) => c.copy(oidcGroupsClaim = v.text)),
    Setting("oidcOrgClaim", (c, v) => c.copy(oidcOrgClaim = Some(v.text))),
    Setting("oidcOrg", (c, v) => c.copy(oidcOrg = Some(v.text))),
    Setting("maxRunningQueries", (c, v) => c.copy(maxRunningQueries = Some(v.int(Int.MaxValue)))),
    Setting("maxQueuedQueries", (c, v) => c.copy(maxQueuedQueries = Some(v.int(Int.MaxValue)))),
    Setting("maxQueryMemory", (c, v) => c.copy(maxQueryMemory = Some(v.parsedBy(parseBytes)))),
    Setting("memoryPoolSize", (c, v) => c.copy(memoryPoolSize = Some(v.parsedBy(parseBytes)))),
    Setting(
      "lowMemoryKillerDelay",
      (c, v) => c.copy(lowMemoryKillerDelay = Some(v.parsedBy(parseKillerDelay)))
    ),
    Setting("maxQueryRunTime", (c, v) => c.copy(maxQueryRunTime = Some(v.parsedBy(parseRunTime)))),
    Setting("maxQueryInput", (c, v) => c.copy(maxQueryInput = Some(v.parsedBy(parseBytes)))),
    Setting(
      "maxOrgInputPerDay",
      (c, v) => c.copy(maxOrgInputPerDay = Some(v.parsedBy(parseBytes)))
    ),
    Setting("allowRemote", (c, v) => c.copy(allowRemote = v.texts)),
    Setting("allowWebhooks", (c, v) => c.copy(allowWebhooks = v.texts)),
    Setting("duckdbExternalAccess", (c, v) => c.copy(duckdbExternalAccess = v.flag)),
    Setting("allowDriverInstall", (c, v) => c.copy(allowDriverInstall = v.flag)),
    Setting("projectsDir", (c, v) => c.copy(projectsDir = Some(v.path))),
    Setting("jobsDir", (c, v) => c.copy(jobsDir = Some(v.path))),
    Setting("jobLog", (c, v) => c.copy(jobLog = Some(v.text))),
    Setting("stateStore", (c, v) => c.copy(stateStore = Some(v.text))),
    Setting("jobRetention", (c, v) => c.copy(jobRetention = Some(v.parsedBy(parseRetention)))),
    Setting("unrecordedUsers", (c, v) => c.copy(unrecordedUsers = v.texts)),
    Setting(
      "maxTokenDays",
      (c, v) => c.copy(maxTokenDays = v.int(ApiTokens.MaxLifetime.toDays.toInt).max(1))
    ),
    Setting("clusterPort", (c, v) => c.copy(clusterPort = Some(v.int(MaxPort)))),
    Setting("clusterHost", (c, v) => c.copy(clusterHost = v.text)),
    Setting(
      "clusterMode",
      (c, v) => c.copy(clusterMode = v.parsedBy(ServerClusterConfig.parseMode))
    ),
    Setting(
      "clusterLearning",
      (c, v) => c.copy(clusterLearning = v.parsedBy(ServerClusterConfig.parseLearning))
    ),
    Setting("clusterWorkers", (c, v) => c.copy(clusterWorkers = Some(v.parsedBy(parseWorkers)))),
    Setting(
      "clusterWorkerIdle",
      (c, v) => c.copy(clusterWorkerIdle = Some(v.parsedBy(parseWorkerIdle)))
    ),
    Setting(
      "clusterWorkerMemory",
      (c, v) => c.copy(clusterWorkerMemory = Some(v.parsedBy(parseBytes)))
    ),
    Setting(
      "clusterMaxQueryMemory",
      (c, v) => c.copy(clusterMaxQueryMemory = Some(v.parsedBy(parseBytes)))
    ),
    Setting("clusterExchange", (c, v) => c.copy(clusterExchange = Some(v.text)))
  )

end ServerFiles
