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
package wvlet.lang.catalog

import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.JSONArray
import wvlet.uni.json.JSON.JSONNumber
import wvlet.uni.json.JSON.JSONObject
import wvlet.uni.json.JSON.JSONString
import wvlet.uni.json.JSON.JSONValue
import wvlet.uni.weaver.Weaver
import wvlet.lang.api.StatusCode
import wvlet.lang.api.UrlRedaction
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WvletHome
import wvlet.lang.skill.SkillEnv
import wvlet.uni.log.LogSupport
import wvlet.uni.io.IO
import scala.util.control.NonFatal

/**
  * A single named connection inside a [[Profile]]. The `name` is user-chosen and referenced from
  * queries (e.g., `from td.table`); `type` selects the connector implementation ("duckdb", "trino",
  * "snowflake", ...).
  */
case class ConnectorConfig(
    name: String,
    `type`: String,
    default: Boolean = false,
    user: Option[String] = Some("user"),
    password: Option[String] = None,
    host: Option[String] = None,
    port: Option[Int] = None,
    catalog: Option[String] = None,
    schema: Option[String] = None,
    useHttps: Option[Boolean] = None,
    properties: Map[String, Any] = Map.empty
):
  def dbType: DBType = DBType.fromString(`type`)

  /** The schema where the connection looks up a name without a schema */
  def connectionSchema: String =
    dbType match
      case DBType.DuckDB =>
        // A connection starts in main, whatever the profile says
        "main"
      case DBType.Trino | DBType.Hive =>
        schema.getOrElse("default")
      case DBType.Snowflake =>
        schema.getOrElse("PUBLIC")
      case _ =>
        schema.getOrElse("main")

  /**
    * Whether this is a catalog that a service hosts, such as an Iceberg REST catalog. It runs no
    * query: the profile's in-process wvlet engine reads its tables
    */
  def isHostedCatalog: Boolean = ConnectorConfig.hostedCatalogTypes.contains(`type`.toLowerCase)

  /**
    * The hosted catalogs whose tables this in-process engine reads (`Profile.withHostedCatalogs`)
    */
  def hostedCatalogs: Seq[ConnectorConfig] =
    properties.get(ConnectorConfig.HostedCatalogsKey) match
      case Some(cs: Seq[?]) =>
        cs.collect { case c: ConnectorConfig =>
          c
        }
      case _ =>
        Nil

  /** The file that defines the tables of this `oltp` connector, by its `schema` property */
  def schemaFile: Option[String] =
    Option
      .when(`type`.equalsIgnoreCase(ConnectorConfig.Oltp))(properties.get("schema").map(_.toString))
      .flatten

  /**
    * The catalogs the `catalogs` property lists, as a list or a comma-separated string: the other
    * catalogs this connection serves under an access policy
    */
  def listedCatalogs: Seq[String] =
    val names =
      properties.get("catalogs") match
        case Some(s: String) =>
          s.split(",").toSeq
        case Some(xs: Iterable[?]) =>
          xs.map(_.toString).toSeq
        case Some(other) =>
          Seq(other.toString)
        case None =>
          Nil
    names.map(_.trim).filter(_.nonEmpty)

  def withName(name: String): ConnectorConfig          = copy(name = name)
  def withType(connectorType: String): ConnectorConfig = copy(`type` = connectorType)
  def withDefault(default: Boolean): ConnectorConfig   = copy(default = default)
  def withUser(user: String): ConnectorConfig          = copy(user = Some(user))
  def noUser(): ConnectorConfig                        = copy(user = None)
  def withPassword(password: String): ConnectorConfig  = copy(password = Some(password))
  def noPassword(): ConnectorConfig                    = copy(password = None)
  def withHost(host: String): ConnectorConfig          = copy(host = Some(host))
  def noHost(): ConnectorConfig                        = copy(host = None)
  def withPort(port: Int): ConnectorConfig             = copy(port = Some(port))
  def noPort(): ConnectorConfig                        = copy(port = None)
  def withCatalog(catalog: String): ConnectorConfig    = copy(catalog = Some(catalog))
  def noCatalog(): ConnectorConfig                     = copy(catalog = None)
  def withSchema(schema: String): ConnectorConfig      = copy(schema = Some(schema))
  def noSchema(): ConnectorConfig                      = copy(schema = None)
  def withUseHttps(useHttps: Boolean): ConnectorConfig = copy(useHttps = Some(useHttps))
  def noUseHttps(): ConnectorConfig                    = copy(useHttps = None)
  def withProperties(properties: Map[String, Any]): ConnectorConfig = copy(properties = properties)
  def withProperty(key: String, value: Any): ConnectorConfig        = copy(properties =
    properties + (key -> value)
  )

end ConnectorConfig

object ConnectorConfig:
  /** The connector type of an Iceberg REST catalog */
  val IcebergRest: String = "iceberg_rest"

  /** The connector type of a Unity Catalog */
  val Unity: String = "unity"

  /** The connector type of an OLTP store */
  val Oltp: String = "oltp"

  val hostedCatalogTypes: Set[String] = Set(IcebergRest, Unity)

  private val loopbackAddress = """127(\.\d{1,3}){3}""".r

  /** Whether `host` names this machine, by its spelling alone: no name is looked up */
  def isLoopbackHost(host: String): Boolean =
    host.equalsIgnoreCase("localhost") || host == "::1" || host == "[::1]" ||
      loopbackAddress.matches(host)

  /**
    * Whether a wvlet server at `host` is reached over HTTPS when no setting says so: a request
    * carries the user's token, which must not cross a network in clear text
    */
  def serverUsesHttps(host: String): Boolean = !isLoopbackHost(host)

  // A profile file can't write a ConnectorConfig here, so a property of this name does nothing
  private[catalog] val HostedCatalogsKey: String = "$hostedCatalogs"

/**
  * A named environment activating a set of connectors simultaneously. Selected with `--profile`;
  * one connector (explicit `default: true`, or the first one) is the default engine that queries
  * compile against.
  */
case class Profile(name: String, connectors: Seq[ConnectorConfig]):
  /** The connectors' schema files, which a compiler of a folder that has them must skip */
  def schemaFiles: Seq[String] = connectors.flatMap(_.schemaFile)

  /**
    * The engine queries compile and execute against: the connector marked `default: true`, or the
    * first connector when none is marked. A hosted catalog runs no query, so it is never the first
    */
  def defaultEngine: ConnectorConfig = connectors
    .find(_.default)
    .orElse(connectors.find(!_.isHostedCatalog))
    .orElse(connectors.headOption)
    .getOrElse(
      throw StatusCode.INVALID_ARGUMENT.newException(s"Profile '${name}' has no connectors")
    )

  /**
    * Give the profile's hosted catalogs to its in-process wvlet engines, which read their tables. A
    * profile without such an engine gets one, last, so that it is the default only when the profile
    * has no other engine
    */
  def withHostedCatalogs(): Profile =
    val hosted = connectors.filter(_.isHostedCatalog)
    hosted
      .find(_.default)
      .foreach { c =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"Connector '${c.name}' of profile '${name}' can't be the default: a catalog of type " +
              s"${c.`type`} runs no queries. The profile's wvlet connector reads its tables"
          )
      }
    hosted
      .groupBy(_.name.toLowerCase)
      .find(_._2.size > 1)
      .foreach { (_, cs) =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"Profile '${name}' has two catalogs named '${cs.head.name}'")
      }
    if hosted.isEmpty then
      this
    else
      def isEngine(c: ConnectorConfig) =
        c.`type`.equalsIgnoreCase(Profile.wvletType) && c.host.isEmpty
      val withEngine =
        if connectors.exists(isEngine) then
          connectors
        else
          connectors :+ ConnectorConfig(name = freeEngineName, `type` = Profile.wvletType)
      copy(connectors =
        withEngine.map { c =>
          if isEngine(c) then
            c.withProperty(ConnectorConfig.HostedCatalogsKey, hosted)
          else
            c
        }
      )

  end withHostedCatalogs

  /** A name for an added in-process engine that no connector has: `wvlet`, or `wvlet_engine` */
  def freeEngineName: String =
    Iterator
      .iterate(Profile.wvletType)(n => s"${n}_engine")
      .find(n => !connectors.exists(_.name.equalsIgnoreCase(n)))
      .get

  /**
    * Reject connector names that would collide with other catalog names in qualified table names
    * (`<name>.<schema>.<table>`): the built-in catalogs, the devices of `use gpu` / `use cpu`, and
    * the catalog of another in-process wvlet engine connector of this profile. Returns this profile
    */
  def checkConnectorNames(): Profile =
    val engineCatalogs = connectors
      .filter(c => c.`type`.equalsIgnoreCase(Profile.wvletType) && c.host.isEmpty)
      .map(c => c.name -> c.catalog.getOrElse(Profile.wvletType).toLowerCase)
    connectors.foreach { c =>
      val n = c.name.toLowerCase
      if Profile.reservedConnectorNames.contains(n) then
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"Connector '${c.name}' of profile '${name}' uses a reserved name (" +
              s"${Profile.reservedConnectorNames.mkString(", ")}): rename the connector"
          )
      engineCatalogs
        .find((engine, catalog) => engine != c.name && catalog == n)
        .foreach { (engine, _) =>
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(
              s"Connector '${c.name}' of profile '${name}' has the catalog name of wvlet engine " +
                s"connector '${engine}': rename the connector"
            )
        }
    }
    this

  end checkConnectorNames

  /**
    * The catalogs each Snowflake, Trino, or Hive connector serves under an access policy, by
    * connector name: its configured catalog and those its `catalogs` property lists (Snowflake
    * databases or Trino catalogs). One service credential reaches more catalogs than these; the
    * rest are absent to non-admins
    */
  def servedCatalogs: Map[String, Set[String]] =
    connectors
      .filter(c => Set(DBType.Trino, DBType.Snowflake, DBType.Hive).contains(c.dbType))
      // A connector without a catalog is registered under its own name (ConnectorCatalogs.register)
      .map(c =>
        c.name -> (c.listedCatalogs :+ c.catalog.getOrElse(c.name)).map(_.toLowerCase).toSet
      )
      .toMap

  /**
    * Reject two of these connectors serving the same catalog name, so that a grant on a catalog
    * reaches one connection. Checked when a server starts with an access policy. Returns this
    * profile
    */
  def checkServedCatalogs(): Profile =
    servedCatalogs
      .toSeq
      .flatMap((conn, catalogs) => catalogs.map(_ -> conn))
      .groupMap(_._1)(_._2)
      .collectFirst {
        case (catalog, conns) if conns.size > 1 =>
          (catalog, conns.sorted)
      }
      .foreach { (catalog, conns) =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"Connectors ${conns.mkString(", ")} of profile '${name}' both serve catalog " +
              s"'${catalog}': a catalog must belong to one connection under an access policy"
          )
      }
    this

  def withName(name: String): Profile                           = copy(name = name)
  def withConnectors(connectors: Seq[ConnectorConfig]): Profile = copy(connectors = connectors)

  /**
    * Apply CLI-level `--catalog`/`--schema` overrides to the default engine, leaving other
    * connectors untouched.
    */
  def withEngineOverrides(catalog: Option[String], schema: Option[String]): Profile =
    if catalog.isEmpty && schema.isEmpty then
      this
    else
      updateDefaultEngine { engine =>
        engine.copy(catalog = catalog.orElse(engine.catalog), schema = schema.orElse(engine.schema))
      }

  /**
    * Give every in-process `wvlet` connector (type `wvlet` without a host) that sets no storage
    * (`lstore`, `lstoreSchemas`, or `warehouse`) this `lstoreSchemas` folder, so its tables persist
    * in one L-Store database per schema there. Connectors with their own storage keep it. With
    * `readOnly`, statements read the tables there, and save theirs in memory
    */
  def withDefaultLStore(lstoreSchemas: String, readOnly: Boolean = false): Profile = copy(
    connectors = connectors.map { c =>
      if c.`type`.equalsIgnoreCase("wvlet") && c.host.isEmpty &&
        !Seq("lstore", "lstoreSchemas", "warehouse").exists(c.properties.contains)
      then
        val stored = c.withProperty("lstoreSchemas", lstoreSchemas)
        if readOnly then
          stored.withProperty("lstoreSchemasReadOnly", true)
        else
          stored
      else
        c
    }
  )

  /** Add a property to the default engine's connector config */
  def withProperty(key: String, value: Any): Profile = updateDefaultEngine(
    _.withProperty(key, value)
  )

  /**
    * Replace the default engine in place (matched by reference identity so equal-but-distinct
    * connector entries are left alone)
    */
  def updateDefaultEngine(update: ConnectorConfig => ConnectorConfig): Profile =
    val engine  = defaultEngine
    val updated = update(engine)
    copy(connectors =
      connectors.map { c =>
        if c eq engine then
          updated
        else
          c
      }
    )

end Profile

object Profile extends LogSupport:

  private val wvletType = "wvlet"

  /**
    * Names a connector can't take: the built-in catalogs `system`, `tpch`, and `tpcds`, and the
    * devices of `use gpu` / `use cpu`
    */
  val reservedConnectorNames: List[String] = List("system", "tpch", "tpcds", "gpu", "cpu")

  // Matches both $VAR and ${VAR} forms anywhere in the file text.
  // Groups: 1 = bare $VAR; 2 = ${VAR}.
  private val envVarPattern = """\$\{([A-Za-z0-9_]+)\}|\$([A-Za-z0-9_]+)""".r

  def defaultGenericProfile = Profile(
    name = "local",
    connectors = Seq(ConnectorConfig(name = "generic", `type` = "generic"))
  )

  /**
    * The profile used when neither `-t` nor `--profile` is given: one `wvlet` connector without a
    * host, which runs queries on the in-process engine
    */
  def defaultWvletProfile = Profile(
    name = "local",
    connectors = Seq(ConnectorConfig(name = "wvlet", `type` = "wvlet"))
  )

  def defaultDuckDBProfile = Profile(
    name = "local",
    connectors = Seq(
      ConnectorConfig(
        name = "duckdb",
        `type` = "duckdb",
        catalog = Some("memory"),
        schema = Some("main")
      )
    )
  )

  def defaultProfileFor(dbType: DBType): Profile =
    dbType match
      case DBType.DuckDB =>
        defaultDuckDBProfile
      case DBType.Wvlet =>
        defaultWvletProfile
      case other =>
        val tpe = other.toString.toLowerCase
        Profile(name = "local", connectors = Seq(ConnectorConfig(name = tpe, `type` = tpe)))

  /**
    * The profile of this name, else `default` when no name is given. A name without a profile is an
    * error: running on another engine than the one asked for could read or write the wrong tables
    */
  def getProfile(
      profile: Option[String],
      catalog: Option[String] = None,
      schema: Option[String] = None,
      default: => Profile = defaultGenericProfile
  ): Profile =
    val currentProfile: Profile = profile.map(requireProfile(_)).getOrElse(default)

    // --catalog can give the engine a catalog name that another connector has
    currentProfile.withEngineOverrides(catalog, schema).checkConnectorNames()

  end getProfile

  /** The profile of this name, or INVALID_ARGUMENT with the names that exist */
  def requireProfile(name: String, configDir: String = defaultConfigDir): Profile = getProfile(
    name,
    configDir
  ).getOrElse {
    val reason =
      resolveConfigPath(configDir) match
        case None =>
          s"${configDir}/profiles.json doesn't exist"
        case Some(path) =>
          readProfileEntries(path).flatMap(nameOf) match
            case Nil =>
              s"${path} has no profiles"
            case names =>
              s"${path} has ${names.mkString(", ")}"
    throw StatusCode.INVALID_ARGUMENT.newException(s"No profile '${name}': ${reason}")
  }

  def getProfile(profile: String): Option[Profile] = getProfile(profile, defaultConfigDir)

  /**
    * Test-friendly overload that takes an explicit config directory instead of [[WvletHome]].
    * Production code calls the single-arg version.
    */
  def getProfile(profile: String, configDir: String): Option[Profile] =
    resolveConfigPath(configDir) match
      case Some(configPath) =>
        readProfileEntries(configPath)
          .find(nameOf(_).contains(profile))
          .map { entry =>
            // Only this profile's variables: another profile may need ones that aren't set here
            val expanded = expandEnvVarsInStrings(entry, configPath)
            val read     =
              readingConfig(configPath, s"profile '${profile}' isn't valid") {
                Weaver.of[Profile].fromJSONValue(expanded)
              }
            // The name it was found by, also when the object has two
            withoutNulls(read.withName(profile), configPath)
              .withHostedCatalogs()
              .checkConnectorNames()
          }
      case None =>
        None

  /** A property with a null isn't set, like a field with one. A null in a list is a mistake */
  private def withoutNulls(profile: Profile, configPath: String): Profile =
    def fail(place: String) =
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"Invalid ${configPath}: ${place} of profile '${profile.name}' has a null")
    def entriesOf(m: Map[?, ?], place: String): Map[String, Any] = m.collect {
      case (k, v) if v != null =>
        k.toString -> valueOf(v, s"${place}${k}")
    }
    def valueOf(value: Any, place: String): Any =
      value match
        case m: Map[?, ?] =>
          entriesOf(m, s"${place}.")
        case values: Seq[?] =>
          if values.contains(null) then
            fail(s"the list ${place}")
          values.map(valueOf(_, place))
        case v =>
          v
    if profile.connectors.contains(null) then
      fail("the list of connectors")
    profile.withConnectors(
      profile
        .connectors
        .map(c => c.withProperties(entriesOf(c.properties, s"${c.name}.properties.")))
    )

  private def defaultConfigDir: String = WvletHome.path

  // Returns the path of the first profile config file found, or None when
  // no config exists at all.
  //
  // If only a legacy YAML file is present we throw INVALID_ARGUMENT instead
  // of returning None — otherwise upstream `getProfile(Some(name), ...)` would
  // silently fall back to the local default and execute `--profile td-prod`
  // against DuckDB. Force the user to convert before any query runs.
  private def resolveConfigPath(configDir: String): Option[String] =
    val candidates = Seq("profiles.json", "profiles.jsonc")
    val found      = candidates.iterator.map(name => s"${configDir}/${name}").find(IO.isFile)
    found.orElse {
      Seq("profiles.yml", "profiles.yaml")
        .map(name => s"${configDir}/${name}")
        .find(IO.isFile)
        .foreach { path =>
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(
              s"YAML profile config at ${path} is no longer supported. Convert it to ${configDir}/profiles.json " +
                s"(JSONC: comments and trailing commas allowed). Quick conversion: `yq -o=json ${path} > ${configDir}/profiles.json`."
            )
        }
      None
    }

  private def nameOf(entry: JSONObject): Option[String] = entry
    .get("name")
    .collect { case JSONString(name) =>
      name
    }

  // Without the cause: its message may have a value of the file, such as a password
  private def readingConfig[A](configPath: String, problem: String)(body: => A): A =
    try
      body
    catch
      case NonFatal(e) =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(s"Invalid ${configPath}: ${problem} (${withoutValues(e.getMessage)})")

  // "Cannot convert string '…' to Int", "Unknown enum value '…' for …", and "Too large integer …: 123456"
  private def withoutValues(message: String): String = String
    .valueOf(message)
    .replaceAll("(?s)(string|double|value) ('.*'|\\S+) (to|for) ", "$1 $3 ")
    .replaceAll("\\d{6,}", "...")

  /** The objects in `profiles` of the file as written, with no variable replaced */
  private def readProfileEntries(configPath: String): Seq[JSONObject] =
    val rawText = IO.readString(configPath)
    val parsed  = readingConfig(configPath, "malformed JSON")(JSON.parse(rawText))
    // Detect the pre-2026.2.0 flat shape BEFORE env-var expansion so the converted
    // JSON in the error message preserves ${VAR} placeholders instead of leaking secrets.
    failOnLegacyProfiles(parsed, configPath)
    parsed match
      case o: JSONObject =>
        o.get("profiles") match
          case Some(JSONArray(entries)) =>
            entries.collect { case e: JSONObject =>
              e
            }
          case _ =>
            Nil
      case _ =>
        Nil

  // Pre-2026.2.0 profiles were flat connection records ({"name": ..., "type": "trino", ...}).
  // 2026.2.0 made profiles multi-connector environments; instead of silently normalizing the
  // old shape forever, fail with the exact converted JSON so users can copy-paste once.
  private def failOnLegacyProfiles(parsed: JSONValue, configPath: String): Unit =
    val legacyProfiles =
      parsed match
        case o: JSONObject =>
          o.get("profiles") match
            case Some(JSONArray(profiles)) =>
              profiles.collect {
                case p: JSONObject if p.get("type").nonEmpty && p.get("connectors").isEmpty =>
                  p
              }
            case _ =>
              Nil
        case _ =>
          Nil
    if legacyProfiles.nonEmpty then
      val converted = legacyProfiles.map(p => convertLegacyProfile(p).toJSON).mkString(",\n")
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(s"""${configPath} uses the pre-2026.2.0 flat profile format, which is no longer supported.
             |Each profile now holds a `connectors` array of named connections. Replace the flat profile(s) with:
             |${converted}""".stripMargin)

  // Wrap all fields except `name` into a single connector named after the connection type.
  private def convertLegacyProfile(profile: JSONObject): JSONObject =
    val profileName = profile
      .get("name")
      .collect { case s: JSONString =>
        s
      }
      .getOrElse(JSONString("default"))
    val connectorName = profile
      .get("type")
      .collect { case JSONString(s) =>
        s
      }
      .getOrElse("generic")
    val connector = JSONObject(
      ("name" -> JSONString(connectorName)) +:
        profile
          .v
          .collect {
            case (key, v) if key != "name" =>
              key -> (
                v match
                  case JSONString(s) if shownLegacyKeys.contains(key) =>
                    JSONString(UrlRedaction.redact(s))
                  case _ =>
                    hidingValues(v)
              )
          }
    )
    JSONObject(Seq("name" -> profileName, "connectors" -> JSONArray(IndexedSeq(connector))))

  // A text in `port` or `default` is a mistake, maybe a value of the line beside it
  private val shownLegacyKeys = Set("type", "host", "user", "catalog", "schema")

  // Any other field may hold a password. Variables such as ${TD_API_KEY} are shown as written
  private def hidingValues(v: JSONValue): JSONValue =
    v match
      case JSONString(s) if !s.matches("\\$(\\{\\w+\\}|\\w+)") =>
        JSONString("<your value>")
      case _: JSONNumber =>
        JSONString("<your value>")
      case JSONArray(vs) =>
        JSONArray(vs.map(hidingValues))
      case JSONObject(fields) =>
        JSONObject(fields.map((k, x) => k -> hidingValues(x)))
      case other =>
        other

  // Walk the parsed JSON and replace $VAR / ${VAR} occurrences inside string
  // values with values from the process env. Operating on the parsed tree (not
  // the raw text) means JSONC comments like `// uses ${TD_API_KEY}` and
  // metadata keys like `"$schema"` don't trigger env lookup, and the env
  // values bypass JSON escaping entirely (Weaver consumes JSONString directly).
  private def expandEnvVarsInStrings(value: JSONValue, configPath: String): JSONValue =
    value match
      case JSONString(s) =>
        JSONString(interpolate(s, configPath))
      case JSONObject(pairs) =>
        JSONObject(
          pairs.map { case (k, v) =>
            k -> expandEnvVarsInStrings(v, configPath)
          }
        )
      case JSONArray(items) =>
        JSONArray(items.map(expandEnvVarsInStrings(_, configPath)))
      case other =>
        other

  // Substitute $VAR / ${VAR} occurrences in a single string literal.
  // Throws WvletLangException(INVALID_ARGUMENT) for any unresolved variable so
  // typos in config never silently produce a profile pointing at the wrong host.
  private def interpolate(text: String, configPath: String): String = envVarPattern.replaceAllIn(
    text,
    m =>
      val envVar = Option(m.group(1)).getOrElse(m.group(2))
      val value  = SkillEnv
        .lookup(envVar)
        .getOrElse(
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(
              s"Environment variable '${envVar}' is not set but required in profile configuration at ${configPath}"
            )
        )
      // Escape regex backreferences ($, \) so values like passwords with $ chars don't blow up.
      java.util.regex.Matcher.quoteReplacement(value)
  )

end Profile
