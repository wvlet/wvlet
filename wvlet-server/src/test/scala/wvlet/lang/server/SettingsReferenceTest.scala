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

import wvlet.lang.access.AccessPolicyFile
import wvlet.lang.access.GrantEntry
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.WvletProject
import wvlet.lang.compiler.dispatch.EngineEligibility
import wvlet.lang.engine.catalog.hosted.IcebergRestTables
import wvlet.lang.engine.catalog.hosted.UnityTables
import wvlet.lang.engine.distributed.ScalingPolicy
import wvlet.lang.runner.EngineRouter
import wvlet.lang.runner.federation.DataBoundary
import wvlet.lang.server.auth.ApiKeyEntry
import wvlet.lang.server.auth.ApiKeyFile
import wvlet.lang.server.job.EcsWorkerConfig
import wvlet.lang.server.job.JobStoreConfig
import wvlet.lang.server.job.MachineConfig
import wvlet.lang.server.job.PoolConfig
import wvlet.lang.server.job.QueueConfig
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path
import java.util.regex.Pattern
import scala.jdk.CollectionConverters.*

/**
  * Compares the environment variables, the keys of the settings files, and the properties of
  * connectors that the code reads with the tables of the website that list them.
  *
  *   - A setting is listed when the first cell of a table row in its section has it as code
  *   - Its row says the default, or that the setting is required or optional
  *   - The code is searched for variables and properties by the ways it reads them today
  *     ([[propertyReaders]]), so a new helper that reads properties belongs there
  */
class SettingsReferenceTest extends UniTest:
  import SettingsReferenceTest.*

  private def reportAll(problems: Iterable[String]): Unit =
    if problems.nonEmpty then
      fail(problems.toSeq.distinct.sorted.mkString("\n  ", "\n  ", ""))

  private def differences(what: String, read: Set[String], section: Section): Set[String] =
    val listed = section.settings.toSet
    (read -- listed).map(k => s"${what}: ${section} doesn't list ${k}") ++
      (listed -- read).map(k => s"${what}: ${section} lists ${k}, which the code doesn't read")

  private def compare(what: String, read: Set[String], section: Section): Unit = reportAll(
    differences(what, read, section)
  )

  /** The `keys` that the row of `setting` doesn't name */
  private def missingIn(section: Section, setting: String, keys: Set[String]): Set[String] =
    val row = section.rowOf(setting).map(_.text).getOrElse("")
    keys
      .filterNot(k => row.contains(s"`${k}`"))
      .map(k => s"${section} doesn't name ${k} of ${setting}")

  test("every environment variable is listed, and the reverse") {
    val read = sources.flatMap((_, text) => variable.findAllMatchIn(text).map(_.group(1))).toSet
    reportAll(
      internalVariables.keySet.diff(read).map(v => s"${v} is internal, but the code has it no more")
    )
    compare("environment", read -- internalVariables.keySet, environment)
  }

  test("every key of wvlet.json is listed, and the reverse") {
    val target = WvletProject.knownTargetKeys.map(k => s"target.${k}")
    compare("wvlet.json", WvletProject.knownKeys - "target" ++ target, project)
  }

  test("every field of a connector in profiles.json is listed, and the reverse") {
    compare("profiles.json", fieldsOf(ConnectorConfig("c", "duckdb")), connectorFields)
    fieldsOf(Profile("p", Nil)) shouldBe Set("name", "connectors")
  }

  test("every key of the server's files is listed, and the reverse") {
    val files = Seq(
      (ServerFiles.Settings, ServerFiles.settings.map(_.key).toSet, serverSettings),
      ("a queue", QueueConfig.queueKeys, queues.tableWith("weight")),
      ("a selector", QueueConfig.selectorKeys, queues.tableWith("kind")),
      (ServerFiles.Queues, QueueConfig.topKeys, queues.tableWith("selectors")),
      (ServerFiles.Machines, MachineConfig.topKeys, machines.tableWith("leaseSeconds")),
      ("a machine", MachineConfig.machineKeys, machines.tableWith("benchCores")),
      (
        "a pool",
        MachineConfig.poolKeys ++ MachineConfig.launcherKeys.values.flatten,
        machines.tableWith("launcher")
      ),
      (ServerFiles.Workers, EcsWorkerConfig.keys, workers),
      (ServerFiles.Locations, LocationConfig.keys, locations),
      (ServerFiles.Databases, DatabaseConfig.keys, databases),
      (ServerFiles.AccessPolicy, fieldsOf(AccessPolicyFile()), access),
      (ServerFiles.ApiKeys, fieldsOf(ApiKeyEntry("0", "u")), apiKeys)
    )
    reportAll(
      files.flatMap(differences) ++ missingIn(queues, "engines", QueueConfig.engineKeys) ++
        missingIn(machines, "logs", MachineConfig.logKeys) ++
        missingIn(access, "grants", fieldsOf(GrantEntry("read", "table t", "user u")))
    )
    fieldsOf(ApiKeyFile()) shouldBe Set("keys")
  }

  test("every property of a connector is listed on the page of its type, and the reverse") {
    val read =
      for
        (file, text) <- sources
        if file.toString.endsWith(".scala") && text.contains("onnectorConfig")
        property <- propertyReaders.findAllMatchIn(text).map(_.group(1))
        if !internalProperties.contains(property)
      yield (file.getFileName.toString, property)
    val readBy: Map[String, Set[String]] = read
      .groupMap(_._1)(_._2)
      .view
      .mapValues(_.toSet)
      .toMap
      .withDefaultValue(Set.empty)
    val ofQueries = readBy("QueryExecutor.scala") ++ constantProperties
    val pages     =
      connectorPages.map { (section, files) =>
        section -> files.flatMap(readBy).toSet
      } ++
        Map(
          iceberg   -> IcebergRestTables.properties,
          unity     -> UnityTables.properties,
          federated -> (ofQueries + "catalogs")
        )
    // A page may repeat a property of federated queries
    val differing = pages.flatMap { (section, properties) =>
      differences("connector", properties ++ section.settings.filter(ofQueries), section)
    }
    val listed = pages.keys.flatMap(_.settings).toSet
    reportAll(
      differing ++
        (read.map(_._2).toSet -- listed).map(p => s"no page lists the property ${p}") ++
        internalProperties.keySet.diff(literals).map(p => s"internal ${p} isn't in the code")
    )
    // The readers still match the code
    read.map(_._2).toSet.size > 40 shouldBe true
  }

  test("every setting has its default, or says that it is required or optional") {
    reportAll(
      for
        section <- allSections
        row     <- section.rows
        if !row.hasDefaultColumn && !saysDefault.matches(row.text)
      yield s"${section} has no default of ${row.settings.mkString(", ")}"
    )
  }

  test("defaults are those of the code") {
    val fields                                = WvletServerConfig()
    val expected: Seq[(Section, String, Any)] = Seq(
      (workers, "port", EcsWorkerConfig.DefaultPort),
      (workers, "drainSeconds", EcsWorkerConfig.DefaultDrainSeconds),
      (workers, "launchTimeoutSeconds", EcsWorkerConfig.DefaultLaunchSeconds),
      (machines, "leaseSeconds", MachineConfig.DefaultLeaseSeconds),
      (machines, "launchTimeoutSeconds", PoolConfig.DefaultLaunchSeconds),
      (serverSettings, "oidcUserClaim", fields.oidcUserClaim),
      (serverSettings, "oidcGroupsClaim", fields.oidcGroupsClaim),
      (serverSettings, "maxTokenDays", fields.maxTokenDays),
      (serverSettings, "clusterHost", fields.clusterHost),
      (serverSettings, "clusterMode", fields.clusterMode),
      (serverSettings, "clusterLearning", fields.clusterLearning),
      (serverSettings, "maxQueuedQueries", QueryManagerConfig().maxQueuedQueries)
    )
    reportAll(
      expected.collect {
        case (section, key, value)
            if !section
              .rowOf(key)
              .exists(r =>
                s"default:? `?${Pattern.quote(value.toString)}\\b".r.unanchored.matches(r.text)
              ) =>
          s"${section} doesn't say the default ${value} of ${key}"
      }
    )
  }

  test("default durations are those of the code") {
    val code                            = QueryManagerConfig()
    val value                           = "default: `([^`]+)`".r.unanchored
    def documented(key: String): String =
      serverSettings.rowOf(key).map(_.text) match
        case Some(value(v)) =>
          v
        case other =>
          fail(s"No default of ${key}: ${other}")
    QueryManagerConfig.parseKillerDelay(documented("lowMemoryKillerDelay")) shouldBe
      code.lowMemoryKillerDelay
    QueryManagerConfig.parseRunTime(documented("maxQueryRunTime")) shouldBe code.maxQueryRunTime
    WvletServerConfig.parseRetention(documented("jobRetention")) shouldBe
      JobStoreConfig.DefaultRetention
    WvletServerConfig.parseWorkerIdle(documented("clusterWorkerIdle")).toMillis shouldBe
      ScalingPolicy(1).idleMillis
  }

end SettingsReferenceTest

object SettingsReferenceTest:
  // Tests run in the root of the repository or in the folder of the module
  private val root: Path =
    Iterator
      .iterate(Path.of("").toAbsolutePath)(_.getParent)
      .find(d => Files.isDirectory(d.resolve("website/docs")))
      .get

  /** Variables that the reference leaves out, with the reason */
  val internalVariables: Map[String, String] =
    Map(
      "WVLET_OUTPUT"      -> "Wvlet sets it for the commands of flows (flow.md)",
      "WVLET_JVM_REASON"  -> "a variable of the script that starts the JVM CLI",
      "WVLET_LAUNCH_CODE" -> "the server sets it for the runner that it starts",
      "WVLET_ITEM_STORE"  -> "for tests: in memory, activities are lost with the process",
      "WVLET_ENGINE_OPTIMIZER_DISABLED" -> "to compare plans while developing the engine"
    ) ++
      Seq("DISABLE", "PROFILE", "STREAM_ROWS", "STREAM_FRACTION", "CHUNK_ROWS", "PIECE_BYTES").map(
        n => s"WVLET_GPU_${n}" -> "to measure the GPU executor while developing it"
      )

  /** Properties that the pages leave out, with the reason */
  val internalProperties: Map[String, String] = Map(
    "useSSL"                -> "the old name of useHttps",
    "lstoreSchemasReadOnly" -> "Wvlet sets it to read built models"
  )

  /** Properties of federated queries that the code reads by a constant */
  private val constantProperties: Set[String] = Set(
    EngineEligibility.SharedTables,
    EngineRouter.Learning,
    DataBoundary.AcceptLocalRows,
    DataBoundary.ShipRows
  )

  /** A row of a table of settings, such as `| `a`, `b` | Meaning |` */
  case class Row(settings: Seq[String], text: String, header: String):
    def hasDefaultColumn: Boolean = header.contains("| Default |")

  /**
    * The tables of settings in the section `title` of a page, or only the one that has `key`. A
    * table starts with a name of [[settingColumns]]
    */
  case class Section(page: String, title: String, key: Option[String] = None):
    override def toString: String =
      s"${page} (${title}${key.fold("")(k => s", the table with ${k}")})"

    def tableWith(key: String): Section = copy(key = Some(key))

    lazy val rows: Seq[Row] =
      tables.filter(t => key.forall(k => t.exists(_.settings.contains(k)))).flatten

    private def tables: Seq[Seq[Row]] =
      val lines = Files.readString(root.resolve("website/docs").resolve(page)).linesIterator.toSeq
      val start = lines.indexWhere {
        case heading(t) =>
          t.replace("`", "") == title
        case _ =>
          false
      }
      if start < 0 then
        throw IllegalArgumentException(s"${page} has no section '${title}'")
      lines
        .drop(start + 1)
        .takeWhile(l => !heading.matches(l))
        .foldLeft((Vector.empty[Vector[Row]], Option.empty[String])) {
          case ((found, header), line) =>
            line.trim match
              case l if !l.startsWith("|") =>
                // A bullet such as `- **properties.role**: ...`
                val names = bullet
                  .findFirstMatchIn(l)
                  .toSeq
                  .flatMap(m => bold.findAllMatchIn(m.matched))
                  .map(_.group(1))
                  .filter(_.startsWith("properties."))
                  .map(_.stripPrefix("properties."))
                (found ++ Option.when(names.nonEmpty)(Vector(Row(names, l, ""))), None)
              case l if header.isEmpty =>
                (found :+ Vector.empty, Some(l))
              case l if settingColumns.exists(c => header.get.startsWith(s"| ${c} |")) =>
                val names = codeSpan.findAllMatchIn(l.split('|')(1)).map(_.group(1)).toSeq
                val row   = Option.when(names.nonEmpty)(Row(names, l, header.get))
                (found.init :+ (found.last ++ row), header)
              case _ =>
                (found, header)
        }
        ._1
    end tables

    def settings: Seq[String]            = rows.flatMap(_.settings)
    def rowOf(name: String): Option[Row] = rows.find(_.settings.contains(name))

  end Section

  private val settingColumns = Seq("Setting", "Key", "Field", "Property", "Variable")
  private val heading        = """#{2,6} (.+?)(?: \{#[\w-]+})?\s*""".r
  private val codeSpan       = "`([^`]+)`".r
  private val bold           = """\*\*([^*]+)\*\*""".r
  private val bullet         = """^- \*\*properties\.[^:]*""".r
  private val saysDefault    = """(?i).*(default|required|optional).*""".r.unanchored

  private val cli     = "usage/cli-reference.md"
  private val server  = "usage/remote-server.md"
  val environment     = Section(cli, "Environment Variables")
  val connectorFields = Section(cli, "Profile Configuration")
  val serverSettings  = Section(cli, "Server files")
  val project         = Section("syntax/model-pipelines.md", "wvlet.json keys")
  val queues          = Section(server, "Queues")
  val machines        = Section(server, "Settings of the machines file")
  val locations       = Section(server, "Storage locations")
  val databases       = Section(server, "Shared databases")
  val access          = Section(server, "Access control")
  val apiKeys         = Section(server, "Users and sign-in")
  val workers = Section("engines/wvlet-engine-cluster-deploy.md", "Settings of the workers on ECS")
  private val federated = Section("usage/federated-queries-reference.md", "Connector properties")
  private val iceberg   = Section("connectors/iceberg-rest.md", "Properties")
  private val unity     = Section("connectors/unity-catalog.md", "Properties")

  /** The files that read the properties of a page */
  val connectorPages: Map[Section, Seq[String]] = Map(
    Section("engines/wvlet-engine-tables-reference.md", "Connector properties") ->
      Seq("WvletEngineSession.scala", "S3Settings.scala"),
    Section(server, "Connector properties")              -> Seq("WvletCliCommands.scala"),
    Section("engines/trino.md", "Connector properties")  -> Seq("TrinoConnectorFactory.scala"),
    Section("engines/duckdb.md", "Connector properties") -> Seq("DuckDBConnectorFactory.scala"),
    Section("engines/snowflake.md", "Configuration Parameters") ->
      Seq("SnowflakeConnectorFactory.scala"),
    Section("engines/hive.md", "Configuration Parameters") -> Seq("HiveConnectorFactory.scala"),
    Section("usage/slack.md", "Configuration")             -> Seq("SlackConnector.scala"),
    Section("connectors/oltp.md", "Add an OLTP connector") ->
      Seq("OltpConnector.scala", "S3Settings.scala")
  )

  def allSections: Seq[Section] =
    Seq(
      environment,
      connectorFields,
      serverSettings,
      project,
      queues,
      machines,
      locations,
      databases,
      access,
      apiKeys,
      workers
    ) ++ connectorPages.keys ++ Seq(federated, iceberg, unity)

  private def read(p: Path): (Path, String) = p -> Files.readString(p)

  /** The code of the product: the modules, the SDKs, and the script that starts the JVM CLI */
  lazy val sources: Seq[(Path, String)] =
    val modules = Files
      .list(root)
      .iterator()
      .asScala
      .filter { d =>
        val name = d.getFileName.toString
        name.startsWith("wvlet-") && !notInProduct.contains(name) && Files.isDirectory(d)
      }
    val scala = modules
      .flatMap(m => filesIn(m))
      .filter(p => p.toString.endsWith(".scala") && p.toString.contains("/src/main/"))
    val sdks = filesIn(root.resolve("sdks")).filter { p =>
      Seq(".js", ".mjs", ".ts", ".py", ".rs").exists(p.toString.endsWith) &&
      !p.toString.matches(".*/(tests?|scripts|examples)/.*|.*\\.test\\..*")
    }
    (scala ++ sdks ++ Seq(root.resolve("project/Launchers.scala"))).map(read).toSeq

  // `wvlet-jdbc` reads the properties of a JDBC URL, in the same way
  private val notInProduct   = Set("wvlet-bench", "wvlet-jdbc")
  private val skippedFolders = Set("target", "node_modules", "dist", "lib", ".venv")

  private def filesIn(folder: Path): Iterator[Path] = Files
    .list(folder)
    .iterator()
    .asScala
    .flatMap { p =>
      if !Files.isDirectory(p) then
        Iterator(p)
      else if skippedFolders.contains(p.getFileName.toString) then
        Iterator.empty
      else
        filesIn(p)
    }

  /** A variable in quotes, in `env.WVLET_X`, or in `${WVLET_X:-}` of the script */
  private val variable = """(?:"|\benv\.|\$\{)(WVLET_[A-Z0-9_]*[A-Z0-9])(?:"|\b(?!:?-?\$|}))""".r

  /** How the code reads a property of a connector */
  private val propertyReaders =
    """(?:\b\w*[pP]roperty|\bproperties\s*\.\s*(?:get|contains)|\bflag|\bscaleFactor\w*|\bexpiryBudget|\bstorageFolder|\bsettings|\bconnectorLimit\(\s*site,|\b(?:string|required|boolean|oneOf))\s*\(?\s*"(\w+)""""
      .r

  /** Every text in quotes of the code */
  lazy val literals: Set[String] =
    sources.flatMap((_, text) => """"(\w+)"""".r.findAllMatchIn(text).map(_.group(1))).toSet

  def fieldsOf(p: Product): Set[String] = p.productElementNames.toSet

end SettingsReferenceTest
