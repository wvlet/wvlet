package wvlet.lang.runner

import wvlet.lang.api.v1.query.QueryRequest
import wvlet.lang.api.v1.query.QuerySelection
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.query.QueryProgressMonitor
import wvlet.lang.compiler.udf.UdfPolicy
import wvlet.lang.connector.Connector
import wvlet.lang.connector.ConnectorFactory
import wvlet.lang.connector.slack.SlackApiClient
import wvlet.lang.connector.slack.SlackChannel
import wvlet.lang.connector.slack.SlackConnector
import wvlet.lang.connector.slack.SlackMessage
import wvlet.lang.connector.slack.SlackUser
import wvlet.lang.runner.connector.ConnectorProvider
import wvlet.lang.test.DocBlock
import wvlet.lang.test.DocSetup
import wvlet.uni.log.LogLevel
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path
import scala.util.control.NonFatal

/**
  * Runs the plain ```wvlet blocks of each page of the docs in their order, in one session on the
  * Wvlet engine with an L-Store database. `DocExamplesTest` runs the `wvlet run` blocks.
  *
  * The tables that a page reads and doesn't make are in `spec/docs/<page>.wv`, which first runs in
  * a session of its own. What follows a line `-- before: <text>` in it runs right before the first
  * block that has the text, and `-- in a new session before: <text>` starts another session there.
  * The files of the folder `spec/docs/<page>/` are copied into the work folder.
  *
  * The connectors `td`, `sf`, and `local` of the pages about federated queries are DuckDB databases
  * here, and `slack` has fixed answers.
  */
class DocPagesTest extends UniTest:
  import DocPagesTest.*

  private def copyFiles(from: Path, to: Path): Unit =
    if Files.isDirectory(from) then
      val walk = Files.walk(from)
      try walk
          .filter(Files.isRegularFile(_))
          .forEach { f =>
            val target = to.resolve(from.relativize(f).toString)
            Files.createDirectories(target.getParent)
            Files.copy(f, target)
          }
      finally walk.close()

  private def isOpen(b: DocBlock): Boolean =
    b.lang == "wvlet" && !b.hasMark("run") && !b.hasMark("skip")

  /** What went wrong with the blocks of the page, one text for each */
  private def failuresOf(page: String, blocks: List[DocBlock]): List[String] =
    val folder = Files.createTempDirectory("wv-doc-pages")
    copyFiles(DocSetup.pathOf(page, ""), folder)
    val workEnv = WorkEnv(folder.toString, logLevel = LogLevel.ERROR)
    // The files that the page shows
    for
      b    <- blocks
      name <- b.title
      if !name.startsWith("/") && !name.startsWith("~") && name.matches("""[\w./-]+\.\w+""")
    do
      val file = folder.resolve(name)
      Files.createDirectories(file.getParent)
      Files.writeString(file, b.code + "\n")
      if b.code.startsWith("#!") then
        file.toFile.setExecutable(true)

    val schema  = Option(folder.resolve("schema.sql")).filter(Files.exists(_))
    val profile = Profile(
      name = "docs",
      connectors =
        ConnectorConfig(
          name = "wvlet",
          `type` = "wvlet",
          properties = Map("lstore" -> folder.resolve("lstore").toString)
        ) ::
          schema
            .map(f =>
              ConnectorConfig(
                name = "app",
                `type` = "oltp",
                properties = Map("schema" -> f.toString)
              )
            )
            .toList ::: otherConnectors.filter(_ => page.startsWith("usage/federated-queries"))
    )
    // As `--allow-udf-dir udf` does
    UdfPolicy.resetProcessPolicyForTest(
      UdfPolicy.default.withAllowedDirs(Seq(folder.resolve("udf").toString))
    )
    var session = Session(workEnv, profile)

    def startSession(): Unit =
      session.close()
      session = Session(workEnv, profile)

    def run(code: String): Either[String, QueryResult] =
      try
        val r =
          session
            .runner
            .runStatement(QueryRequest(query = code, querySelection = QuerySelection.All))(using
              QueryProgressMonitor.noOp
            )
        r.getAllErrors.headOption.map(_.getMessage).orElse(failedStage(r)).toLeft(r)
      catch
        case NonFatal(e) =>
          Left(s"${e}")

    /** The error of the block, or of a model that it defines */
    def check(b: DocBlock, next: Option[DocBlock]): Option[String] =
      val result = run(b.code)
      failing.find((p, text, _, _) => p == page && b.code.contains(text)) match
        case Some((_, _, message, _)) =>
          Option.when(!result.left.exists(_.contains(message)))(
            s"should fail with '${message}', but: ${result.map(_.toPrettyBox())}"
          )
        case None =>
          result match
            case Left(e) =>
              Some(e)
            case Right(r) =>
              modelName
                .findAllMatchIn(b.code)
                .map(_.group(1))
                .filterNot(m => notReadModels.exists((p, name, _) => p == page && m == name))
                .flatMap(m => run(s"from ${m}").left.toOption.map(e => s"from ${m}: ${e}"))
                .nextOption()
                .orElse(next.filter(_.code.startsWith("┌")).flatMap(n => difference(n.code, r)))

    try
      val failures        = List.newBuilder[String]
      val (first, others) = DocSetup.of(page, ".wv").partition(_.before.isEmpty)
      var setup           = others
      def prepare(parts: List[DocSetup]): Unit = parts.foreach { p =>
        if p.newSession then
          startSession()
        if p.code.trim.nonEmpty then
          run(p.code).left.foreach(e => failures += s"spec/docs: ${e}\n${p.code}")
      }
      if first.nonEmpty then
        prepare(first)
        startSession()
      for
        (b, i) <- blocks.zipWithIndex
        if isOpen(b)
      do
        val (due, later) = setup.partition(p => b.code.contains(p.before))
        setup = later
        prepare(due)
        if !notRunBlocks.exists((p, text, _) => p == page && b.code.contains(text)) then
          check(b, blocks.lift(i + 1)).foreach(e => failures += s"${page}:${b.line}: ${e}")
      failures.result()
    finally
      session.close()
      UdfPolicy.resetProcessPolicyForTest()

  end failuresOf

  /** `run flow` returns a row for each stage, and a failed stage is no error of the query */
  private def failedStage(result: QueryResult): Option[String] =
    result match
      case PlanResult(_, r) =>
        failedStage(r)
      case QueryResultList(list) =>
        list.flatMap(failedStage).headOption
      case t: TableRows =>
        t.rows
          .find(row => row.contains("stage") && row.get("state").contains("failed"))
          .map(row => s"Stage ${row("stage")} failed: ${row.getOrElse("error", "")}")
      case _ =>
        None

  /** Compares a listing of the page with the result. One with times has other rows in each run */
  private def difference(listing: String, result: QueryResult): Option[String] =
    def linesOf(s: String): List[String] =
      s.linesIterator.map(_.replaceAll("[ ─]+", " ").trim).filter(_.nonEmpty).toList
    val shown  = linesOf(listing)
    val actual = linesOf(result.toPrettyBox())
    val size   =
      if listing.contains("timestamp") then
        3
      else
        shown.size
    Option.when(!actual.containsSlice(shown.take(size)))(
      s"the page shows\n${listing}\nbut the result is\n${result.toPrettyBox()}"
    )

  private val pages: List[(String, List[DocBlock])] = DocBlock.ofPages()

  private def isListed(page: String): Boolean = notRunPages.exists((p, _) => page.startsWith(p))

  test("should list only pages and blocks of the docs") {
    notRunPages.map(_._1).filterNot(p => pages.exists(_._1.startsWith(p))) shouldBe Nil
    val texts =
      notRunBlocks.map((p, text, _) => p -> text) ++ failing.map((p, text, _, _) => p -> text) ++
        notReadModels.map((p, name, _) => p -> s"model ${name}")
    texts.filterNot { (p, text) =>
      pages.exists((page, blocks) => page == p && blocks.exists(_.code.contains(text)))
    } shouldBe Nil
  }

  test("should name one block of the page before which a setup runs") {
    for
      (page, blocks) <- pages
      setup          <- DocSetup.of(page, ".wv")
      if setup.before.nonEmpty
    do
      val matched = blocks.filter(b => isOpen(b) && b.code.contains(setup.before)).map(_.line)
      if matched.size != 1 then
        fail(
          s"'${setup.before}' is in ${matched.size} blocks of ${page}: ${matched.mkString(", ")}"
        )
  }

  for
    (page, blocks) <- pages
    if !isListed(page) && blocks.exists(isOpen)
  do
    test(s"should run the examples of ${page.replace("/", ":")}") {
      val failures = failuresOf(page, blocks)
      if failures.nonEmpty then
        fail(failures.mkString("\n", "\n----\n", ""))
    }

end DocPagesTest

object DocPagesTest:
  /** What a new process of the CLI has: its own connectors, and no definitions */
  private class Session(workEnv: WorkEnv, profile: Profile) extends AutoCloseable:
    private val provider = ConnectorProvider(
      workEnv,
      factories =
        ConnectorProvider.defaultFactories.filterNot(_.connectorType == "slack") :+
          FixedSlackFactory
    )

    private val threads = ThreadManager()
    val runner          = WvletScriptRunner(
      workEnv,
      WvletScriptRunnerConfig(
        interactive = false,
        profile = profile,
        catalog = None,
        schema = None
      ),
      QueryExecutor(provider, profile, workEnv),
      threads
    )

    override def close(): Unit =
      runner.close()
      threads.close()
      provider.close()

  private val otherConnectors: List[ConnectorConfig] =
    List("td", "sf", "local").map(name =>
      ConnectorConfig(
        name = name,
        `type` = "duckdb",
        catalog = Some("memory"),
        schema = Some("main")
      )
    ) :+ ConnectorConfig(name = "slack", `type` = "slack")

  private object FixedSlackFactory extends ConnectorFactory:
    override def connectorType: String                                        = "slack"
    override def isEngine: Boolean                                            = false
    override def create(config: ConnectorConfig, workEnv: WorkEnv): Connector = SlackConnector(
      config.name,
      new SlackApiClient:
        override def listChannels(): List[SlackChannel] = List(
          SlackChannel("C1", "general", isPrivate = false, numMembers = 1, topic = "")
        )
        override def listUsers(): List[SlackUser] = List(
          SlackUser("U1", "ann", "Ann", isBot = false)
        )
        override def channelHistory(channelId: String, limit: Int): List[SlackMessage] = List(
          SlackMessage(channelId, "U1", "Hello", "1751692800.000100", None)
        )
        override def postMessage(channel: String, text: String): Unit = ()
    )

  private val modelName = """(?m)^model (\w+)(?!\w*\()""".r

  /** Pages or folders whose plain blocks don't run here, and why */
  private val notRunPages: List[(String, String)] = List(
    "book/"                           -> "Its steps are commands on files",
    "syntax/flow.md"                  -> "FlowDocExamples runs it",
    "development/"                    -> "Not examples for users",
    "connectors/iceberg-rest.md"      -> "Needs an Iceberg REST catalog",
    "connectors/unity-catalog.md"     -> "Needs Unity Catalog",
    "engines/hive.md"                 -> "Needs Hive",
    "engines/snowflake.md"            -> "Needs Snowflake",
    "engines/wvlet-engine-cluster.md" -> "Needs a cluster",
    "usage/catalog-import.md"         -> "StaticCatalogExportTest runs it",
    "usage/playground.md"             -> "Reads files of the site",
    "usage/remote-server.md"          -> "DocServerPagesTest runs it",
    "usage/team-server.md"            -> "DocServerPagesTest runs it"
  )

  /** Blocks that don't run here: the page, a text in the block, and why */
  private val notRunBlocks: List[(String, String, String)] = List(
    ("engines/duckdb.md", "archive.duckdb", "Needs DuckDB"),
    ("engines/wvlet-engine-tables.md", "https://data.example.com", "Reads the network"),
    ("engines/wvlet-engine-lstore.md", "s3://my-bucket", "Needs an object store"),
    ("engines/wvlet-engine-lstore.md", "system.merge_conflicts", "Needs a merge with conflicts"),
    ("engines/wvlet-engine-lstore.md", "resolve.py", "Needs a merge with conflicts"),
    (
      "engines/wvlet-engine-lstore.md",
      "revert changeset 12 ",
      "Names changesets of another history"
    ),
    ("engines/wvlet-engine-lstore.md", "add_files", "Reads files of another system"),
    ("engines/wvlet-engine-lstore.md", "remove_files", "Reads files of another system"),
    ("syntax/data-models.md", "daily_pv in td", "Needs Trino"),
    ("syntax/table-management.md", "s3://bucket", "Needs an object store"),
    ("syntax/table-management.md", "created_at: timestamp = now()", "Needs a SQL engine"),
    ("syntax/table-management.md", "save as view", "Needs a SQL engine for a stored view"),
    ("syntax/types.md", "ip_to_country", "Calls a function that an engine may not have"),
    ("usage/federated-queries.md", "tablesample bernoulli", "Has the SQL of Trino"),
    ("usage/federated-queries.md", "td_time_string", "Calls a function of one Trino service"),
    ("usage/connectors.md", "td.www_access", "Needs Trino"),
    ("syntax/table-management.md", "archive.duckdb", "Needs DuckDB and PostgreSQL"),
    ("syntax/rows-and-columns.md", "s3://my-bucket", "Reads the network"),
    ("usage/cli.md", "dbgen", "Needs DuckDB")
  )

  /**
    * Blocks that end with an error: the page, a text in the block, a part of the message, and why
    */
  private val failing: List[(String, String, String, String)] = List(
    (
      "engines/wvlet-engine-lstore.md",
      "remove docs/'tmp/'",
      "has no entry at 'tmp/'",
      "The new workspace has no such folder"
    ),
    (
      "syntax/table-management.md",
      "create table users if not exists",
      "Table not found: users",
      "Its last line needs the table that the lines before it drop"
    ),
    (
      "engines/wvlet-engine-lstore.md",
      "drop schema mydb.crm  ",
      "still has tables",
      "The page says that this line fails"
    ),
    (
      "engines/wvlet-engine-lstore.md",
      "create subscription etl",
      "can advance from version",
      "Nothing was committed between its lines"
    ),
    (
      "engines/wvlet-engine-lstore.md",
      "join dev.main.labels",
      "Version 120 of",
      "A bug: a version is looked up in the profile's database, not in the one of `use`"
    ),
    (
      "engines/wvlet-engine-lstore.md",
      "restore table orders at version 120",
      "already exists",
      "Its lines are alternatives, and an earlier one restores orders"
    ),
    (
      "engines/wvlet-engine-lstore.md",
      "create snapshot month_close",
      "Snapshot not found",
      "A bug: with the lstore property, a script doesn't find the snapshot that it made"
    )
  )

  /** Models that are defined but not read: the page, the model, and why */
  private val notReadModels: List[(String, String, String)] = List(
    ("syntax/statements.md", "recent_orders", "A later statement doesn't find the val of its file"),
    ("syntax/model-pipelines.md", "recent_orders", "Reads the variables of wvlet.json"),
    ("why-wvlet.md", "adults", "Is in a package")
  )

end DocPagesTest
