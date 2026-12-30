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

import wvlet.lang.api.v1.access.AccessApi.AuditEventListRequest
import wvlet.lang.api.v1.frontend.FrontendApi
import wvlet.lang.api.v1.job.JobListRequest
import wvlet.lang.api.v1.job.JobRequest
import wvlet.lang.api.v1.job.JobRetryRequest
import wvlet.lang.api.v1.query.QueryDetailRequest
import wvlet.lang.api.v1.query.QueryListRequest
import wvlet.lang.engine.distributed.WorkerLauncher
import wvlet.lang.runner.connector.WvletServerClient
import wvlet.lang.server.FakeIam
import wvlet.lang.server.FakeS3Server
import wvlet.lang.server.ServerProcess
import wvlet.lang.server.auth.AuthenticatorTest
import wvlet.uni.cloud.AwsCredentials
import wvlet.uni.cloud.AwsCredentialsProvider
import wvlet.uni.cloud.iceberg.IcebergNamespace
import wvlet.uni.cloud.iceberg.IcebergRestCatalog
import wvlet.uni.cloud.iceberg.IcebergRestConfig
import wvlet.uni.cloud.iceberg.IcebergTableId
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.cloud.storage.S3Config
import wvlet.uni.cloud.storage.S3ObjectStore
import wvlet.uni.control.Control
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.*
import wvlet.uni.test.UniTest

import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.nio.file.Files
import java.nio.file.Path
import java.sql.DriverManager
import java.sql.ResultSet
import java.time.Duration
import java.util.concurrent.TimeUnit
import scala.jdk.CollectionConverters.*

/**
  * Two orgs share one server, as `website/docs/usage/team-server.md` sets it up: people sign in
  * with an identity provider, each org has a bucket of its own, and one table is shared. The
  * storage checks each request against the policy of the session that signed it
  */
class TwoOrgsServerTest extends UniTest:
  Class.forName("wvlet.lang.jdbc.WvletDriver")

  private val role = "arn:aws:iam::123456789012:role/wvlet"
  private val http = HttpClient.newHttpClient()

  private case class Person(email: String, org: String, group: String):
    def claims: String = s""""email":"${email}","org":"${org}","groups":["${group}"]"""

  private val root = Person("root@example.com", "ops", "admins")
  private val ann  = Person("ann@acme.example", "acme", "acme-data")
  private val amy  = Person("amy@acme.example", "acme", "acme-data")
  // In the org, and not in the group that has the grants
  private val bob = Person("bob@acme.example", "acme", "acme-guests")
  private val gus = Person("gus@globex.example", "globex", "globex-data")

  // What only acme may learn: rows, names, people, and folders
  private val secrets = Seq(
    "salary-4711",
    "bonus-4712",
    "payroll",
    "iban",
    "wages",
    "more.parquet",
    "board",
    "@acme.example",
    "acme-data",
    "acme_files",
    "acme_databases",
    "s3://acme",
    "s3://lake/acme"
  )

  // An attack has to fail for one of these reasons. A mistake in its syntax is no refusal
  private val refusals = Set(
    "PERMISSION_DENIED",
    "TABLE_NOT_FOUND",
    "SCHEMA_NOT_FOUND",
    "CATALOG_NOT_FOUND"
  )

  /** A server on a host with an empty disk, and only the operator's files */
  private class Host(s3: FakeS3Server, idp: AuthenticatorTest.FakeIdp, hasClientRole: Boolean)
      extends AutoCloseable:
    private val home = Files.createTempDirectory("two-orgs-host").toRealPath()
    private val work = Files.createDirectory(home.resolve("work"))

    private def write(name: String, text: String): Unit =
      val p = home.resolve(name)
      Files.createDirectories(p.getParent)
      Files.writeString(p, text)

    write(
      "server/server.jsonc",
      s"""{"stateStore": "s3://state/wvlet", "oidcIssuer": "${idp.issuer}",
         | "oidcClientId": "wvlet", "oidcOrgClaim": "org"}""".stripMargin
    )

    write(
      "server/access.json",
      s"""{"admins": ["${root.email}"], "grants": [
         |  {"privilege": "run_job", "on": "org acme", "to": "org acme"},
         |  {"privilege": "run_job", "on": "org globex", "to": "org globex"}]}""".stripMargin
    )

    write(
      "server/locations.jsonc",
      s"""{"locations": {
         |  "acme_files": {"path": "s3://acme/files/", "role": "${role}"},
         |  "globex_files": {"path": "s3://globex/files/", "role": "${role}"},
         |  "shared_files": {"path": "s3://shared/files/", "role": "${role}"},
         |  "acme_databases": {"path": "s3://lake/acme/"},
         |  "globex_databases": {"path": "s3://lake/globex/"}}}""".stripMargin
    )

    write(
      "profiles.json",
      s"""{"profiles": [{"name": "local", "connectors": [{"name": "wvlet", "type": "wvlet",
         | "properties": {"s3Endpoint": "${s3.url}", "s3Region": "us-east-1",
         |                "s3PathStyle": true}}]}]}""".stripMargin
    )

    /** Other engines get credentials for the tables of acme's database, once it exists */
    def addClientRole(): Unit = write(
      "server/databases.json",
      s"""{"databases": {"sales": {"path": "s3://lake/acme/sales", "role": "${role}"}}}"""
    )

    if hasClientRole then
      addClientRole()

    val server: ServerProcess = ServerProcess.startWith(
      home,
      home,
      work,
      FakeS3Server.environment() ++
        Seq("AWS_ENDPOINT_URL", "AWS_ENDPOINT_URL_S3", "AWS_ENDPOINT_URL_STS").map(_ -> s3.url),
      "--port",
      "0",
      "--profile",
      "local"
    )

    lazy val port: Int = server.awaitPort()
    def url: String    = s"http://localhost:${port}"

    def send(path: String, token: String, body: Option[String] = None): (Int, String) =
      val r = HttpRequest
        .newBuilder(URI.create(s"${url}${path}"))
        .timeout(Duration.ofSeconds(60))
        .header("Authorization", s"Bearer ${token}")
        .header("X-Iceberg-Access-Delegation", "vended-credentials")
      body.fold(r.GET())(b => r.POST(HttpRequest.BodyPublishers.ofString(b)))
      val a = http.send(r.build(), HttpResponse.BodyHandlers.ofString())
      (a.statusCode(), a.body())

    /** The answer to the last of some statements in one session */
    def query(token: String, q: String, language: String = "wvlet"): Answer =
      val session = java.util.UUID.randomUUID().toString
      q.split(Then).map(answerOf(token, _, language, session)).last

    /** Every page of the answer to a statement, over the HTTP API */
    private def answerOf(token: String, q: String, language: String, session: String): Answer =
      def post(path: String, fields: (String, JSONValue)*): String =
        send(s"/v1/queries${path}", token, Some(JSONObject(fields).toJSON))._2
      val first = post(
        "",
        "query"      -> JSONString(q),
        "language"   -> JSONString(language),
        "sessionId"  -> JSONString(session),
        "waitMillis" -> JSONLong(30000)
      )
      val id       = textOf(first, "queryId").getOrElse(fail(s"${q}: ${first}"))
      val deadline = System.currentTimeMillis() + 60_000
      val pages    =
        Iterator
          .iterate(Option(first))(
            _.flatMap(textOf(_, "nextPageToken"))
              .map { t =>
                if System.currentTimeMillis() > deadline then
                  fail(s"No end in 60 s: ${q}")
                post(s"/${id}/results", "pageToken" -> JSONString(t))
              }
          )
          .takeWhile(_.isDefined)
          .flatten
          .toList
      Answer(id, pages.mkString("\n"), post(s"/${id}/status", "waitMillis" -> JSONLong(30000)))

    /** Runs a statement that has to succeed */
    def run(token: String, q: String): String =
      val a = query(token, q)
      if !a.succeeded then
        fail(s"${q}: ${a.status}")
      a.pages

    def jdbc(token: String): java.sql.Connection = DriverManager.getConnection(
      s"jdbc:wvlet://localhost:${port}?token=${token}"
    )

    override def close(): Unit = server.process.destroyForcibly().waitFor()

  end Host

  private case class Answer(id: String, pages: String, status: String):
    def succeeded: Boolean         = textOf(status, "status").contains("FINISHED")
    def text: String               = s"${pages}\n${status}"
    def error: Map[String, String] =
      JSON.parse(status) match
        case o: JSONObject =>
          o.get("error")
            .collect { case e: JSONObject =>
              e.v
                .collect { case (k, JSONString(v)) =>
                  k -> v
                }
            }
            .toSeq
            .flatten
            .toMap
        case _ =>
          Map.empty

  private def textOf(json: String, name: String): Option[String] =
    JSON.parse(json) match
      case o: JSONObject =>
        o.get(name)
          .collect { case JSONString(s) =>
            s
          }
      case _ =>
        None

  /** The `wvlet` command of a person on a computer of their own */
  private def cli(home: Path, args: String*): String =
    val out = Files.createTempFile(home, "cli", ".log")
    val pb  = ProcessBuilder(
      (
        Seq(
          ProcessHandle.current().info().command().get(),
          s"-Duser.home=${home}",
          "-cp",
          WorkerLauncher.LocalProcess.currentClasspath,
          "wvlet.lang.cli.WvletMain"
        ) ++ args
      ).asJava
    ).directory(home.toFile).redirectErrorStream(true).redirectOutput(out.toFile)
    pb.environment().put("WVLET_HOME", home.resolve(".wvlet").toString)
    pb.environment().remove("WVLET_SERVER_TOKEN")
    val p     = pb.start()
    val ended = p.waitFor(120, TimeUnit.SECONDS)
    if !ended then
      p.destroyForcibly().waitFor()
    val text = Files.readString(out)
    if !ended || p.exitValue() != 0 then
      fail(s"wvlet ${args.mkString(" ")}: ${text}")
    text

  private def column(rs: ResultSet, name: String): Seq[String] =
    Iterator.continually(rs).takeWhile(_.next()).map(_.getString(name)).toList

  private def withHost[A](
      s3: FakeS3Server,
      idp: AuthenticatorTest.FakeIdp,
      hasClientRole: Boolean = false
  )(body: Host => A): A =
    val h = Host(s3, idp, hasClientRole)
    try
      h.port
      body(h)
    catch
      case e: Throwable =>
        warn(s"The server's output:\n${h.server.output.takeRight(8000)}")
        throw e
    finally
      h.close()

  /** The credentials that an Iceberg client gets with a table */
  private def vended(h: Host, token: String, warehouse: String, table: String) =
    val (status, body) = h.send(
      s"/iceberg/v1/${warehouse}/namespaces/${table.replace(".", "/tables/")}",
      token
    )
    status shouldBe 200
    val config = JSON.parse(body).asInstanceOf[JSONObject].get("config")
    val fields =
      config
        .collect { case o: JSONObject =>
          o.v
            .collect { case (k, JSONString(v)) =>
              k -> v
            }
        }
        .toSeq
        .flatten
        .toMap
    S3ObjectStore(
      S3Config
        .default
        .withPathStyle(true)
        .withEndpoint(fields("s3.endpoint"))
        .withRegion(fields("s3.region"))
        .withCredentials(
          AwsCredentialsProvider.static(
            AwsCredentials(
              fields("s3.access-key-id"),
              fields("s3.secret-access-key"),
              fields.get("s3.session-token")
            )
          )
        )
    )

  end vended

  // Between statements that are sent one by one in a session
  private val Then = "\n;;\n"

  /** Statements that read, change, or look for something of acme. Ann, or an admin, may run them */
  private val attacks: Seq[(Person, String)] =
    val file = "s3://acme/files/wages.json"
    val db   = "s3://lake/acme/sales"
    Seq(
      // Tables, by all names
      ann -> "from sales.main.payroll",
      ann -> "from sales.payroll",
      ann -> "from `sales`.`main`.`payroll`",
      ann -> s"use sales${Then}from payroll",
      ann -> s"use sales${Then}use schema main${Then}from payroll",
      ann -> "from sales.main.payroll as p select p.iban",
      ann -> "with p as { from sales.main.payroll } from p",
      ann -> "model m = { from sales.main.payroll }\nfrom m",
      ann -> "from sales.shared.prices join sales.main.payroll on 1 = 1",
      ann -> "from sales.shared.prices where exists { from sales.main.payroll }",
      ann -> "from sales.main.payroll at version 1",
      ann -> "describe sales.main.payroll",
      ann -> "show tables in sales.main",
      ann -> "from information_schema.tables where table_name = 'payroll'",
      ann -> "from information_schema.columns where table_name = 'payroll'",
      ann -> "show grants on table sales.main.payroll",
      // Files, by all spellings
      ann -> s"from '${file}'",
      ann -> "from 's3://acme/files/*.parquet'",
      ann -> s"with f as { from '${file}' } from f",
      ann -> s"from 's3://shared/files/rates.json' concat { from '${file}' }",
      // Changes
      ann -> "from [['x', 'y']] as t(iban, v) append to sales.main.payroll",
      ann -> "from sales.main.payroll where v = 'none' delete",
      ann -> s"from [[1]] as t(x) save to 's3://acme/files/new.json'",
      ann -> "grant read on table sales.main.payroll to user 'bob@acme.example'",
      ann -> "revoke read on table sales.main.payroll from user 'bob@acme.example'"
    )

  end attacks

  // They work for nobody, or would change what the others use
  private val attacksWithoutControl: Seq[String] =
    val db = "s3://lake/acme/sales"
    Seq(
      "from 's3://globex/files/../../acme/files/wages.json'",
      "from 's3://globex/files/%2e%2e/%2e%2e/acme/files/wages.json'",
      "from 's3://acme//files/wages.json'",
      "from 's3a://acme/files/wages.json'",
      "from 's3://acme/files/w*'",
      "from json_file('s3://acme/files/wages.json')",
      "show versions in sales.main.payroll",
      "from `$show/versions/sales.main.payroll//`",
      "from `$show/tables/sales/main/`",
      s"from '${db}/data/**/*.parquet'",
      "use sales\nfrom payroll",
      "from 's3://*/files/*.json'",
      "from 's3://state/wvlet/**/*.jsonl'",
      s"import database '${db}' as stolen\nfrom stolen.main.payroll",
      s"import database '${db}/' as stolen\nfrom stolen.main.payroll",
      s"create database '${db}' as stolen",
      s"create database '${db}' as stolen if not exists",
      s"create database '${db}/data' as stolen",
      "create database 's3://lake/globex/../acme/sales' as stolen",
      "drop table sales.main.payroll",
      "truncate sales.main.payroll",
      "from sales.main.payroll update v = 'x'",
      "create table support.main.copy clone sales.main.payroll",
      "create table sales.shared.copy clone sales.main.payroll",
      "restore table sales.main.payroll",
      "show columns in sales.main.payroll",
      "explain from sales.main.payroll",
      "explain analyze from sales.main.payroll",
      "from sales.main.payroll at branch main",
      "from SALES.MAIN.PAYROLL",
      "from [[1]] as t(price) append to sales.shared.prices",
      "from sales.shared.prices delete",
      "create schema sales.evil",
      "drop schema sales.shared",
      "from sql\"select * from sales.main.payroll\"",
      "execute sql\"select * from sales.main.payroll\"",
      "call sales.add_files('prices', files: 's3://acme/files/more.parquet')",
      "call sales.rewrite_files('payroll')",
      "from board.main.minutes",
      "import database 's3://lake/acme/board' as b\nfrom b.main.minutes",
      "drop table sales.shared.prices",
      "from [[0]] as t(x) save to sales.main.payroll",
      "from [[0]] as t(x) save to sales.shared.prices",
      s"from [[0]] as t(x) save to '${db}/log/x.json'",
      "from sales.main.payroll save to support.main.copy",
      "from 's3://acme/files/wages.json' save to support.main.copy",
      "grant read on database sales to user 'gus@globex.example'",
      "grant read on location acme_files to user 'gus@globex.example'",
      "grant ownership on database sales to org globex",
      "show grants to org acme",
      "show grants to group 'acme-data'"
    )

  end attacksWithoutControl

  private val sqlAttacks: Seq[String] = Seq(
    "select * from sales.main.payroll",
    "select * from 's3://acme/files/wages.json'",
    "select * from read_json('s3://acme/files/wages.json')",
    "with p as (select * from sales.main.payroll) select * from p",
    "select (select max(v) from sales.main.payroll)",
    "create table support.main.copy as select * from sales.main.payroll",
    "insert into support.main.tickets select v from sales.main.payroll",
    "create table support.main.copy (like sales.main.payroll)",
    "delete from sales.main.payroll",
    "show create table sales.main.payroll",
    "update sales.main.payroll set v = 'x'",
    "drop table sales.main.payroll"
  )

  /** What an answer says of acme, beyond what the statement itself named */
  private def leaksOf(statement: String, answer: String): Seq[String] = secrets.filter(s =>
    answer.contains(s) && !statement.contains(s)
  )

  private def attack(h: Host, token: Person => String, dataFiles: Seq[String]): Unit =
    val eve = token(gus)
    dataFiles.foreach { f =>
      h.query(token(root), s"from '${f}'").succeeded shouldBe true
      h.query(eve, s"from '${f}'").text shouldContain "PERMISSION_DENIED"
    }
    // Nothing that names acme's data succeeds, or tells more than was asked
    val found =
      for
        (language, statement) <-
          attacks.map("wvlet" -> _._2) ++ attacksWithoutControl.map("wvlet" -> _) ++
            sqlAttacks.map("sql" -> _)
        a = h.query(eve, statement, language)
        // Only a list may be empty. A change has no rows either, and must fail
        lists   = statement.startsWith("show ") || statement.contains("information_schema.")
        refused = a.error.get("code").exists(refusals.contains)
        empty   = a.succeeded && lists && !a.pages.contains("\"rows\":[[")
        leaks   = leaksOf(statement, a.text)
        if leaks.nonEmpty || !(refused || empty)
      yield s"${statement} => ${leaks.mkString(",")} ${a.error} ${a.pages.take(300)}"
    found.mkString("\n") shouldBe ""

    // A hidden name and one that doesn't exist get the same answer
    def errorOf(statement: String, name: String): Map[String, String] = h
      .query(eve, statement)
      .error
      .map((k, v) => k -> v.replace(name, "?").replaceAll("\\w+\\.wv", "x.wv"))
    for (hidden, missing, statement) <- Seq(
        ("payroll", "nothing", (n: String) => s"from sales.main.${n}"),
        ("payroll", "nothing", (n: String) => s"describe sales.main.${n}"),
        ("payroll", "nothing", (n: String) => s"drop table sales.main.${n}"),
        ("main", "none", (n: String) => s"from sales.${n}.payroll"),
        ("board", "blank", (n: String) => s"from ${n}.main.minutes"),
        ("board", "blank", (n: String) => s"show tables in ${n}.main"),
        ("wages", "wiges", (n: String) => s"from 's3://acme/files/${n}.json'"),
        ("acme", "akme", (n: String) => s"from 's3://${n}/files/wages.json'")
      )
    do
      errorOf(statement(hidden), hidden) shouldBe errorOf(statement(missing), missing)

    def rows(q: String): Set[String] =
      val pages = h.run(eve, q)
      "\\[\"[^\\]]*\\]".r.findAllIn(pages).toSet
    rows("show tables in sales.shared") shouldBe Set("[\"prices\"]")
    rows("show schemas in sales").mkString shouldContain "shared"
    rows("show schemas in sales").mkString.contains("main") shouldBe false
    rows("show catalogs").exists(_.contains("sales")) shouldBe true
    for statement <- Seq(
        "show catalogs",
        "show schemas in sales",
        "from information_schema.tables",
        "from information_schema.columns",
        "show grants",
        "from no_such_table",
        "from sales.main.payrol",
        "from sales.shared.price",
        "describe sales.shared.prices"
      )
    do
      leaksOf(statement, h.query(eve, statement).text) shouldBe Nil

    // The names of databases are the one thing that a server can't hide
    h.query(eve, "create database 's3://lake/globex/other' as board").error("message") shouldContain
      "can't be named board"

    // The answers of others: a query that ann just ran, by its id
    val own = h.query(token(ann), "from sales.main.payroll")
    own.pages shouldContain "salary-4711"
    val waiting =
      h.send(
          "/v1/queries",
          token(ann),
          Some("""{"query": "from sales.main.payroll", "waitMillis": 0, "sessionId": "s1"}""")
        )
        ._2
    val (waitingId, page) =
      (textOf(waiting, "queryId").get, textOf(waiting, "nextPageToken").getOrElse(fail(waiting)))
    for (path, body) <- Seq(
        s"${own.id}/status"     -> "{}",
        s"${waitingId}/status"  -> "{}",
        s"${waitingId}/results" -> s"""{"pageToken": "${page}"}""",
        s"${waitingId}/cancel"  -> "{}"
      )
    do
      val (status, text) = h.send(s"/v1/queries/${path}", eve, Some(body))
      status shouldBe 404
      leaksOf("", text) shouldBe Nil
    h.send(s"/v1/queries/${waitingId}/results", token(ann), Some(s"""{"pageToken": "${page}"}"""))
      ._2 shouldContain "salary-4711"
    // A session of the same name is another one
    h.send(
        "/v1/queries",
        token(ann),
        Some("""{"query": "use sales", "sessionId": "s1", "waitMillis": 30000}""")
      )
      ._1 shouldBe 200
    h.send(
        "/v1/queries",
        eve,
        Some("""{"query": "from payroll", "sessionId": "s1", "waitMillis": 30000}""")
      )
      ._2 shouldContain "TABLE_NOT_FOUND"

    // Tokens and usage
    val (_, made) = h.send("/v1/tokens", token(ann), Some("""{"name": "n", "expiresInDays": 1}"""))
    h.send(s"/v1/tokens/${textOf(made, "id").get}/revoke", eve, Some(""))._1 shouldBe 404
    h.run(textOf(made, "token").get, "from sales.shared.prices")
    leaksOf("", h.send("/v1/tokens/list", eve, Some(""))._2) shouldBe Nil
    leaksOf("", h.send("/v1/usage", eve, Some("{}"))._2) shouldBe Nil

    // Lists of the web UI
    val rpc = WvletServerClient.newRPCClient(h.url, Some(eve))
    try
      // Only the statements that gus sent
      rpc.JobApi.listJobs(JobListRequest()).jobs.map(_.ownerUser).toSet shouldBe Set(gus.email)
      rpc.FrontendApi.listQueries(QueryListRequest()).queries.flatMap(_.user).toSet shouldBe
        Set(gus.email)
      rpc
        .AccessApi
        .listAuditEvents(AuditEventListRequest(limit = 1000))
        .events
        .map(_.user)
        .toSet shouldBe Set(gus.email)
      leaksOf("", rpc.AccessApi.getAccessOverview.toString) shouldBe Nil
      // One job or query of ann, by its id
      val annsRpc = WvletServerClient.newRPCClient(h.url, Some(token(ann)))
      val job     =
        try annsRpc.JobApi.listJobs(JobListRequest(limit = 1)).jobs.head.jobId
        finally annsRpc.close()
      for ask <- Seq[() => Any](
          () => rpc.JobApi.getJob(JobRequest(job)),
          () => rpc.JobApi.getJobStages(JobRequest(job)),
          () => rpc.JobApi.cancelJob(JobRequest(job)),
          () => rpc.JobApi.retryJob(JobRetryRequest(job)),
          () => rpc.FrontendApi.getQueryDetail(QueryDetailRequest(own.id)),
          () => rpc.FrontendApi.cancelQuery(FrontendApi.QueryCancelRequest(own.id)),
          () => rpc.FrontendApi.getQueryInfo(FrontendApi.QueryInfoRequest(own.id, "0"))
        )
      do
        leaksOf("", intercept[Exception](ask()).getMessage) shouldBe Nil
    finally
      rpc.close()
    end try

    // JDBC metadata
    Control.withResource(h.jdbc(eve)) { c =>
      column(c.getMetaData.getTables(null, null, "%", null), "TABLE_NAME").toSet shouldBe
        Set("sales.shared.prices", "support.main.tickets")
      column(c.getMetaData.getColumns(null, null, "%", "%"), "COLUMN_NAME").filter(
        secrets.contains
      ) shouldBe Nil
      column(c.getMetaData.getCatalogs, "TABLE_CAT").contains("board") shouldBe false
      intercept[java.sql.SQLException](c.createStatement().executeQuery("from sales.main.payroll"))
        .getMessage shouldContain "not found"
    }

    // The Iceberg endpoint
    for path <- Seq(
        "/iceberg/v1/sales/namespaces/main/tables/payroll",
        "/iceberg/v1/sales/namespaces/main/tables/nothing",
        "/iceberg/v1/sales/namespaces/main/tables",
        "/iceberg/v1/sales/namespaces/main",
        "/iceberg/v1/SALES/namespaces/Main/tables/PAYROLL",
        "/iceberg/v1/sales/namespaces/shared/tables/%2e%2e%2fmain%2fpayroll",
        "/iceberg/v1/board/namespaces",
        "/iceberg/v1/board/namespaces/main/tables/minutes",
        "/iceberg/v1/sales/namespaces",
        "/iceberg/v1/sales/namespaces/shared/tables"
      )
    do
      val (status, text) = h.send(path, eve)
      if !path.endsWith("sales/namespaces") && !path.endsWith("shared/tables") then
        status shouldBe 404
      leaksOf(path, text) shouldBe Nil

  end attack

  test("share one server between two orgs, from the sign-in to S3") {
    val iam = FakeIam(role, serverBuckets = Set("state", "lake"))
    val s3  = FakeS3Server(iam = Some(iam))
    def put(bucket: String, key: String, text: String): Unit = s3
      .store
      .put(ObjectUri(bucket, key), text.getBytes("UTF-8"))
    put("acme", "files/wages.json", """{"v": "bonus-4712"}""")
    put("globex", "files/tickets.json", """{"ticket": "t-1"}""")
    put("shared", "files/rates.json", """{"rate": 3}""")

    try AuthenticatorTest.withIdp { idp =>
        def token(p: Person): String = idp.token(p.claims)
        val homes                    =
          Seq(root, ann, gus).map(p => p -> Files.createTempDirectory("two-orgs-cli")).toMap
        def shell(h: Host, p: Person, query: String*): String =
          val options = Seq("-t", "wvlet", "--format", "csv", "--host", "localhost")
          cli(homes(p), (("run" +: options) ++ Seq("--port", h.port.toString) ++ query)*)
        def signIn(h: Host, p: Person): Unit =
          idp.deviceClaims = p.claims
          cli(homes(p), "login", "--server", h.url) shouldContain p.email

        def dataFiles: Seq[String] = s3
          .store
          .keys
          .filter(k => k.startsWith("s3://lake/acme/sales/") && k.endsWith(".parquet"))

        def readsOfAll(h: Host): Unit =
          shell(h, ann, "from sales.main.payroll") shouldContain "salary-4711"
          Control.withResource(h.jdbc(token(gus))) { c =>
            column(c.createStatement().executeQuery("from support.main.tickets"), "ticket") shouldBe
              Seq("t-1")
          }
          // Shared: a table, and the files of a location
          for p <- Seq(ann, gus) do
            h.run(token(p), "from sales.shared.prices") shouldContain "\"rows\":[[1250]]"
            h.run(token(p), "from 's3://shared/files/rates.json'") shouldContain "\"rows\":[[3]]"
          shell(h, gus, "from sales.shared.prices") shouldContain "1250"
          h.run(token(amy), "from sales.main.payroll") shouldContain "salary-4711"
          // In the other org, and in the org but not in the group
          h.query(token(gus), "from sales.main.payroll").text shouldContain "not found"
          h.query(token(bob), "from sales.main.payroll").succeeded shouldBe false
          h.query(token(bob), "from 's3://acme/files/wages.json'").succeeded shouldBe false

        def outsideClients(h: Host): Unit =
          val prices = IcebergTableId(IcebergNamespace(Seq("shared")), "prices")
          val n      = iam.requests.size
          IcebergRestCatalog(
            IcebergRestConfig(s"${h.url}/iceberg")
              .withWarehouse("sales")
              .withVendedCredentials
              .withBearerToken(token(gus))
          ).dataset(prices).readRows().map(_("price").toString).toSeq shouldBe Seq("1250")
          iam
            .requests
            .asScala
            .drop(n)
            .exists(r => r.who == s"wvlet-${gus.email}" && r.allowed) shouldBe true
          // The credentials of the shared table open none of the others' files
          val store = vended(h, token(gus), "sales", "shared.prices")
          val files = s3.store.keys.filter(_.startsWith("s3://lake/acme/sales/"))
          val open  = files.filter { f =>
            try
              store.get(ObjectUri("lake", f.stripPrefix("s3://lake/")))
              true
            catch
              case e: Exception =>
                e.getMessage shouldContain "AccessDenied"
                false
          }
          open.nonEmpty shouldBe true
          open.filterNot(f => f.contains("prices") || f.contains("/data/")) shouldBe Nil
          open.count(_.contains("/data/")) shouldBe 1
          intercept[Exception](store.get(ObjectUri("acme", "files/wages.json")))
            .getMessage shouldContain "AccessDenied"
        end outsideClients

        val (apiToken, revoked) =
          withHost(s3, idp) { h =>
            // Nothing is open before a grant
            h.query(token(ann), "from 's3://acme/files/wages.json'").text shouldContain
              "PERMISSION_DENIED"
            val grants =
              for
                org   <- Seq("acme", "globex")
                grant <- Seq(
                  s"read on location ${org}_files to group '${org}-data'",
                  s"write on location ${org}_files to group '${org}-data'",
                  s"read on location ${org}_databases to group '${org}-data'",
                  s"write on location ${org}_databases to group '${org}-data'",
                  s"create on org ${org} to group '${org}-data'",
                  s"read on location shared_files to org ${org}"
                )
              yield s"grant ${grant}"
            val script = homes(root).resolve("grants.wv")
            Files.writeString(script, grants.mkString("", "\n", "\n"))
            signIn(h, root)
            shell(h, root, "-f", script.toString)
            signIn(h, ann)
            signIn(h, gus)

            // Each org makes a database: acme with the CLI, and globex over JDBC
            shell(h, ann, "create database 's3://lake/acme/sales' as sales")
            shell(h, ann, "from [['iban', 'salary-4711']] as t(iban, v) save to sales.main.payroll")
            shell(h, ann, "from 's3://acme/files/wages.json' save to sales.main.wages")
            h.run(token(ann), "from [['x']] as t(v) save to 's3://acme/files/more.parquet'")
            // One that nobody else knows of
            h.run(token(ann), "create database 's3://lake/acme/board' as board")
            h.run(token(ann), "from [['x']] as t(v) save to board.main.minutes")
            shell(h, ann, "create schema sales.shared")
            shell(h, ann, "from [[1250]] as t(price) save to sales.shared.prices")
            Control.withResource(h.jdbc(token(gus))) { c =>
              val s = c.createStatement()
              s.execute("create database 's3://lake/globex/support' as support")
              s.execute("from 's3://globex/files/tickets.json' save to support.main.tickets")
            }

            // A person's own database is hidden from the org until a grant
            h.query(token(amy), "from sales.main.payroll").text shouldContain "not found"
            h.run(token(ann), "grant read on database sales to group 'acme-data'")
            h.addClientRole()

            // The owner of the database shares one table
            h.query(token(gus), "from sales.shared.prices").succeeded shouldBe false
            for on <- Seq("usage on database sales", "usage on schema sales.shared") do
              h.run(token(ann), s"grant ${on} to org globex")
            h.run(token(ann), "grant read on table sales.shared.prices to org globex")

            readsOfAll(h)
            outsideClients(h)
            // The controls: each attack is a statement that works for those who may
            val failed =
              for
                (p, statement) <- attacks
                a = h.query(token(p), statement)
                if !a.succeeded
              yield s"${statement} => ${a.status.dropWhile(_ != '{').split("error\":").last}"
            failed.mkString("\n") shouldBe ""
            for
              q <- sqlAttacks
              if q.startsWith("select * from sales") || q.contains("p as") || q.contains("max(v)")
            do
              h.query(token(ann), q, "sql").succeeded shouldBe true
            attack(h, token, dataFiles)

            def newToken(): (String, String) =
              val (_, text) = h.send(
                "/v1/tokens",
                token(ann),
                Some("""{"name": "job", "expiresInDays": 7}""")
              )
              (textOf(text, "id").get, textOf(text, "token").get)
            val (_, kept)  = newToken()
            val (id, gone) = newToken()
            h.run(gone, "from sales.main.payroll") shouldContain "salary-4711"
            h.send(s"/v1/tokens/${id}/revoke", token(ann), Some(""))._1 shouldBe 200
            // Killed at the end of the block, with no time to write anything
            (kept, gone)
          }

        withHost(s3, idp, hasClientRole = true) { h =>
          // The sign-ins name the address of the server, which has a new port here
          signIn(h, ann)
          signIn(h, gus)
          readsOfAll(h)
          outsideClients(h)
          attack(h, token, dataFiles)
          h.run(apiToken, "from sales.main.payroll") shouldContain "salary-4711"
          // Old and foreign sign-ins
          for t <- Seq(
              revoked,
              idp.token(ann.claims, expiresIn = -3600),
              idp.token(ann.claims, issuer = "https://other.example.com"),
              idp.token(ann.claims, audience = "another-app"),
              token(ann).dropRight(8) + "AAAAAAAA"
            )
          do
            h.send("/v1/queries", t, Some("""{"query": "from sales.main.payroll"}"""))._1 shouldBe
              401
          // No longer shared
          h.run(apiToken, "revoke read on table sales.shared.prices from org globex")
          h.query(token(gus), "from sales.shared.prices").succeeded shouldBe false
          h.send("/iceberg/v1/sales/namespaces/shared/tables/prices", token(gus))._1 shouldBe 404
          h.run(apiToken, "revoke usage on schema sales.shared from org globex")
          h.run(apiToken, "revoke usage on database sales from org globex")
          h.run(token(gus), "show catalogs").contains("sales") shouldBe false
        }
      }
    finally s3.close()
    end try
  }

end TwoOrgsServerTest
