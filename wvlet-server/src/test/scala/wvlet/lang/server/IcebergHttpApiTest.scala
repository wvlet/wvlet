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

import wvlet.lang.api.v1.access.AccessApi.AuditEventListRequest
import wvlet.lang.api.v1.frontend.FrontendRPC
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.remote.RemoteAccess
import wvlet.lang.engine.catalog.S3Settings
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.engine.catalog.lstore.CatalogOp
import wvlet.lang.engine.catalog.lstore.SchemaColumn
import wvlet.lang.runner.connector.WvletServerClient
import wvlet.lang.server.auth.ApiKeyAuthenticator
import wvlet.uni.cloud.iceberg.IcebergNamespace
import wvlet.uni.cloud.iceberg.IcebergRestCatalog
import wvlet.uni.cloud.iceberg.IcebergRestConfig
import wvlet.uni.cloud.iceberg.IcebergTableId
import wvlet.uni.cloud.parquet.ParquetDataset
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.control.Control
import wvlet.uni.http.HttpServer
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.*
import wvlet.uni.test.UniTest

import java.net.URI
import java.net.http.HttpClient
import java.net.http.HttpRequest
import java.net.http.HttpResponse
import java.nio.file.Files
import java.sql.DriverManager
import java.sql.ResultSet

/** The Iceberg REST catalog of a server, as uni's client, DuckDB, and plain requests see it */
class IcebergHttpApiTest extends UniTest:
  Class.forName("wvlet.lang.jdbc.WvletDriver")

  private val s3           = FakeS3Server()
  private val policyBefore = RemoteAccess.policy

  override def afterAll: Unit =
    RemoteAccess.setProcessPolicy(policyBefore)
    s3.close()

  private val profile =
    val p = Profile.defaultWvletProfile
    p.copy(connectors =
      p.connectors
        .map(c =>
          c.copy(properties =
            c.properties ++
              Map(
                "s3Endpoint"  -> s3.url,
                "s3Region"    -> "us-east-1",
                "s3PathStyle" -> true,
                "s3Anonymous" -> true
              )
          )
        )
    )

  private def keyOf(user: String): String = s"${user}-key-0123456789"

  private val config =
    val dir      = Files.createTempDirectory("wv-iceberg-server")
    val settings = Files.createDirectories(dir.resolve("home/server"))
    Files.writeString(
      settings.resolve("api-keys.json"),
      Seq("eva" -> "acme", "gus" -> "globex", "idle" -> "none", "root" -> "acme")
        .map { (u, org) =>
          s"""{"sha256": "${ApiKeyAuthenticator.sha256Hex(keyOf(u))}", "user": "${u}",
             |"org": "${org}", "admin": ${u == "root"}}""".stripMargin
        }
        .mkString("""{"keys": [""", ",", "]}")
    )
    Files.writeString(
      settings.resolve("access.json"),
      """{"grants": [
        |  {"privilege": "run_job", "on": "org acme", "to": "org acme"},
        |  {"privilege": "run_job", "on": "org globex", "to": "org globex"},
        |  {"privilege": "read", "on": "catalog sales", "to": "user idle"}
        |]}""".stripMargin
    )
    ServerFiles(settings.toString)
      .load(WvletServerOptions())
      .copy(
        workDir = Files.createDirectories(dir.resolve("work")).toString,
        jobsDir = Some(dir.resolve("jobs").toString),
        projectsDir = Some(dir.resolve("projects").toString),
        allowRemote = Seq("s3://lake/")
      )

  private val http = HttpClient.newHttpClient()

  private class Client(port: Int):
    val uri: String = s"http://localhost:${port}/iceberg"

    def sql(user: String, statement: String): Seq[String] =
      Control.withResource(
        DriverManager.getConnection(s"jdbc:wvlet://localhost:${port}?token=${keyOf(user)}")
      ) { c =>
        val s = c.createStatement()
        if s.execute(statement) then
          rowsOf(s.getResultSet)
        else
          Nil
      }

    def request(
        path: String,
        user: Option[String],
        method: String = "GET",
        headers: Map[String, String] = Map.empty
    ): HttpResponse[String] =
      val b = HttpRequest
        .newBuilder(URI.create(s"${uri}/${path}"))
        .method(method, HttpRequest.BodyPublishers.noBody())
      user.foreach(u => b.header("Authorization", s"Bearer ${keyOf(u)}"))
      headers.foreach((k, v) => b.header(k, v))
      http.send(b.build(), HttpResponse.BodyHandlers.ofString())

    def rpc[A](user: String)(body: FrontendRPC.RPCSyncClient => A): A =
      val client = WvletServerClient.newRPCClient(s"http://localhost:${port}", Some(keyOf(user)))
      try body(client)
      finally client.close()

    def get(path: String, user: String): JSONObject =
      val r = request(path, Some(user))
      if r.statusCode() != 200 then
        fail(s"${path}: ${r.statusCode()} ${r.body()}")
      JSON.parse(r.body()).asInstanceOf[JSONObject]

    def catalog(user: String, database: String = "sales"): IcebergRestCatalog = IcebergRestCatalog(
      IcebergRestConfig(uri).withWarehouse(database).withBearerToken(keyOf(user))
    )

  end Client

  private def rowsOf(rs: ResultSet): Seq[String] =
    val n = rs.getMetaData.getColumnCount
    Iterator
      .continually(rs)
      .takeWhile(_.next())
      .map(r => (1 to n).map(i => String.valueOf(r.getObject(i))).mkString("|"))
      .toList

  private def withServer(body: Client => Unit, profile: Profile = profile): Unit = WvletServer
    .testDesign(config)
    .bindInstance[Profile](profile)
    .build[HttpServer](server => body(Client(server.localPort)))

  // Every endpoint that needs a grant on a table or on what holds it, with its answer without one
  private val endpoints = Seq(
    "v1/config?warehouse=sales",
    "v1/sales/namespaces",
    "v1/sales/namespaces/main",
    "v1/sales/namespaces/main/tables",
    "v1/sales/namespaces/main/tables/orders"
  )

  private def typeOf(r: HttpResponse[String]): String = JSON
    .parse(r.body())
    .asInstanceOf[JSONObject]
    .get("error")
    .collect { case o: JSONObject =>
      o.get("type")
    }
    .flatten
    .collect { case s: JSONString =>
      s.v
    }
    .getOrElse(fail(r.body()))

  test("should serve the tables that a user may read, and hide everything else") {
    withServer { c =>
      for db <- Seq("sales", "staff") do
        c.sql("root", s"create database 's3://lake/${db}' as ${db}")
      c.sql("root", "create schema sales.eu")
      c.sql(
        "root",
        "from [[1, 'a', 1.5], [2, null, 2.5]] as r(id, name, price) save to sales.main.orders"
      )
      c.sql("root", "from [[7]] as r(id) save to sales.main.wages")
      c.sql("root", "from [[8]] as r(id) save to sales.eu.orders")
      c.sql("root", "from [[9]] as r(id) save to staff.main.orders")

      // Nobody without a token, whatever the path
      for
        path   <- endpoints ++ Seq("v1/sales/namespaces/main/tables/missing", "x")
        method <- Seq("GET", "HEAD", "POST", "DELETE")
      do
        c.request(path, None, method).statusCode() shouldBe 401
      typeOf(c.request(endpoints.head, None)) shouldBe "NotAuthorizedException"
      // A user who may run no query, though the grant is there
      endpoints.foreach(p => c.request(p, Some("idle")).statusCode() shouldBe 403)
      // Before any grant, as if the database weren't there
      for path <- endpoints do
        val r = c.request(path, Some("eva"))
        r.statusCode() shouldBe 404
        r.body() shouldBe
          c.request(path.replace("sales", "nowhere"), Some("eva"))
            .body()
            .replace("nowhere", "sales")

      c.sql("root", "grant usage on database sales to user eva")
      c.sql("root", "grant usage on schema sales.main to user eva")
      c.sql("root", "grant read on table sales.main.orders to user eva")
      c.sql("root", "grant read on database staff to user gus")

      endpoints.foreach(p => c.request(p, Some("eva")).statusCode() shouldBe 200)
      endpoints.foreach(p => c.request(p, Some("gus")).statusCode() shouldBe 404)
      val eva = c.catalog("eva")
      eva.listNamespaces() shouldBe Seq(IcebergNamespace(Seq("main")))
      eva.listTables(IcebergNamespace(Seq("main"))) shouldBe
        Seq(IcebergTableId(IcebergNamespace(Seq("main")), "orders"))
      for path <- Seq("main/tables/wages", "eu/tables/orders", "eu/tables", "eu") do
        val r = c.request(s"v1/sales/namespaces/${path}", Some("eva"))
        r.statusCode() shouldBe 404
        r.body() shouldNotContain "read"
      // The same answer for a table that isn't there
      c.request("v1/sales/namespaces/main/tables/wages", Some("eva")).body() shouldBe
        c.request("v1/sales/namespaces/main/tables/nowhr", Some("eva"))
          .body()
          .replace("nowhr", "wages")
      c.request("v1/staff/namespaces/main/tables/orders", Some("gus")).statusCode() shouldBe 200
      c.request("v1/staff/namespaces/main/tables/orders", Some("eva")).statusCode() shouldBe 404

      // Each load is audited
      val reads = c
        .rpc("root")(_.AccessApi.listAuditEvents(AuditEventListRequest(user = Some("eva"))))
        .events
        .filter(_.privilege == "read")
        .map(e => e.objectName -> e.allowed)
      reads shouldContain ("sales.main.orders" -> true)
      reads shouldContain ("sales.main.wages"  -> false)

      // A revoked grant holds from the next request on
      c.sql("root", "revoke read on table sales.main.orders from user eva")
      c.request(endpoints.last, Some("eva")).statusCode() shouldBe 404
      c.get(endpoints(3), "eva").get("identifiers") shouldBe Some(JSONArray(IndexedSeq.empty))
      c.sql("root", "grant read on table sales.main.orders to user eva")

      // Writes, and pages of other sites
      for method <- Seq("POST", "DELETE", "PUT") do
        val r = c.request(endpoints.last, Some("root"), method)
        r.statusCode() shouldBe 406
        typeOf(r) shouldBe "UnsupportedOperationException"
      c.request(endpoints.last, Some("root"), headers = Map("Sec-Fetch-Site" -> "cross-site"))
        .statusCode() shouldBe 403
      c.request(endpoints.last, Some("eva"), "HEAD").statusCode() shouldBe 204
      c.request("v1/sales/namespaces/main/tables/wages", Some("eva"), "HEAD").statusCode() shouldBe
        404
      c.request("v1/sales%2Fx/namespaces", Some("root")).statusCode() shouldBe 404
      typeOf(c.request("v1/config", Some("eva"))) shouldBe "BadRequestException"

      readsLikeWvlet(c)
      followsCommits(c)
      failsWithReason(c)
    }
  }

  // With the credentials of the client itself, as the server gives none
  private def datasetOf(c: Client): ParquetDataset = c
    .catalog("eva")
    .dataset(s3.store, IcebergTableId(IcebergNamespace(Seq("main")), "orders"))

  private def readsLikeWvlet(c: Client): Unit =
    val expected = c.sql("eva", "from sales.orders order by id")
    expected.size shouldBe 2
    datasetOf(c)
      .readRows()
      .map(r => Seq("id", "name", "price").map(k => String.valueOf(r(k))).mkString("|"))
      .toSeq
      .sorted shouldBe expected
    Control.withResource(DriverManager.getConnection("jdbc:duckdb:")) { duck =>
      val s = duck.createStatement()
      s.execute("install iceberg")
      s.execute("load iceberg")
      s.execute(
        s"create secret (type s3, key_id 'k', secret 's', region 'us-east-1', url_style 'path', " +
          s"use_ssl false, endpoint '${s3.url.stripPrefix("http://")}')"
      )
      s.execute(
        s"attach 'sales' as ice (type iceberg, endpoint '${c.uri}', token '${keyOf(
            "eva"
          )}', access_delegation_mode 'none')"
      )
      rowsOf(s.executeQuery("select * from ice.main.orders order by id")) shouldBe expected
      intercept[java.sql.SQLException](s.executeQuery("select * from ice.main.wages"))
    }

  private def locationOf(c: Client): String =
    c.get(endpoints.last, "eva").get("metadata-location").get.asInstanceOf[JSONString].v

  private def manifestListOf(c: Client): String = "\"manifest-list\":\"([^\"]+)\""
    .r
    .findFirstMatchIn(c.get(endpoints.last, "eva").toJSON)
    .get
    .group(1)

  private def followsCommits(c: Client): Unit =
    val first = locationOf(c)
    // A commit to another table changes nothing here
    c.sql("root", "from [[1]] as r(v) save to sales.main.other")
    locationOf(c) shouldBe first
    c.sql("root", "from [[3, 'c', 3.5]] as r(id, name, price) append to sales.main.orders")
    val before = datasetOf(c)
    before.readRows().size shouldBe 3
    val listed = manifestListOf(c)
    c.sql("root", "from [[4, 'd', 4.5]] as r(id, name, price) append to sales.main.orders")
    val second = locationOf(c)
    second shouldNotBe first
    // Who loaded the table before that can still read it
    s3.store.get(ObjectUri.parse(listed)).length > 0 shouldBe true
    before.readRows().size shouldBe 3
    datasetOf(c).readRows().size shouldBe 4

    // A server that stopped before it wrote the new metadata: export.json names the old metadata
    // and the new files
    val exportFile  = ObjectUri("lake", "sales/iceberg/main.orders/export.json")
    def pin: String = String(s3.store.get(exportFile), "UTF-8")
    val old         = "\"(version|metadata_version)\":\\d+".r.findAllIn(pin).toList
    c.sql("root", "from [[5, 'e', 5.5]] as r(id, name, price) append to sales.main.orders")
    datasetOf(c).readRows().size shouldBe 5
    val unfinished =
      "\"(version|metadata_version)\":\\d+"
        .r
        .findAllIn(pin)
        .toList
        .zip(old)
        .foldLeft(pin) { case (text, (now, before)) =>
          text.replace(now, before)
        }
    unfinished shouldNotBe pin
    s3.store.put(exportFile, unfinished.getBytes("UTF-8"))
    datasetOf(c).readRows().size shouldBe 5

  end followsCommits

  private def failsWithReason(c: Client): Unit =
    c.sql("root", "from [[1]] as r(v) save to sales.main.odd")
    // A widening that rewrites no file, and that Iceberg doesn't have
    val log  = LogWarehouse.open("s3://lake/sales", s3 = S3Settings.of(profile.defaultEngine))
    val view = log.latest
    val id   = view.tableId("odd").get
    val cols = view.schema(id).map((cid, col) => SchemaColumn(Some(cid), col.name, "double"))
    log.commit(Seq(CatalogOp.SetSchema(id, view.table(id).get.schemaVersion, cols)))
    val r = c.request("v1/sales/namespaces/main/tables/odd", Some("root"))
    r.statusCode() shouldBe 406
    r.body() shouldContain "which Iceberg can't read as double"
    // The listing doesn't look into each table
    c.request("v1/sales/namespaces/main/tables", Some("root")).body() shouldContain "odd"

  test("should not serve a database whose name means a connector to queries") {
    withServer { c =>
      for db <- Seq("clash", "plain") do
        c.sql("root", s"create database 's3://lake/${db}' as ${db}")
        c.sql("root", s"from [[1]] as r(id) save to ${db}.main.t")
        c.request(s"v1/${db}/namespaces/main/tables/t", Some("root")).statusCode() shouldBe 200
    }
    val withConnector = profile.copy(connectors =
      profile.connectors :+ ConnectorConfig(name = "clash", `type` = "duckdb")
    )
    withServer(
      c =>
        for (db, status) <- Seq("clash" -> 404, "plain" -> 200) do
          c.request(s"v1/${db}/namespaces/main/tables/t", Some("root")).statusCode() shouldBe status
      ,
      withConnector
    )
  }

end IcebergHttpApiTest
