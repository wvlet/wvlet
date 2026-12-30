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

import wvlet.lang.catalog.Profile
import wvlet.lang.compiler.remote.LocationIdentity
import wvlet.lang.compiler.remote.RemoteAccess
import wvlet.lang.engine.catalog.LocationCredentials
import wvlet.lang.server.auth.ApiKeyAuthenticator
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
import scala.jdk.CollectionConverters.*

/** The credentials that a client gets with a table, against a store that checks their policy */
class IcebergCredentialsTest extends UniTest:
  Class.forName("wvlet.lang.jdbc.WvletDriver")

  private val role         = "arn:aws:iam::123456789012:role/clients"
  private val iam          = FakeIam(role, externalId = Some("ext-1"), serverIsAnonymous = true)
  private val s3           = FakeS3Server(iam = Some(iam))
  private val policyBefore = RemoteAccess.policy

  private object fakeSource extends LocationCredentials.Source:
    override def assume(s: LocationCredentials.RoleSession): AwsCredentialsProvider =
      val got = iam.assume(
        Map("RoleArn" -> s.role, "RoleSessionName" -> s.name, "Policy" -> s.policy) ++
          s.externalId.map("ExternalId" -> _),
        FakeIam.ServerKey
      )
      new AwsCredentialsProvider:
        override def name: String                        = "fake"
        override def credentials: Option[AwsCredentials] = got.map(g =>
          AwsCredentials(g.key, g.secret, Some(g.token), Some(g.expiration.toEpochMilli))
        )

    override def profile(name: String): AwsCredentialsProvider = AwsCredentialsProvider.static(
      name,
      "secret"
    )

  override def beforeAll: Unit = LocationCredentials.setSource(fakeSource)

  override def afterAll: Unit =
    LocationCredentials.setSource(LocationCredentials.Source.aws)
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

  private val settings =
    val dir = Files.createTempDirectory("wv-iceberg-credentials").resolve("home/server")
    Files.createDirectories(dir)

  private val config =
    Files.writeString(
      settings.resolve("api-keys.json"),
      Seq("eva", "root")
        .map(u => s"""{"sha256": "${ApiKeyAuthenticator.sha256Hex(keyOf(u))}", "user": "${u}",
             |"org": "acme", "admin": ${u == "root"}}""".stripMargin)
        .mkString("""{"keys": [""", ",", "]}")
    )
    Files.writeString(
      settings.resolve("access.json"),
      """{"grants": [{"privilege": "run_job", "on": "org acme", "to": "org acme"}]}"""
    )
    ServerFiles(settings.toString)
      .load(WvletServerOptions())
      .copy(
        workDir = Files.createDirectories(settings.resolveSibling("work")).toString,
        jobsDir = Some(settings.resolveSibling("jobs").toString),
        projectsDir = Some(settings.resolveSibling("projects").toString),
        allowRemote = Seq("s3://lake/")
      )

  private val http = HttpClient.newHttpClient()

  private def sql(port: Int, statement: String): Unit =
    Control.withResource(
      DriverManager.getConnection(s"jdbc:wvlet://localhost:${port}?token=${keyOf("root")}")
    )(_.createStatement().execute(statement))

  private def load(
      port: Int,
      table: String,
      delegation: Option[String] = Some("vended-credentials"),
      user: String = "eva"
  ): (Int, Map[String, String]) =
    val b = HttpRequest
      .newBuilder(
        URI.create(s"http://localhost:${port}/iceberg/v1/sales/namespaces/main/tables/${table}")
      )
      .header("Authorization", s"Bearer ${keyOf(user)}")
    delegation.foreach(b.header("X-Iceberg-Access-Delegation", _))
    val r      = http.send(b.build(), HttpResponse.BodyHandlers.ofString())
    val config = JSON.parse(r.body()).asInstanceOf[JSONObject].get("config")
    r.statusCode() ->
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

  private def storeWith(c: Map[String, String]): S3ObjectStore = S3ObjectStore(
    S3Config
      .default
      .withPathStyle(true)
      .withEndpoint(c("s3.endpoint"))
      .withRegion(c("s3.region"))
      .withCredentials(
        AwsCredentialsProvider.static(
          AwsCredentials(
            c("s3.access-key-id"),
            c("s3.secret-access-key"),
            c.get("s3.session-token")
          )
        )
      )
  )

  private def objects(prefix: String): Seq[ObjectUri] =
    s3.store.list(ObjectUri("lake", prefix), true).map(_.uri).toSeq

  test("should give a client credentials for the files of one table") {
    WvletServer
      .testDesign(config)
      .bindInstance[Profile](profile)
      .build[HttpServer] { server =>
        val port = server.localPort
        sql(port, "create database 's3://lake/sales' as sales")
        for (t, v) <- Seq("orders" -> 1, "wages" -> 7) do
          sql(port, s"from [[${v}]] as r(id) save to sales.main.${t}")
        sql(port, "grant usage on database sales to user eva")
        sql(port, "grant usage on schema sales.main to user eva")
        // Nothing before the grant, not even a session of the role
        load(port, "orders")._1 shouldBe 404
        iam.assumed.isEmpty shouldBe true
        sql(port, "grant read on table sales.main.orders to user eva")

        // No role yet: the table is there, with the reason
        val (status, none) = load(port, "orders")
        status shouldBe 200
        none.keySet shouldBe Set(IcebergHttpApi.NoCredentials)
        none(IcebergHttpApi.NoCredentials) shouldContain "no role"

        // The operator gives the database one
        val withRole = DatabaseConfig.render(
          Seq(
            "sales" -> DatabaseEntry("s3://lake/sales", LocationIdentity(Some(role), Some("ext-1")))
          )
        )
        Files.writeString(settings.resolve("databases.json"), withRole)
        val (_, c) = load(port, "orders")
        c("s3.session-token-expires-at-ms").toLong - System.currentTimeMillis() <= 3600_000 shouldBe
          true
        // Only for those who ask
        load(port, "orders", delegation = None)._2 shouldBe Map.empty
        load(port, "orders", delegation = Some("remote-signing"))._2 shouldBe Map.empty
        load(port, "wages")._1 shouldBe 404

        // Files of older versions stay in the folder of the table
        sql(port, "from [[2]] as r(id) append to sales.main.orders")
        val before = objects("sales/data/")
        sql(port, "call sales.rewrite_files('orders')")
        val (_, now) = load(port, "orders")
        val store    = storeWith(now)
        val orders   = objects("sales/data/").filterNot(before.contains)
        orders.size shouldBe 1
        def folderOf(o: ObjectUri): String = o.key.take(o.key.lastIndexOf('/'))
        before.exists(o => folderOf(o) == folderOf(orders.head)) shouldBe true
        orders.foreach(o => store.get(o).length > 0 shouldBe true)
        // Everything else of the database: the other table, the replaced file, and the log
        val metadata = objects("sales/iceberg/main.orders/metadata/")
        val others   = objects("sales/").filterNot(o => orders.contains(o) || metadata.contains(o))
        others.exists(_.key.contains("/data/")) shouldBe true
        others.exists(_.key.contains("/log/")) shouldBe true
        def isRefused(body: => Any): Unit =
          intercept[Exception](body).getMessage shouldContain "AccessDenied"
        others.foreach(o => isRefused(store.get(o)))
        isRefused(store.list(ObjectUri("lake", "sales/"), true).toSeq)
        isRefused(store.list(ObjectUri("lake", orders.head.key), true).toSeq)
        isRefused(store.put(orders.head, Array[Byte](1)))
        isRefused(store.delete(orders.head))

        // Clients that have nothing but what the catalog gave them
        val uni = IcebergRestCatalog(
          IcebergRestConfig(s"http://localhost:${port}/iceberg")
            .withWarehouse("sales")
            .withVendedCredentials
            .withBearerToken(keyOf("eva"))
        )
        def readWithSession(read: => Seq[Any], rows: Seq[Any]): Unit =
          val n = iam.requests.size
          read shouldBe rows
          val reads = iam
            .requests
            .asScala
            .toSeq
            .drop(n)
            .filter(r => r.who == "wvlet-eva" && r.allowed && r.resource.contains("/data/"))
          reads.nonEmpty shouldBe true
        readWithSession(
          uni
            .dataset(IcebergTableId(IcebergNamespace(Seq("main")), "orders"))
            .readRows()
            .map(_("id").toString)
            .toSeq
            .sorted,
          Seq("1", "2")
        )
        Control.withResource(DriverManager.getConnection("jdbc:duckdb:")) { duck =>
          val s = duck.createStatement()
          s.execute("install iceberg")
          s.execute("load iceberg")
          s.execute(
            s"attach 'sales' as ice (type iceberg, endpoint 'http://localhost:${port}/iceberg', " +
              s"token '${keyOf("eva")}')"
          )
          readWithSession(
            {
              val rs = s.executeQuery("select id from ice.main.orders order by id")
              Iterator.continually(rs).takeWhile(_.next()).map(_.getString(1)).toList
            },
            Seq("1", "2")
          )
        }

        // More files than a policy can name
        for i <- 3 to 30 do
          sql(port, s"from [[${i}]] as r(id) append to sales.main.orders")
        val (many, why) = load(port, "orders")
        many shouldBe 200
        why.keySet shouldBe Set(IcebergHttpApi.NoCredentials)
        why(IcebergHttpApi.NoCredentials) shouldContain "rewrite_files"
        // STS refuses: no keys of the server instead
        sql(port, "from [[2]] as r(id) save to sales.main.orders")
        Files.writeString(
          settings.resolve("databases.json"),
          withRole.replace("role/clients", "role/other")
        )
        val (_, refused) = load(port, "orders")
        refused.keySet shouldBe Set(IcebergHttpApi.NoCredentials)
      }
  }

end IcebergCredentialsTest
