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
package wvlet.lang.engine.catalog.hosted

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.engine.catalog.ParquetSource
import wvlet.lang.engine.catalog.RemoteFiles
import wvlet.lang.engine.catalog.S3Settings
import wvlet.uni.cloud.AwsCredentials
import wvlet.uni.cloud.AwsCredentialsProvider
import wvlet.uni.cloud.iceberg.IcebergRestCatalog
import wvlet.uni.cloud.iceberg.IcebergRestConfig
import wvlet.uni.test.UniTest

import scala.jdk.CollectionConverters.*

/** Requests to an Iceberg REST catalog, and the credentials that its tables are read with */
class IcebergRestTablesTest extends UniTest:
  private val fake = FakeIcebergRest()

  override def afterAll: Unit = fake.close()

  private def fresh(): Unit =
    fake.reset()
    RemoteFiles.clear()

  private def connector(properties: (String, Any)*): ConnectorConfig = ConnectorConfig(
    name = "lake",
    `type` = "iceberg_rest",
    schema = Some("sales"),
    properties = Map[String, Any]("uri" -> fake.uri) ++ properties
  )

  private def withCatalog[A](properties: (String, Any)*)(body: HostedCatalog => A): A =
    val c = HostedCatalog.of(connector(properties*))
    try body(c)
    finally c.close()

  private def orders(c: HostedCatalog): ParquetSource = c.find("sales", "orders", "orders").get

  private def fails(code: StatusCode)(body: => Any): String =
    val e = intercept[WvletLangException](body)
    if e.statusCode != code then
      fail(s"Expected ${code}, but got ${e.statusCode}: ${e.getMessage}")
    e.getMessage

  test("should send no request until a table is asked for") {
    fresh()
    withCatalog()(_ => fake.requests.size shouldBe 0)
  }

  test("should list schemas over several pages, and tables") {
    fresh()
    withCatalog() { c =>
      c.schemas shouldBe Seq("sales", "web")
      c.tables("sales") shouldBe Seq("orders")
      fails(StatusCode.SCHEMA_NOT_FOUND)(c.tables("nope")) shouldContain "lake.nope"
      c.find("sales", "nope", "nope") shouldBe None
    }
  }

  test("should read a table with vended credentials only") {
    fresh()
    withCatalog() { c =>
      val t = orders(c)
      t.schema.fields.map(_.name) shouldBe Seq("id", "place")
      t.path shouldBe "s3://bucket/orders/metadata/v3.metadata.json"
      fake.s3Keys shouldBe Set("VENDED1")
      fake
        .requests
        .asScala
        .find(_.path.endsWith("/orders"))
        .flatMap(_.headers.get("x-iceberg-access-delegation")) shouldBe Some("vended-credentials")
      t.toString shouldNotContain "vended-se"
      t.toString shouldNotContain "VENDED"
    }
  }

  test("should keep a scan with vended credentials out of fragments") {
    fresh()
    withCatalog() { c =>
      val t     = orders(c)
      val query = t.forQuery(true, true)
      query.schema.fields.size shouldBe 2
      query.s3.credentials.isDefined shouldBe true
      query.descriptor shouldBe None
      // Without them, the same table goes to workers
      val public = ParquetSource("orders", t.path, s3 = t.s3.noCredentials().withAnonymous(true))
      public.forQuery(true, true).descriptor.isDefined shouldBe true
    }
  }

  test("should fail when the catalog vends no credentials") {
    fresh()
    fake.vend = false
    withCatalog() { c =>
      fails(StatusCode.UNAUTHENTICATED)(orders(c)) shouldContain "storageCredentials: aws"
    }
    fake.s3.requests.size shouldBe 0
  }

  test("should fetch credentials again before they expire") {
    fresh()
    val hour   = 3600 * 1000L
    var now    = 1000 * hour
    val client = IcebergRestCatalog(IcebergRestConfig().withUri(fake.uri).withVendedCredentials)
    fake.expiresAt = Some(now + hour)
    val c = IcebergRestTables(
      "lake",
      "sales",
      client,
      vended = true,
      ownCredentials = None,
      s3 = S3Settings.default,
      clock = () => now
    )
    try
      val provider = wvlet.lang.engine.catalog.S3Credentials.provider(orders(c).s3.credentials.get)
      def key      = provider.credentials.get.accessKeyId
      key shouldBe "VENDED1"
      now += hour - VendedCredentials.MarginMillis - 1
      key shouldBe "VENDED1"
      now += 1
      fake.expiresAt = Some(now + hour)
      key shouldBe "VENDED2"
      // A catalog that is down for a moment doesn't stop a scan whose credentials still work
      now += hour - VendedCredentials.MarginMillis
      fake.errors = Map("/orders" -> (500, "down"))
      key shouldBe "VENDED2"
      // It isn't asked again for every request meanwhile
      val asked = fake.requests.size
      key shouldBe "VENDED2"
      fake.requests.size shouldBe asked
      now += VendedCredentials.RetryMillis
      // Rights that were taken away do
      fake.errors = Map("/orders" -> (403, "revoked"))
      fails(StatusCode.PERMISSION_DENIED)(key)
      // Nor are expired ones used
      fake.errors = Map("/orders" -> (500, "down"))
      now += hour
      fails(StatusCode.QUERY_EXECUTION_FAILURE)(key)
      fake.errors = Map.empty
      fake.vend = false
      fails(StatusCode.UNAUTHENTICATED)(key)
    finally
      c.close()
    end try
  }

  test("should authenticate with a token and with OAuth2") {
    fresh()
    fake.authorization = Some("Bearer t0ken")
    withCatalog("auth" -> "token", "token" -> "t0ken")(_.schemas.size shouldBe 2)
    fake.authorization = Some("Bearer issued")
    fake.clients = Map("me" -> "s3cret")
    withCatalog("auth" -> "oauth2", "clientId" -> "me", "clientSecret" -> "s3cret")(
      _.schemas.size shouldBe 2
    )
  }

  test("should sign requests with SigV4, and reads with the same credentials when asked to") {
    fresh()
    val keys   = AwsCredentialsProvider.static(AwsCredentials("OWNKEY", "own-secret"))
    val client = IcebergRestCatalog(
      IcebergRestConfig().withUri(fake.uri).withSigV4("us-east-1", "glue", keys)
    )
    fake.vend = false
    val c = IcebergRestTables(
      "lake",
      "sales",
      client,
      vended = false,
      ownCredentials = Some(keys),
      s3 = S3Settings.default.withEndpoint(fake.s3.url).withPathStyle(true).withRegion("us-east-1")
    )
    try
      orders(c).schema.fields.size shouldBe 2
      val signed = fake.requests.asScala.map(_.headers("authorization")).toSeq
      signed.forall(_.startsWith("AWS4-HMAC-SHA256 Credential=OWNKEY/")) shouldBe true
      signed.forall(_.contains("/us-east-1/glue/aws4_request")) shouldBe true
      fake.s3Keys shouldBe Set("OWNKEY")
    finally
      c.close()
  }

  test("should not send own credentials to an endpoint that the catalog names") {
    fresh()
    withCatalog("storageCredentials" -> "aws") { c =>
      val s3 = orders(c).s3
      s3.endpoint shouldBe None
      s3.credentials shouldBe None
    }
  }

  test("should read with own credentials by the path style that the catalog names, as it writes") {
    fresh()
    fake.vend = false
    withCatalog("storageCredentials" -> "aws")(c => orders(c).s3.pathStyle shouldBe false)
    fake.tableConfig = Map("s3.path-style-access" -> "true")
    withCatalog("storageCredentials" -> "aws")(c => orders(c).s3.pathStyle shouldBe true)
  }

  test("should reject a plain http endpoint of another machine") {
    fresh()
    fake.endpoint = "http://storage.example.com"
    withCatalog()(c => fails(StatusCode.NOT_IMPLEMENTED)(orders(c)) shouldContain "https")
  }

  test("should reject tables outside S3") {
    fresh()
    fake.otherTables = Map("g" -> "gs://bucket/g/metadata/v1.metadata.json")
    withCatalog() { c =>
      fails(StatusCode.NOT_IMPLEMENTED)(c.find("sales", "g", "g")) shouldContain "gs://"
    }
  }

  test("should tell a refused request, a wrong address, and a server that is down apart") {
    fresh()
    fake.authorization = Some("Bearer other")
    withCatalog("auth" -> "token", "token" -> "t0ken") { c =>
      // The server quotes the token, and the message doesn't
      val m = fails(StatusCode.PERMISSION_DENIED)(orders(c))
      m shouldContain "***"
      m shouldNotContain "t0ken"
    }
    fake.authorization = None
    withCatalog("uri" -> s"${fake.uri}/nope")(c => fails(StatusCode.CATALOG_NOT_FOUND)(orders(c)))
    withCatalog("uri" -> "http://localhost:1/x")(c =>
      fails(StatusCode.QUERY_EXECUTION_FAILURE)(orders(c)) shouldContain "can't be reached"
    )
  }

  test("should hide a secret that a message quotes in part, and issued tokens") {
    val jwt = s"eyJhbGciOi${"x" * 900}"
    MessageSecrets.hide(s"no: ${jwt.take(300)}...", Seq(jwt)) shouldBe "no: ***"
    MessageSecrets.hide(s"no: ${jwt} ends", Seq(jwt)) shouldBe "no: *** ends"
    MessageSecrets.hide("not authorized: Bearer issued-by-oauth", Nil) shouldBe
      "not authorized: Bearer ***"
    MessageSecrets.hide("table sales.orders", Seq(jwt)) shouldBe "table sales.orders"
  }

  test("should read a table in the region that the catalog sends, not that of the catalog") {
    fresh()
    fake.region = "eu-west-1"
    val c = IcebergRestTables(
      "lake",
      "sales",
      IcebergRestCatalog(IcebergRestConfig().withUri(fake.uri).withVendedCredentials),
      vended = true,
      ownCredentials = None,
      s3 = S3Settings.default,
      signingRegion = Some("us-east-1")
    )
    try orders(c).s3.region shouldBe Some("eu-west-1")
    finally c.close()
  }

  test("should reject settings that don't fit together, without quoting their values") {
    def invalid(properties: (String, Any)*) =
      fails(StatusCode.INVALID_ARGUMENT)(HostedCatalog.of(connector(properties*)))
    invalid("role_arn" -> "arn:secret") shouldContain "role_arn"
    invalid("role_arn" -> "arn:secret") shouldNotContain "arn:secret"
    invalid("token" -> "s3cret") shouldContain "auth: token"
    invalid("auth" -> "s3cret") shouldNotContain "s3cret"
    invalid("auth" -> "sigv4") shouldContain "region"
    invalid("auth" -> "sigv4", "region" -> "us-east-1", "externalId" -> "x") shouldContain "roleArn"
    invalid("s3Anonymous" -> true) shouldContain "storageCredentials"
    invalid("uri" -> "ftp://x") shouldContain "uri"
    // A token is never sent over plain http
    invalid("uri" -> "http://catalog.example.com", "auth" -> "token", "token" -> "s3cret").contains(
      "s3cret"
    ) shouldBe false
  }

end IcebergRestTablesTest
