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
import wvlet.lang.engine.catalog.RemoteFiles
import wvlet.uni.test.UniTest

/** The tables of a Unity Catalog, read through its Iceberg REST endpoint */
class UnityTablesTest extends UniTest:
  private val fake = FakeIcebergRest()

  override def afterAll: Unit = fake.close()

  private def connector(catalog: Option[String], properties: Seq[(String, Any)]): ConnectorConfig =
    ConnectorConfig(
      name = "uc",
      `type` = "unity",
      catalog = catalog,
      schema = Some("sales"),
      properties = Map[String, Any]("uri" -> fake.unityUri) ++ properties
    )

  private def withCatalog[A](properties: (String, Any)*)(body: HostedCatalog => A): A =
    withNamed("main", properties*)(body)

  private def withNamed[A](catalog: String, properties: (String, Any)*)(
      body: HostedCatalog => A
  ): A =
    val c = HostedCatalog.of(connector(Some(catalog), properties))
    try body(c)
    finally c.close()

  private def fresh(): Unit =
    fake.reset()
    RemoteFiles.clear()

  private def fails(code: StatusCode)(body: => Any): String =
    val e = intercept[WvletLangException](body)
    if e.statusCode != code then
      fail(s"Expected ${code}, but got ${e.statusCode}: ${e.getMessage}")
    e.getMessage

  test("should list schemas and tables, and read a table that keeps Iceberg metadata") {
    fresh()
    withCatalog() { c =>
      fake.requests.size shouldBe 0
      c.schemas shouldBe Seq("sales")
      c.tables("sales").toSet shouldBe Set("orders", "plain", "csv", "late", "v", "v2")
      c.find("sales", "orders", "orders").get.schema.fields.map(_.name) shouldBe Seq("id", "place")
      c.columns("sales", "orders").get.names shouldBe Seq("id", "place")
      fake.s3Keys.forall(_.startsWith("VENDED")) shouldBe true
    }
  }

  test("should say why other tables can't be read") {
    fresh()
    withCatalog() { c =>
      fails(StatusCode.NOT_IMPLEMENTED)(c.find("sales", "plain", "t")) shouldContain "UniForm"
      fails(StatusCode.NOT_IMPLEMENTED)(c.columns("sales", "csv")) shouldContain "CSV"
      fails(StatusCode.NOT_IMPLEMENTED)(c.find("sales", "v", "t")) shouldContain "VIEW"
      fails(StatusCode.NOT_IMPLEMENTED)(c.find("sales", "v2", "t")) shouldContain "a VIEW"
      c.find("sales", "nope", "t") shouldBe None
      // A server may refuse a table that isn't Iceberg instead of not finding it
      fake.errors = Map("/tables/plain" -> (400, "not an Iceberg table"))
      fails(StatusCode.NOT_IMPLEMENTED)(c.find("sales", "plain", "t")) shouldContain "UniForm"
      fake.errors = Map("/tables/orders" -> (500, "down"))
      fails(StatusCode.QUERY_EXECUTION_FAILURE)(c.find("sales", "orders", "t")) shouldContain "down"
    }
  }

  test("should ask the catalog once about a table without Iceberg metadata yet") {
    fresh()
    withCatalog() { c =>
      fails(StatusCode.QUERY_EXECUTION_FAILURE)(c.find("sales", "late", "t")) shouldContain "yet"
      fake.count("/tables/main.sales.late") shouldBe 1
    }
  }

  test("should keep the first error when the catalog can't explain it") {
    fresh()
    fake.errors = Map("/tables/orders" -> (500, "down"), "main.sales.orders" -> (403, "refused"))
    withCatalog() { c =>
      fails(StatusCode.QUERY_EXECUTION_FAILURE)(c.find("sales", "orders", "t")) shouldContain "down"
    }
  }

  test("should not suggest a property it doesn't have when no credentials are given") {
    fresh()
    fake.vend = false
    withCatalog() { c =>
      fails(StatusCode.UNAUTHENTICATED)(c.find("sales", "orders", "t")) shouldNotContain
        "storageCredentials"
    }
  }

  test("should tell a wrong catalog, a wrong schema, and a refused request apart") {
    fresh()
    withNamed("nope") { c =>
      fails(StatusCode.CATALOG_NOT_FOUND)(c.schemas) shouldContain "nope"
      fails(StatusCode.CATALOG_NOT_FOUND)(c.find("sales", "orders", "t")) shouldContain
        "icebergPath"
    }
    withCatalog()(c => fails(StatusCode.SCHEMA_NOT_FOUND)(c.tables("nope")) shouldContain "uc.nope")
    fake.authorization = Some("Bearer other")
    withCatalog("auth" -> "token", "token" -> "t0ken-value") { c =>
      fails(StatusCode.PERMISSION_DENIED)(c.schemas) shouldNotContain "t0ken"
      fails(StatusCode.PERMISSION_DENIED)(c.find("sales", "orders", "t")) shouldNotContain "t0ken"
    }
  }

  test("should authenticate with a token and with OAuth2") {
    fresh()
    fake.authorization = Some("Bearer t0ken")
    withCatalog("auth" -> "token", "token" -> "t0ken")(
      _.find("sales", "orders", "t").isDefined shouldBe true
    )
    fake.authorization = Some("Bearer issued")
    fake.clients = Map("me" -> "s3cret")
    withCatalog("auth" -> "oauth2", "clientId" -> "me", "clientSecret" -> "s3cret") { c =>
      c.schemas shouldBe Seq("sales")
      c.find("sales", "orders", "t").isDefined shouldBe true
    }
  }

  test("should reject settings that don't fit together") {
    def invalid(catalog: Option[String], properties: (String, Any)*) =
      fails(StatusCode.INVALID_ARGUMENT)(HostedCatalog.of(connector(catalog, properties)))
    invalid(None) shouldContain "catalog"
    invalid(Some("main"), "warehouse" -> "x") shouldContain "warehouse"
    invalid(Some("main"), "auth" -> "sigv4") shouldContain "oauth2"
    invalid(Some("main"), "clientId" -> "x") shouldContain "auth: oauth2"
  }

end UnityTablesTest
