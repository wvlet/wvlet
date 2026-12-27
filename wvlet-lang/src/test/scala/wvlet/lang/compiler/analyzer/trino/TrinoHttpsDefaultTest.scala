package wvlet.lang.compiler.analyzer.trino

import wvlet.lang.catalog.ConnectorConfig
import wvlet.uni.test.UniTest

class TrinoHttpsDefaultTest extends UniTest:
  private val trino = ConnectorConfig(name = "trino", `type` = "trino")

  test("use HTTPS when the connector doesn't say") {
    TrinoConfig.useHttpsOf(trino) shouldBe true
  }

  test("use HTTP when the connector sets useHttps to false") {
    TrinoConfig.useHttpsOf(trino.withUseHttps(false)) shouldBe false
  }

  test("read the legacy useSSL property") {
    TrinoConfig.useHttpsOf(trino.copy(properties = Map("useSSL" -> "false"))) shouldBe false
  }

  test("prefer useHttps over the useSSL property") {
    TrinoConfig.useHttpsOf(
      trino.withUseHttps(true).copy(properties = Map("useSSL" -> false))
    ) shouldBe true
  }
