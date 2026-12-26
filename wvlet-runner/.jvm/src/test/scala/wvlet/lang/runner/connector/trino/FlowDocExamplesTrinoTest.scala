package wvlet.lang.runner.connector.trino

import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.catalog.Profile
import wvlet.lang.runner.FlowDocExamples

class FlowDocExamplesTrinoTest extends FlowDocExamples:
  private lazy val server = TestTrinoServer().withCustomMemoryPlugin

  override protected lazy val profile: Profile = Profile(
    name = s"local-trino@${server.address}",
    connectors = Seq(
      ConnectorConfig(
        name = "trino",
        `type` = "trino",
        user = Some("test"),
        password = Some(""),
        host = Some(server.address),
        catalog = Some("memory"),
        schema = Some("main"),
        properties = Map("useSSL" -> false)
      )
    )
  )

  // Trino reads no local files
  override protected def compiledOnly: List[String] = "'data.csv'" :: super.compiledOnly

  override def afterAll: Unit =
    try super.afterAll
    finally server.close()
