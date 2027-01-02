package wvlet.lang.runner.connector.trino

import wvlet.lang.catalog.Profile
import wvlet.lang.runner.FlowDocExamples

class FlowDocExamplesTrinoTest extends FlowDocExamples:
  private lazy val server = TestTrinoServer().withMemoryPlugin

  override protected lazy val profile: Profile = server.profile

  // Trino reads no local files
  override protected def compiledOnly: List[String] = "'data.csv'" :: super.compiledOnly

  override def afterAll: Unit =
    try super.afterAll
    finally server.close()
