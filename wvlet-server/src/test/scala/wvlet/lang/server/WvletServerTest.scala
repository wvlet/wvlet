package wvlet.lang.server

import wvlet.lang.BuildInfo
import wvlet.lang.api.v1.frontend.FrontendRPC
import wvlet.lang.test.WvletDITest

class WvletServerTest extends WvletDITest:

  initDesign:
    _.add(WvletServer.testDesign)

  test("launch server") {
    val client = dep[FrontendRPC.RPCSyncClient]
    val status = client.FrontendApi.status
    status.version shouldBe BuildInfo.version
  }

  test("give the default connector the TPC-H tables with --tpch") {
    val profile = WvletServer.profileOf(WvletServerConfig(prepareTPCH = true))
    profile.defaultEngine.`type` shouldBe "wvlet"
    profile.defaultEngine.properties.get("prepareTPCH") shouldBe Some(true)
    WvletServer.profileOf(WvletServerConfig()).defaultEngine.properties.get("prepareTPCH") shouldBe
      None
  }

  test("set the query queue limits from the server options") {
    val c =
      WvletServerConfig(maxRunningQueries = Some(3), maxQueuedQueries = Some(10)).queryManagerConfig
    c.maxRunningQueries shouldBe 3
    c.maxQueuedQueries shouldBe 10
    WvletServerConfig().queryManagerConfig shouldBe QueryManagerConfig()
  }

end WvletServerTest
