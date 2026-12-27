package wvlet.lang.server

import wvlet.uni.http.Request
import wvlet.uni.test.UniTest

class CrossSiteRequestsTest extends UniTest:

  private val allowed = Seq("wvlet.example.com", "*.internal.example")

  private def refuses(host: String, headers: (String, String)*): Boolean =
    val request =
      headers.foldLeft(Request.post("/v1/statement").addHeader("Host", host)) {
        case (r, (name, value)) =>
          r.addHeader(name, value)
      }
    CrossSiteRequests.isCrossSite(request, allowed)

  test("compare the Origin with the Host, whatever the case and the default port") {
    refuses("wvlet.test", "Origin" -> "https://wvlet.test") shouldBe false
    refuses("Wvlet.test:443", "Origin" -> "https://wvlet.TEST") shouldBe false
    refuses("wvlet.test:80", "Origin" -> "http://wvlet.test") shouldBe false
    refuses("[::1]:9090", "Origin" -> "http://[::1]:9090") shouldBe false
    refuses("my_server:9090", "Origin" -> "http://my_server:9090") shouldBe false
    refuses("my_server:9090", "Origin" -> "http://my_server") shouldBe true
    refuses("my_server:9090", "Origin" -> "null") shouldBe true
    refuses("wvlet.test:9090", "Origin" -> "http://wvlet.test") shouldBe true
    refuses("wvlet.test", "Origin" -> "https://evil-wvlet.test") shouldBe true
    refuses("wvlet.test", "Origin" -> "") shouldBe true
  }

  test("accept the names of --allowed-host behind a proxy that sends another Host") {
    val host = "127.0.0.1:9090"
    refuses(host, "Origin" -> "https://wvlet.example.com") shouldBe false
    refuses(host, "Origin" -> "http://Wvlet.example.com:8443") shouldBe false
    refuses(host, "Origin" -> "https://a.internal.example") shouldBe false
    refuses(host, "Origin" -> "https://a_b.internal.example:8443") shouldBe false
    refuses(host, "Origin" -> "https://wvlet.example.com@evil.example") shouldBe true
    refuses(host, "Origin" -> "https://internal.example") shouldBe true
    refuses(host, "Origin" -> "https://evilinternal.example") shouldBe true
    refuses(host, "Origin" -> "https://wvlet.example.com.evil.example") shouldBe true
  }

  test("believe the browser's Sec-Fetch-Site before the Origin") {
    refuses(
      "127.0.0.1:9090",
      "Origin"         -> "https://other.example",
      "Sec-Fetch-Site" -> "same-origin"
    ) shouldBe false
    refuses(
      "wvlet.example.com",
      "Origin"         -> "https://wvlet.example.com",
      "Sec-Fetch-Site" -> "same-site"
    ) shouldBe true
  }

end CrossSiteRequestsTest
