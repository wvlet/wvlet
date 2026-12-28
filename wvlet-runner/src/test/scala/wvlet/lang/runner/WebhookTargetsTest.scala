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
package wvlet.lang.runner

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.uni.test.UniTest

class WebhookTargetsTest extends UniTest:
  private def fails(code: StatusCode)(body: => Any): WvletLangException =
    val e = intercept[WvletLangException](body)
    e.statusCode shouldBe code
    e

  private val targets = WebhookTargets.listed(
    Seq(
      "https://hooks.example.com/wvlet/",
      "https://chat.example.com/hooks/a1b2",
      "https://chat.example.com/send?key=k1",
      "http://10.0.0.5:8080/alerts",
      "http://localhost:9000/"
    )
  )

  test("post to a listed URL, or under one that ends with a slash") {
    Seq(
      "https://hooks.example.com/wvlet/",
      "https://hooks.example.com/wvlet/daily?channel=x",
      "HTTPS://Hooks.example.com:443/wvlet/daily",
      "https://chat.example.com/hooks/a1b2",
      "https://chat.example.com/send?key=k1",
      "http://10.0.0.5:8080/alerts",
      "http://localhost:9000/hook"
    ).foreach(u => targets.check(u) shouldNotBe "")
    // The request goes to the URL as it was compared
    targets.check("HTTPS://Hooks.example.com:443/wvlet/daily?channel=x") shouldBe
      "https://hooks.example.com/wvlet/daily?channel=x"
    WebhookTargets.Open.check("http://any.example/x") shouldBe "http://any.example/x"
  }

  test("refuse every other URL, and name the setting") {
    Seq(
      "https://hooks.example.com/",
      "https://hooks.example.com/wvletx",
      "http://hooks.example.com/wvlet/daily",
      "https://hooks.example.com:8443/wvlet/daily",
      "https://hooks.example.com.evil.example/wvlet/daily",
      "https://chat.example.com/hooks/a1b2/more",
      "https://chat.example.com/hooks/a1b2?x=1",
      "https://chat.example.com/send",
      "https://chat.example.com/send?key=k2",
      "http://10.0.0.5/alerts",
      "http://127.0.0.1:9000/hook",
      "http://169.254.169.254/latest/meta-data"
    ).foreach { u =>
      fails(StatusCode.PERMISSION_DENIED)(targets.check(u)).getMessage shouldContain "allowWebhooks"
    }
    // Text that two readers could take for different URLs
    Seq(
      "https://hooks.example.com@evil.example/wvlet/",
      "https://evil.example\\@hooks.example.com/wvlet/",
      "https://hooks.example.com/wvlet/../admin",
      "https://hooks.example.com/wvlet/%2e%2e/admin",
      "https://hooks.example.com/wvlet/x?f={a}",
      "hooks.example.com/wvlet/"
    ).foreach(u => fails(StatusCode.PERMISSION_DENIED)(targets.check(u)))
    fails(StatusCode.PERMISSION_DENIED)(
      WebhookTargets.listed(Nil).check("https://hooks.example.com/wvlet/")
    )
  }

  test("keep the query string of a refused URL out of the message") {
    fails(StatusCode.PERMISSION_DENIED)(targets.check("https://chat.example.com/send?key=secret1"))
      .getMessage
      .contains("secret1") shouldBe false
  }

  test("keep the secrets of URLs out of errors and logs") {
    fails(StatusCode.PERMISSION_DENIED)(
      targets.check("https://hooks.example.com/wvlet/x?key=secret1&f={a}")
    ).getMessage.contains("secret1") shouldBe false
    WebhookTargets.listed(Seq("https://chat.example.com/hooks/a1b2")).toString shouldBe
      "https://chat.example.com"
  }

  test("take only targets that can't lead elsewhere") {
    Seq(
      "http://hooks.example.com/wvlet/",
      "s3://bucket/hooks/",
      "https://hooks.example.com/*",
      "https://hooks.example.com/wvlet/?key=1",
      "https://user:pw@hooks.example.com/",
      "https://hooks.example.com",
      "https://hooks.example.com?key=1",
      "https://hooks_1.example.com/wvlet/",
      "hooks.example.com"
    ).foreach(u => fails(StatusCode.INVALID_ARGUMENT)(WebhookTargets.listed(Seq(u))))
  }

end WebhookTargetsTest
