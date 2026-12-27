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
package wvlet.lang.compiler

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.uni.test.UniTest

class WvletHomeTest extends UniTest:

  test("should be .wvlet in the user's home without a value") {
    WvletHome.resolve(None, "/home/a") shouldBe "/home/a/.wvlet"
    WvletHome.resolve(Some(""), "/home/a") shouldBe "/home/a/.wvlet"
    WvletHome.resolve(Some(" "), "/home/a") shouldBe "/home/a/.wvlet"
  }

  test("should be the folder that WVLET_HOME names") {
    WvletHome.resolve(Some("/srv/wvlet"), "/home/a") shouldBe "/srv/wvlet"
    WvletHome.resolve(Some("/srv/wvlet/"), "/home/a") shouldBe "/srv/wvlet"
  }

  test("should refuse a relative path, which would follow the work folder") {
    Seq("conf", "./.wvlet", "~/wvlet").foreach { v =>
      val e = intercept[WvletLangException](WvletHome.resolve(Some(v), "/home/a"))
      e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
      e.getMessage shouldContain s"WVLET_HOME must be an absolute path, but is '${v}'"
    }
  }

end WvletHomeTest
