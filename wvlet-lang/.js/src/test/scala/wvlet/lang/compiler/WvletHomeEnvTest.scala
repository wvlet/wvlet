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

import wvlet.lang.catalog.Profile
import wvlet.uni.io.FileSystem
import wvlet.uni.test.UniTest

import scala.scalajs.js

class WvletHomeEnvTest extends UniTest:
  private val env = js.Dynamic.global.process.env.asInstanceOf[js.Dictionary[String]]

  test("should read the profiles of WVLET_HOME") {
    val home = FileSystem.createTempDirectory("wvlet-home")
    try
      FileSystem.writeString(
        home / "profiles.json",
        """{"profiles": [{"name": "moved", "connectors": [{"name": "d", "type": "duckdb"}]}]}"""
      )
      val before = env.get(WvletHome.EnvName)
      env(WvletHome.EnvName) = home.path
      try
        WvletHome.path shouldBe home.path
        Profile.requireProfile("moved").name shouldBe "moved"
      finally
        env.remove(WvletHome.EnvName)
        before.foreach(env(WvletHome.EnvName) = _)
    finally
      FileSystem.deleteRecursively(home)
  }

  test("should read the variables of a profile") {
    val dir = FileSystem.createTempDirectory("wvlet-profile")
    try
      FileSystem.writeString(
        dir / "profiles.json",
        """{"profiles": [{"name": "p", "connectors": [
          |{"name": "t", "type": "trino", "host": "h", "user": "${WVLET_TEST_USER}", "password": "${WVLET_TEST_EMPTY}"}
          |]}]}""".stripMargin
      )
      env("WVLET_TEST_USER") = "alice"
      env("WVLET_TEST_EMPTY") = ""
      try
        val connector = Profile.requireProfile("p", dir.path).connectors.head
        connector.user shouldBe Some("alice")
        connector.password shouldBe Some("")
      finally
        env.remove("WVLET_TEST_USER")
        env.remove("WVLET_TEST_EMPTY")
    finally
      FileSystem.deleteRecursively(dir)
  }

end WvletHomeEnvTest
