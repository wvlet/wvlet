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

import scala.scalanative.posix.stdlib
import scala.scalanative.unsafe.*

class WvletHomeEnvTest extends UniTest:
  private val name = c"WVLET_HOME"

  test("should read the profiles of WVLET_HOME") {
    val home = FileSystem.createTempDirectory("wvlet-home")
    try
      FileSystem.writeString(
        home / "profiles.json",
        """{"profiles": [{"name": "moved", "connectors": [{"name": "d", "type": "duckdb"}]}]}"""
      )
      val before = sys.env.get(WvletHome.EnvName)
      Zone.acquire { implicit z =>
        stdlib.setenv(name, toCString(home.path), 1)
      }
      try
        WvletHome.path shouldBe home.path
        Profile.requireProfile("moved").name shouldBe "moved"
      finally
        before match
          case Some(v) =>
            Zone.acquire { implicit z =>
              stdlib.setenv(name, toCString(v), 1)
            }
          case None =>
            stdlib.unsetenv(name)
    finally
      FileSystem.deleteRecursively(home)
  }

end WvletHomeEnvTest
