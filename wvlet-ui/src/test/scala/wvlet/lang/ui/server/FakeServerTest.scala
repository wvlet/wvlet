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
package wvlet.lang.ui.server

import wvlet.uni.test.UniTest

import scala.concurrent.Future
import scala.scalajs.concurrent.JSExecutionContext.Implicits.queue
import scala.scalajs.js

class FakeServerTest extends UniTest:
  test("should be gone after a body that throws before it returns a future") {
    val window   = js.Dynamic.global.window
    val original = window.fetch
    FakeServer
      .use { case _ =>
        Future.successful("{}")
      }(throw IllegalStateException("failed"))
      .failed
      .map { e =>
        e.getMessage shouldBe "failed"
        (window.fetch eq original) shouldBe true
      }
  }

end FakeServerTest
