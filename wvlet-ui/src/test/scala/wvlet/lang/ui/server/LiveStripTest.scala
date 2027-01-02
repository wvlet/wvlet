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

import wvlet.uni.dom.DomRenderer
import wvlet.uni.test.UniTest

import scala.concurrent.Future
import scala.scalajs.concurrent.JSExecutionContext.Implicits.queue

class LiveStripTest extends UniTest:

  test("should tell why an action failed, not that the server is offline") {
    FakeServer.use { case _ =>
      Future.successful((403, """{"message":"No usage on project a"}"""))
    } {
      val live            = LiveData(ServerConnection())
      val (node, unmount) = DomRenderer.renderToNode("live-strip", LiveStrip(live))
      live.resume("r1")
      FakeServer
        .afterMillis(200)
        .map { _ =>
          live.error.get shouldBe None
          node.textContent shouldContain "No usage on project a"
          node.textContent.contains("OFFLINE") shouldBe false
        }
        .andThen { case _ =>
          unmount.cancel
          node.parentNode.removeChild(node)
        }
    }
  }

end LiveStripTest
