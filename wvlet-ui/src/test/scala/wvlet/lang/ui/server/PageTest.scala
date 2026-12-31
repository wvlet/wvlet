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

class PageTest extends UniTest:

  test("should read back the hash of each screen") {
    Seq(
      Page.Pulse,
      Page.Agents(Some("a/b c")),
      Page.Console(Some("100%")),
      Page.Queues(Some("j1"), history = true),
      Page.Cluster(Some("q")),
      Page.Machines(Some(MonitorSelection.Task("t/1"))),
      Page.Audit
    ).foreach(p => Page.parse(p.hash) shouldBe p)
  }

  test("should open the screen of a damaged link without a selection") {
    Page.parse("#/q/100%") shouldBe Page.Console(None)
    Page.parse("#/agents/%") shouldBe Page.Agents(None)
    Page.parse("#/queues/history/%E0%A4") shouldBe Page.Queues(None, history = true)
    Page.parse("#/machines/task/%") shouldBe Page.Machines(None)
    Page.parse("#/machines/change/%") shouldBe Page.Machines(None)
    AccessObject.fromKey("table/100%") shouldBe None
  }

end PageTest
