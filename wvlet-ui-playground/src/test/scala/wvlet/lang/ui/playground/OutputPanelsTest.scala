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
package wvlet.lang.ui.playground

import wvlet.uni.test.UniTest

/** Which panels are open, and what is saved */
class OutputPanelsTest extends UniTest:
  import OutputTab.*

  private val codec = OutputPanels.codec

  test("should save and restore the open panels") {
    Seq(Set.empty[OutputTab], Set(Translation), Set(Docs, LogicalPlan)).foreach { s =>
      codec.decode(codec.encode(s)) shouldBe Some(s)
    }
    codec.encode(Set(Docs, LogicalPlan)) shouldBe "LogicalPlan,Docs"
  }

  test("should skip unknown names in a saved layout") {
    codec.decode("LogicalPlan,Removed") shouldBe Some(Set(LogicalPlan))
    codec.decode("Removed") shouldBe None
  }

  test("should start with the tab saved before several panels could be open") {
    OutputPanels.fromSavedTab(Some("Lineage")) shouldBe Set(Lineage)
    OutputPanels.fromSavedTab(Some("Removed")) shouldBe OutputPanels.default
    OutputPanels.fromSavedTab(None) shouldBe OutputPanels.default
  }

  test("should take away only a Debug panel that opened by itself") {
    val auto = OutputPanels(Set(Translation)).withDebugBlocks(true)
    auto.isOpen(Debug) shouldBe true
    auto.picked shouldBe Set(Translation)
    auto.withDebugBlocks(false) shouldBe OutputPanels(Set(Translation))

    val picked = OutputPanels(Set(Translation)).open(Debug).withDebugBlocks(true)
    picked.withDebugBlocks(false).isOpen(Debug) shouldBe true
  }

  test("should close a panel however it opened") {
    OutputPanels(Set(Translation)).withDebugBlocks(true).close(Debug).isOpen(Debug) shouldBe false
    OutputPanels(Set(Translation, Debug)).close(Debug) shouldBe OutputPanels(Set(Translation))
    OutputPanels(Set(Translation), autoDebug = true).close(Translation).isOpen(Debug) shouldBe true
  }

end OutputPanelsTest
