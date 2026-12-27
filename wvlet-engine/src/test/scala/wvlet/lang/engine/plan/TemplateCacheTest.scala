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
package wvlet.lang.engine.plan

import wvlet.uni.test.UniTest

class TemplateCacheTest extends UniTest:
  test("should keep a bounded number of parsed templates, the last used ones") {
    def fill(from: Int, until: Int): Unit = (from until until).foreach(i =>
      Binder.parsedTemplate(s"x + ${i} + 1")
    )
    val used   = Binder.parsedTemplate("x + 1")
    val unused = Binder.parsedTemplate("x + 2")
    fill(0, Binder.MaxTemplates / 2)
    Binder.parsedTemplate("x + 1") shouldBeTheSameInstanceAs used
    fill(Binder.MaxTemplates / 2, Binder.MaxTemplates)
    Binder.cachedTemplates shouldBe Binder.MaxTemplates
    Binder.parsedTemplate("x + 1") shouldBeTheSameInstanceAs used
    (Binder.parsedTemplate("x + 2") eq unused) shouldBe false
  }
