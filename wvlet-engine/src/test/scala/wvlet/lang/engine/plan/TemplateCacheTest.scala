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
  test("should keep a bounded number of parsed templates") {
    val first = Binder.parsedTemplate("x + 1")
    Binder.parsedTemplate("x + 1") shouldBeTheSameInstanceAs first
    (0 to Binder.MaxTemplates).foreach(i => Binder.parsedTemplate(s"x + ${i} + 1"))
    Binder.cachedTemplates shouldBe Binder.MaxTemplates
    Binder.parsedTemplate("x + 1").pp shouldBe first.pp
  }
