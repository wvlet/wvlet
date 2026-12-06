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

import wvlet.uni.test.UniTest

class NameTableTest extends UniTest:

  private def collect(until: => Boolean, times: Int = 20): Unit =
    var i = 0
    while !until && i < times do
      System.gc()
      Thread.sleep(50)
      i += 1

  test("should drop names nobody references, so generated names don't accumulate") {
    val (rounds, n) = (10, 100000)
    (0 until rounds).foreach { r =>
      (0 until n).foreach(i => Name.termName(s"__name_table_test_${r}_${i}"))
      collect(false, times = 2)
    }
    // Without collection the table would hold every one of the rounds × n names
    (Name.tableSize < rounds * n / 2) shouldBe true
  }

  test("should return the same instance while a term or type name is referenced") {
    val term = Name.termName("__name_table_test_term")
    val tpe  = Name.typeName("__name_table_test_type")
    (0 until 100000).foreach(i => Name.termName(s"__name_table_test_filler_${i}"))
    collect(false)
    Name.termName("__name_table_test_term") shouldBeTheSameInstanceAs term
    Name.typeName("__name_table_test_type") shouldBeTheSameInstanceAs tpe
  }
