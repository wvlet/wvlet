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
package wvlet.lang.compiler.codegen

import wvlet.lang.compiler.SqlPrinting
import wvlet.uni.test.UniTest

/** Aggregates of SQL text over a sorted input */
class OrderedAggregatesTest extends UniTest with SqlPrinting:

  private def sqlOf(aggregate: String): String = generateSQL(
    s"from [[1, 'a']] as t(k, x) order by k agg sql\"${aggregate}\" as s"
  ).replaceAll("\\s+", " ")

  test("should put the order at the end of the call, whatever its quoted text holds") {
    for separator <- Seq("', '", "')'", "'('", "'it''s )'", "' order by '") do
      (separator, sqlOf(s"string_agg($${x}, ${separator})")) shouldMatch {
        case (_, s: String) if s.contains(s", ${separator} order by k)") =>
      }
  }

  test("should keep an order that the text has") {
    sqlOf("string_agg(${x}, ')' order by ${x})") shouldContain "')' order by x)"
  }

end OrderedAggregatesTest
