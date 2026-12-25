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
package wvlet.lang.engine.logictest

import wvlet.uni.test.UniTest

class SqliteFilesTest extends UniTest:
  test("should give NULLIF the common type of its arguments") {
    SqliteFiles.commonTypeNullIf("SELECT NULLIF(a,NULLIF(b,2.5)) FROM t") shouldBe
      "SELECT NULLIF((a) + COALESCE(0 * (NULLIF((b) + COALESCE(0 * (2.5), 0), 2.5)), 0), " +
      "NULLIF((b) + COALESCE(0 * (2.5), 0), 2.5)) FROM t"
  }

  test("should widen integer literals of arithmetic to BIGINT") {
    SqliteFiles.bigintLiterals(
      "SELECT 47 * - 93 / col0, 1.5 + 2, 'a 3 * 4' FROM tab0 ORDER BY 1"
    ) shouldBe
      "SELECT CAST(47 AS BIGINT) * - CAST(93 AS BIGINT) / col0, 1.5 + CAST(2 AS BIGINT), 'a 3 * 4' FROM tab0 ORDER BY 1"
  }
