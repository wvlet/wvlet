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
package wvlet.lang.compiler.parser

import wvlet.uni.test.UniTest

class KeywordClassificationTest extends UniTest:

  test("SqlToken keyword classification should be mutually exclusive") {
    // Test reserved keywords
    val reservedKeyword = SqlToken.SELECT
    reservedKeyword.isKeyword shouldBe true
    reservedKeyword.isReservedKeyword shouldBe true
    reservedKeyword.isNonReservedKeyword shouldBe false

    // Test non-reserved keywords
    val nonReservedKeyword = SqlToken.IF // IF is in nonReservedKeywords set
    nonReservedKeyword.isKeyword shouldBe true
    nonReservedKeyword.isReservedKeyword shouldBe false
    nonReservedKeyword.isNonReservedKeyword shouldBe true

    // Test non-keywords
    val identifier = SqlToken.IDENTIFIER
    identifier.isKeyword shouldBe false
    identifier.isReservedKeyword shouldBe false
    identifier.isNonReservedKeyword shouldBe false
  }

  test("WvletToken keyword classification should be mutually exclusive") {
    // Test reserved keywords
    val reservedKeyword = WvletToken.SELECT
    reservedKeyword.isKeyword shouldBe true
    reservedKeyword.isReservedKeyword shouldBe true
    reservedKeyword.isNonReservedKeyword shouldBe false

    // Test non-reserved keywords
    val nonReservedKeyword = WvletToken.COUNT // COUNT is in nonReservedKeywords set
    nonReservedKeyword.isKeyword shouldBe true
    nonReservedKeyword.isReservedKeyword shouldBe false
    nonReservedKeyword.isNonReservedKeyword shouldBe true

    // Test non-keywords
    val identifier = WvletToken.IDENTIFIER
    identifier.isKeyword shouldBe false
    identifier.isReservedKeyword shouldBe false
    identifier.isNonReservedKeyword shouldBe false
  }

  test("should verify SqlToken nonReservedKeywords has only keywords") {
    SqlToken
      .nonReservedKeywords
      .foreach { token =>
        token.isKeyword shouldBe true
      }
  }

  test("should verify WvletToken nonReservedKeywords has only keywords") {
    WvletToken
      .nonReservedKeywords
      .foreach { token =>
        token.isKeyword shouldBe true
      }
  }

end KeywordClassificationTest
