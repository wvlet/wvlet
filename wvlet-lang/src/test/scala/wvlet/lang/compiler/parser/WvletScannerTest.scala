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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.SourceFile
import wvlet.uni.test.UniTest
import wvlet.uni.io.IO

class WvletScannerTest extends UniTest:
  test("scan text") {
    val src     = SourceFile.fromWvletString("from A")
    val scanner = WvletScanner(src)
    val token   = scanner.nextToken()
    debug(token)
    token.token shouldBe WvletToken.FROM
    token.offset shouldBe 0
    token.str shouldBe "from"
    token.length shouldBe 4

    val token2 = scanner.nextToken()
    debug(token2)
    token2.token shouldBe WvletToken.IDENTIFIER
    token2.offset shouldBe 5
    token2.str shouldBe "A"
    token2.length shouldBe 1

    val token3 = scanner.nextToken()
    debug(token3)
    token3.token shouldBe WvletToken.EOF
    token3.offset shouldBe 6
    token3.str shouldBe ""
    token3.length shouldBe 0
  }

  inline def testScanToken(txt: String, expectedToken: WvletToken): Unit =
    test(s"scan ${txt}") {
      val src     = SourceFile.fromWvletString(txt)
      val scanner = WvletScanner(src)
      val token   = scanner.nextToken()
      debug(token)
      token.token shouldBe expectedToken
      token.offset shouldBe 0
      token.str shouldBe expectedToken.str
      token.length shouldBe expectedToken.str.length

      val token2 = scanner.nextToken()
      debug(token2)
      token2.token shouldBe WvletToken.EOF
      token2.offset shouldBe token.length
      token2.str shouldBe ""
      token2.length shouldBe 0
    }

  WvletToken
    .allKeywordAndSymbol
    .foreach: t =>
      testScanToken(t.str, t)

  test("read comments") {
    val src =
      """-- line comment
        |from A""".stripMargin
    val scanner = WvletScanner(SourceFile.fromWvletString(src))
    var token   = scanner.nextToken()
    debug(token)
    token.token shouldBe WvletToken.COMMENT
    token.str shouldBe "-- line comment"

    token = scanner.nextToken()
    debug(token)
    token.token shouldBe WvletToken.FROM
    token = scanner.nextToken()
    debug(token)
    token.token shouldBe WvletToken.IDENTIFIER
    token.str shouldBe "A"
    token = scanner.nextToken()
    debug(token)
    token.token shouldBe WvletToken.EOF
  }

  test("read block comment") {
    val src =
      """/* block comment */
        |from A""".stripMargin
    val scanner = WvletScanner(SourceFile.fromWvletString(src))
    var token   = scanner.nextToken()
    debug(token)
    token.token shouldBe WvletToken.COMMENT
    token.str shouldBe "/* block comment */"

    token = scanner.nextToken()
    debug(token)
    token.token shouldBe WvletToken.FROM
    token = scanner.nextToken()
    debug(token)
    token.token shouldBe WvletToken.IDENTIFIER
    token.str shouldBe "A"
    token = scanner.nextToken()
    debug(token)
    token.token shouldBe WvletToken.EOF
    token.offset shouldBe src.length
    token.length shouldBe 0
  }

  test("expr in string interpolation") {
    val src = "from sql\"select ${x}\""
    //             0    5  8 9      16
    val scanner = WvletScanner(SourceFile.fromWvletString(src))

    var token = scanner.nextToken()
    debug(token)
    token.token shouldBe WvletToken.FROM

    token = scanner.nextToken()
    debug(token)
    token.token shouldBe WvletToken.STRING_INTERPOLATION_PREFIX
    token.str shouldBe "sql"

    token = scanner.nextToken()
    debug(token)
    token.token shouldBe WvletToken.STRING_PART

    token = scanner.nextToken()
    debug(token)
    token.token shouldBe WvletToken.DOLLAR

    token = scanner.nextToken()
    debug(token)
    token.token shouldBe WvletToken.L_BRACE

    token = scanner.nextToken()
    debug(token)
    token.token shouldBe WvletToken.IDENTIFIER

    token = scanner.nextToken()
    debug(token)
    token.token shouldBe WvletToken.R_BRACE

    token = scanner.nextToken()
    debug(token)
    token.token shouldBe WvletToken.STRING_PART
    token.length shouldBe 1
    token.offset shouldBe 20

    token = scanner.nextToken()
    debug(token)
    token.token shouldBe WvletToken.EOF
    token.offset shouldBe src.length
    token.length shouldBe 0
  }

  test("open expr in string interpolation") {
    val src     = "from sql\"select ${x}"
    val scanner = WvletScanner(SourceFile.fromWvletString(src))

    var token = scanner.nextToken()
    debug(token)
    token.token shouldBe WvletToken.FROM

    token = scanner.nextToken()
    debug(token)
    token.token shouldBe WvletToken.STRING_INTERPOLATION_PREFIX

    token = scanner.nextToken()
    debug(token)
    token.token shouldBe WvletToken.STRING_PART

    token = scanner.nextToken()
    debug(token)
    token.token shouldBe WvletToken.DOLLAR

    token = scanner.nextToken()
    debug(token)
    token.token shouldBe WvletToken.L_BRACE

    token = scanner.nextToken()
    debug(token)
    token.token shouldBe WvletToken.IDENTIFIER

    token = scanner.nextToken()
    debug(token)
    token.token shouldBe WvletToken.R_BRACE

  }

  private def scanAll(src: String, config: ScannerConfig = ScannerConfig()) =
    val scanner = WvletScanner(SourceFile.fromWvletString(src), config)
    Iterator.continually(scanner.nextToken()).map(t => (t.token, t.str)).take(30).toList

  test("scan expressions in a triple-quoted string") {
    val q      = "\"\"\""
    val tokens = scanAll(s"s${q}a \"b\"\n$${x} c$${y}${q} z").takeWhile(_._1 != WvletToken.EOF)
    tokens.map(_._1) shouldBe
      List(
        WvletToken.TRIPLE_QUOTE_INTERPOLATION_PREFIX,
        WvletToken.STRING_PART,
        WvletToken.DOLLAR,
        WvletToken.L_BRACE,
        WvletToken.IDENTIFIER,
        WvletToken.R_BRACE,
        WvletToken.STRING_PART,
        WvletToken.DOLLAR,
        WvletToken.L_BRACE,
        WvletToken.IDENTIFIER,
        WvletToken.R_BRACE,
        WvletToken.STRING_PART,
        WvletToken.IDENTIFIER
      )
    tokens.collect { case (WvletToken.STRING_PART, str) =>
      str
    } shouldBe List("a \"b\"\n", " c", "")
  }

  private val unclosed = List("s\"\"\"a ${x} b", "s\"a ${x} b", "s\"\"\"a \"", "sql\"a")

  test("report an unclosed interpolated string") {
    unclosed.foreach { src =>
      val e = intercept[WvletLangException] {
        scanAll(src)
      }
      e.statusCode shouldBe StatusCode.SYNTAX_ERROR
      e.getMessage shouldContain "Unclosed string"
    }
  }

  test("report an unclosed string where it opens") {
    val e = intercept[WvletLangException] {
      scanAll("select\n  s\"\"\"a\n${x}\n b")
    }
    e.sourceLocation.position.line shouldBe 2
  }

  test("scan an error token at the end of a string being typed") {
    unclosed.foreach { src =>
      val tokens = scanAll(src, ScannerConfig(reportErrorToken = true)).map(_._1)
      tokens shouldContain WvletToken.ERROR
      tokens shouldContain WvletToken.EOF
    }
  }

  test("give each token of an interpolated string an offset of its own") {
    List("s\"\"\"a${x}${y}\"\"\" z", "s\"a${x}${y}\" z").foreach { src =>
      val scanner = WvletScanner(SourceFile.fromWvletString(src))
      val offsets =
        Iterator
          .continually(scanner.nextToken())
          .takeWhile(_.token != WvletToken.EOF)
          .filter(_.str.nonEmpty)
          .map(_.offset)
          .toList
      offsets shouldBe offsets.distinct.sorted
    }
  }

end WvletScannerTest
