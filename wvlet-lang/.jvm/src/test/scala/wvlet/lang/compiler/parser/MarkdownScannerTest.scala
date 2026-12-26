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
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.SourceFile

class MarkdownScannerTest extends UniTest:

  test("should not emit zero-length TEXT tokens when special char starts a text run") {
    // '#' in the middle of a line should be treated as TEXT, not cause zero-length token
    val markdown   = "a#b\n"
    val sourceFile = SourceFile.fromString("test.md", markdown)
    val scanner    = MarkdownScanner(sourceFile)

    var seenEOF  = false
    var iter     = 0
    val maxIters = markdown.length + 8
    while !seenEOF && iter < maxIters do
      val t = scanner.nextToken()
      if t.token == MarkdownToken.EOF then
        seenEOF = true
      else
        // All non-EOF tokens must advance input with positive span length
        assert(t.span.end - t.span.start > 0)
      iter += 1

    seenEOF shouldBe true
  }

  private def tokensOf(markdown: String): (List[(MarkdownToken, String)], Int) =
    val scanner = MarkdownScanner(SourceFile.fromString("test.md", markdown))
    val tokens  =
      Iterator
        .continually(scanner.nextToken())
        .takeWhile(_.token != MarkdownToken.EOF)
        .map(t => (t.token, t.str))
        .toList
    (tokens, scanner.getBlankLineTokens().size)

  private val markdown =
    s"""# Title
    |
    |first line
    |second line
    |  \t
    |- item
    |  - nested
    |
    |
    |> quote
    |---
    |1. one
    |```sql
    |select 1
    |
    |```
    |`code`
    |""".stripMargin

  test("should give the same tokens for LF and CR LF line ends") {
    tokensOf("a\r\nb") shouldBe
      (List(MarkdownToken.TEXT -> "a", MarkdownToken.NEWLINE -> "\n", MarkdownToken.TEXT -> "b"), 0)
    tokensOf(markdown.replace("\n", "\r\n")) shouldBe tokensOf(markdown)
  }

  test("should parse the same blocks for LF and CR LF line ends") {
    def blocksOf(text: String): List[String] =
      val unit = CompilationUnit.fromWvletString(text)
      MarkdownParser(unit)
        .parse()
        .collectAllNodes
        .map(n => s"${n.getClass.getSimpleName}: ${n.comments.size} comments")
        .toList
    blocksOf(markdown.replace("\n", "\r\n")) shouldBe blocksOf(markdown)
  }

end MarkdownScannerTest
