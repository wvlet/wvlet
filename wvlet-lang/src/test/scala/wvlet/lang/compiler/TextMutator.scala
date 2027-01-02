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

import wvlet.lang.compiler.parser.ParserPhase
import wvlet.lang.compiler.parser.ScannerConfig
import wvlet.lang.compiler.parser.SqlScanner
import wvlet.lang.compiler.parser.SqlToken
import wvlet.lang.compiler.parser.WvletScanner
import wvlet.lang.compiler.parser.WvletToken
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.io.ListOptions
import wvlet.uni.test.check.Params

import scala.util.Random
import scala.util.Try

/** Changes texts by whole tokens and expressions, so that most of them still parse */
class TextMutator(texts: IndexedSeq[String], isSql: Boolean):
  import TextMutator.*

  private case class Source(text: String, tokens: IndexedSeq[Token], parts: IndexedSeq[String])

  private val sources: IndexedSeq[Source] = texts
    .map(t => Source(t, tokensOf(t, isSql), partsOf(t, isSql)))
    .filter(_.tokens.nonEmpty)

  private def pick[A](xs: IndexedSeq[A], random: Random): A = xs(random.nextInt(xs.size))

  def next(random: Random): String =
    var text = pick(sources, random).text
    (0 to random.nextInt(4)).foreach { _ =>
      val tokens = tokensOf(text, isSql)
      if tokens.nonEmpty then
        text = change(text, tokens, random)
    }
    text

  private def change(text: String, tokens: IndexedSeq[Token], random: Random): String =
    def replace(start: Int, end: Int, by: String): String =
      s"${text.substring(0, start)}${by}${text.substring(end)}"
    val other = pick(sources, random)
    val i     = random.nextInt(tokens.size)
    val t     = tokens(i)
    random.nextInt(10) match
      case 0 =>
        replace(t.start, t.end, "")
      case 1 =>
        // The same name twice, or a definition that reads itself
        val names = tokens.filter(_.kind == "name")
        if names.isEmpty then
          text
        else
          val n = pick(names, random)
          val m = pick(names, random)
          // A name must stay one when a function of that name takes no arguments
          replace(
            n.start,
            n.end,
            if random.nextInt(4) == 0 then
              "ulid_string"
            else
              m.text
          )
      case 2 | 3 =>
        // Another token of the same kind
        val same = other.tokens.filter(_.kind == t.kind)
        if same.isEmpty then
          text
        else
          replace(t.start, t.end, pick(same, random).text)
      case 4 =>
        replace(t.start, t.start, s"${pick(other.tokens, random).text} ")
      case 5 | 6 =>
        // An expression or a query of another text, in the place of one of this
        val parts = spansOf(text, isSql)
        if parts.isEmpty || other.parts.isEmpty then
          text
        else
          val (s, e) = pick(parts, random)
          replace(s, e, pick(other.parts, random))
      case 7 =>
        // An expression around itself
        val parts = spansOf(text, isSql)
        if parts.isEmpty then
          text
        else
          val (s, e)   = pick(parts, random)
          val (s2, e2) = pick(parts, random)
          replace(s, e, text.substring(s2, e2))
      case 8 =>
        // A step of another query
        val lines = other.text.linesIterator.filter(_.trim.nonEmpty).toIndexedSeq
        val at    =
          text.indexOf('\n', t.start) match
            case -1 =>
              text.length
            case n =>
              n
        replace(at, at, s"\n${pick(lines, random)}")
      case _ =>
        val lines = text.linesIterator.toIndexedSeq
        val n     = random.nextInt(lines.size)
        lines.patch(n, Nil, 1).mkString("\n")
    end match

  end change

end TextMutator

object TextMutator:
  /**
    * The random numbers of an input, made of all its bytes. The fuzzer changes any of them, and
    * with those of one Long, most changes would draw the same text again
    */
  def randomOf(p: Params): Random = Random(
    (1 to InputBytes / 8).foldLeft(0L) { (seed, _) =>
      // Random takes only the lower 48 bits
      val mixed = (seed ^ p.rng.nextLong()) * 0x5851f42d4c957f2dL
      mixed ^ (mixed >>> 32)
    }
  )

  /** The bytes of an input that [[randomOf]] reads. Changes of later ones draw the same text */
  val InputBytes: Int = 128

  /** Inputs to start from. From an empty one, the fuzzer's default, many draw the same text */
  def startInputs: Seq[Array[Byte]] =
    val random = Random(1)
    Seq.fill(16) {
      val bytes = new Array[Byte](InputBytes)
      random.nextBytes(bytes)
      bytes
    }

  case class Token(start: Int, end: Int, kind: String, text: String)

  def tokensOf(text: String, isSql: Boolean): IndexedSeq[Token] =
    val file   = CompiledText.unitOf(text, isSql).sourceFile
    val config = ScannerConfig(skipComments = true, reportErrorToken = true)
    def kindOf(isName: Boolean, isLiteral: Boolean, isKeyword: Boolean): String =
      if isName then
        "name"
      else if isLiteral then
        "literal"
      else if isKeyword then
        "keyword"
      else
        "symbol"
    val spans: Iterator[(Int, Int, String)] =
      if isSql then
        val s = SqlScanner(file, config)
        Iterator
          .continually(s.nextToken())
          .takeWhile(_.token != SqlToken.EOF)
          .map(t =>
            (
              t.span.start,
              t.span.end,
              kindOf(t.token.isIdentifier, t.token.isLiteral, t.token.isKeyword)
            )
          )
      else
        val s = WvletScanner(file, config)
        Iterator
          .continually(s.nextToken())
          .takeWhile(_.token != WvletToken.EOF)
          .map(t =>
            (
              t.span.start,
              t.span.end,
              kindOf(t.token.isIdentifier, t.token.isLiteral, t.token.isKeyword)
            )
          )
    spans
      .filter((s, e, _) => s < e && e <= text.length)
      .map((s, e, k) => Token(s, e, k, text.substring(s, e)))
      .toIndexedSeq

  end tokensOf

  /** The places of the expressions and relations of a text that parses */
  def spansOf(text: String, isSql: Boolean): IndexedSeq[(Int, Int)] = Try {
    ParserPhase
      .parseOnly(CompiledText.unitOf(text, isSql))
      .collectAllNodes
      .map(n => (n.span.start, n.span.end))
      .filter((s, e) => s < e && e <= text.length && e - s < 400)
      .distinct
      .toIndexedSeq
  }.getOrElse(IndexedSeq.empty)

  def partsOf(text: String, isSql: Boolean): IndexedSeq[String] = spansOf(text, isSql).map((s, e) =>
    text.substring(s, e)
  )

  def specs(extension: String, folders: List[String], maxSize: Long = 3000): IndexedSeq[String] =
    folders
      .flatMap { folder =>
        FileSystem
          .list(IOPath.parse(folder), ListOptions.default.withRecursive(true))
          .filter(p => p.path.endsWith(extension))
          .sortBy(_.path)
      }
      .map(p => FileSystem.readString(p))
      .filter(_.length < maxSize)
      .toIndexedSeq

end TextMutator
