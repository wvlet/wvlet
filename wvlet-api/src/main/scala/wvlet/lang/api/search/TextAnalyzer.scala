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
package wvlet.lang.api.search

import wvlet.lang.api.StatusCode

/** How a text is cut into terms */
enum TermKind(val name: String):
  /**
    * Words of letters and digits. Runs of Chinese, Japanese, and Korean characters, which have no
    * spaces between words, are cut into pairs of neighbouring characters
    */
  case Words extends TermKind("words")

  /** Every three neighbouring characters, spaces and punctuation included, to find substrings */
  case Trigrams extends TermKind("trigrams")

/**
  * How texts and queries become terms. Both sides of a search must use the same analyzer: an index
  * stores its `name` and [[TextAnalyzer.Version]], and is unusable for a query with others.
  *
  * @param kind
  *   how a text is cut
  * @param stemming
  *   cut English words to their stems, so that `connected` finds `connections`
  */
case class TextAnalyzer(kind: TermKind = TermKind.Words, stemming: Boolean = false):
  if stemming && kind != TermKind.Words then
    throw StatusCode.INVALID_ARGUMENT.newException("Stemming needs words, not trigrams")

  def withKind(kind: TermKind): TextAnalyzer        = copy(kind = kind)
  def withStemming(stemming: Boolean): TextAnalyzer = copy(stemming = stemming)

  /** A stable name, which [[TextAnalyzer.of]] reads back */
  def name: String =
    if stemming then
      s"${kind.name}+porter"
    else
      kind.name

  /** A tokenizer with buffers of its own, for one thread */
  def newTokenizer(): Tokenizer = Tokenizer(this)

object TextAnalyzer:
  /** Changes whenever the same text may give other terms, positions, or lengths than before */
  final val Version = 1

  val default: TextAnalyzer = TextAnalyzer()

  val all: List[TextAnalyzer] = List(
    default,
    TextAnalyzer(stemming = true),
    TextAnalyzer(TermKind.Trigrams)
  )

  /** The analyzer of a `name` */
  def of(name: String): TextAnalyzer = all
    .find(_.name == name)
    .getOrElse {
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"Unknown text analyzer '${name}'. Use one of ${all.map(_.name).mkString(", ")}"
        )
    }

/** Receives the terms of a text in the order of their positions */
trait TermConsumer:
  /**
    * @param chars
    *   a buffer that holds the term in its first `length` chars. It is reused after the call
    * @param position
    *   0 for the first term of the text, and one more for each next one
    * @param start
    *   index in the text of the first char that the term stands for
    * @param end
    *   index in the text after the last char that the term stands for
    */
  def accept(chars: Array[Char], length: Int, position: Int, start: Int, end: Int): Unit

/**
  * Cuts texts into terms. Every position of a text has exactly one term.
  *
  * A run of characters that is cut into grams ends with shorter ones: `東京都` gives `東京`, `京都`, and
  * `都`. So a query shorter than a gram is a prefix of the gram at each place where it occurs.
  */
class Tokenizer private[search] (analyzer: TextAnalyzer):
  import UnicodeTable.*

  private val gramSize =
    analyzer.kind match
      case TermKind.Words =>
        2
      case TermKind.Trigrams =>
        3

  private var out: TermConsumer = null
  private var position          = 0

  // The word being read, folded
  private var word       = new Array[Char](64)
  private var wordLength = 0
  private var wordStart  = 0
  private var wordEnd    = 0

  // The last characters of the run being read, which the next gram starts with
  private val gramCodePoints = new Array[Int](gramSize)
  private val gramStarts     = new Array[Int](gramSize)
  private val gramEnds       = new Array[Int](gramSize)
  private val gramChars      = new Array[Char](gramSize * 2)
  private var gramCount      = 0
  // Characters of the run before the ones above
  private var gramOffset = 0

  /** Passes the terms of a text to the consumer, and returns their number: the text's length */
  def tokenize(text: String, consumer: TermConsumer): Int =
    out = consumer
    position = 0
    wordLength = 0
    gramCount = 0
    gramOffset = 0
    analyzer.kind match
      case TermKind.Words =>
        readWords(text)
      case TermKind.Trigrams =>
        readCharacters(text)
    out = null
    position

  /**
    * True during a call of the consumer if a query doesn't need the term, because the terms before
    * it cover its characters
    */
  private[search] def isCovered: Boolean = wordLength == 0 && gramCount < gramSize && gramOffset > 0

  /**
    * True during a call of the consumer if the term is a whole run shorter than a gram, which is
    * only the start of the terms to find
    */
  private[search] def isShortRun: Boolean =
    wordLength == 0 && gramCount < gramSize && gramOffset == 0

  private[search] def isWord: Boolean = wordLength > 0

  private def readWords(text: String): Unit =
    val n = text.length
    var i = 0
    while i < n do
      val cp   = text.codePointAt(i)
      val next =
        if cp < 0x10000 then
          i + 1
        else
          i + 2
      classOf(cp) match
        case Word =>
          endRun()
          if wordLength == 0 then
            wordStart = i
          appendToWord(fold(cp))
          wordEnd = next
        case Separator =>
          endWord()
          endRun()
        case Cjk =>
          endWord()
          addToRun(fold(cp), i, next)
        case Ignorable =>
          includeInTerm(next)
      i = next
    endWord()
    endRun()

  private def readCharacters(text: String): Unit =
    val n = text.length
    var i = 0
    while i < n do
      val cp   = text.codePointAt(i)
      val next =
        if cp < 0x10000 then
          i + 1
        else
          i + 2
      if classOf(cp) == Ignorable then
        includeInTerm(next)
      else
        addToRun(fold(cp), i, next)
      i = next
    endRun()

  private def includeInTerm(end: Int): Unit =
    if wordLength > 0 then
      wordEnd = end
    else if gramCount > 0 then
      gramEnds(gramCount - 1) = end

  private def appendToWord(cp: Int): Unit =
    // One more for the stemmer, which may append an 'e'
    if wordLength + 3 > word.length then
      word = java.util.Arrays.copyOf(word, word.length * 2)
    wordLength = putCodePoint(word, wordLength, cp)

  private def putCodePoint(chars: Array[Char], at: Int, cp: Int): Int =
    if cp < 0x10000 then
      chars(at) = cp.toChar
      at + 1
    else
      chars(at) = Character.highSurrogate(cp)
      chars(at + 1) = Character.lowSurrogate(cp)
      at + 2

  private def endWord(): Unit =
    if wordLength > 0 then
      val length =
        if analyzer.stemming then
          PorterStemmer.stem(word, wordLength)
        else
          wordLength
      out.accept(word, length, position, wordStart, wordEnd)
      position += 1
      wordLength = 0

  private def addToRun(cp: Int, start: Int, end: Int): Unit =
    val composed =
      if gramCount > 0 then
        compose(gramCodePoints(gramCount - 1), cp)
      else
        -1
    if composed >= 0 then
      gramCodePoints(gramCount - 1) = composed
      gramEnds(gramCount - 1) = end
    else
      if gramCount == gramSize then
        emitGram()
      gramCodePoints(gramCount) = cp
      gramStarts(gramCount) = start
      gramEnds(gramCount) = end
      gramCount += 1

  private def endRun(): Unit =
    while gramCount > 0 do
      emitGram()
    gramOffset = 0

  private def emitGram(): Unit =
    var length = 0
    var i      = 0
    while i < gramCount do
      length = putCodePoint(gramChars, length, gramCodePoints(i))
      i += 1
    out.accept(gramChars, length, position, gramStarts(0), gramEnds(gramCount - 1))
    position += 1
    i = 1
    while i < gramCount do
      gramCodePoints(i - 1) = gramCodePoints(i)
      gramStarts(i - 1) = gramStarts(i)
      gramEnds(i - 1) = gramEnds(i)
      i += 1
    gramCount -= 1
    gramOffset += 1

end Tokenizer
