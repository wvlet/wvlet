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

/**
  * What the tokenizer does with each code point: its class, and the code point it folds to
  * (lowercase, no accents, full-width forms made normal).
  *
  * The JVM, Scala.js, and Scala Native carry different versions of Unicode, and an index built on
  * one of them is read on another. So the data is a generated table ([[UnicodeTableData]]), not
  * calls to java.lang.Character.
  */
private[search] object UnicodeTable:
  /** Between words: white space, punctuation, and symbols */
  final val Separator = 0

  /** Part of a word: letters, digits, and the marks that words can't be written without */
  final val Word = 1

  /** Chinese, Japanese, and Korean characters, written without spaces between words */
  final val Cjk = 2

  /** Has no effect on a match: accents, variation selectors, and invisible joiners */
  final val Ignorable = 3

  // In place of a folding from the BMP to outside it. No code point folds to a surrogate
  private final val InOtherFolds = '\ud800'

  // The last run continues to the end of the code points
  private val (runStarts: Array[Int], runClasses: Array[Byte]) =
    val runs    = parse(UnicodeTableData.classes)
    val starts  = new Array[Int](runs.length / 2)
    val classes = new Array[Byte](runs.length / 2)
    var next    = 0
    for i <- starts.indices do
      starts(i) = next
      next += runs(2 * i)
      classes(i) = runs(2 * i + 1).toByte
    (starts, classes)

  private val bmpClasses: Array[Byte] =
    val classes = new Array[Byte](0x10000)
    for i <- runStarts.indices do
      val end =
        if i + 1 < runStarts.length then
          runStarts(i + 1)
        else
          0x10000
      var cp = runStarts(i)
      while cp < end && cp < 0x10000 do
        classes(cp) = runClasses(i)
        cp += 1
    classes

  private val (bmpFolds: Array[Char], otherFolds: Map[Int, Int]) =
    val bmp   = Array.tabulate(0x10000)(_.toChar)
    val other = Map.newBuilder[Int, Int]
    // Runs of (gap from the previous run's start, count, step, difference to the folded code point)
    val runs  = parse(UnicodeTableData.folds)
    var start = 0
    for i <- 0 until runs.length / 4 do
      start += runs(4 * i)
      for k <- 0 until runs(4 * i + 1) do
        val from = start + k * runs(4 * i + 2)
        val to   = from + runs(4 * i + 3)
        if from < 0x10000 && to < 0x10000 then
          bmp(from) = to.toChar
        else
          other += from -> to
          if from < 0x10000 then
            bmp(from) = InOtherFolds
    (bmp, other.result())

  private def parse(data: String): Array[Int] = data.split(',').map(Integer.parseInt(_, 36))

  /** The class of a code point */
  def classOf(codePoint: Int): Int =
    if codePoint < 0x10000 then
      bmpClasses(codePoint)
    else
      var low  = 0
      var high = runStarts.length - 1
      while low < high do
        val mid = (low + high + 1) >>> 1
        if runStarts(mid) <= codePoint then
          low = mid
        else
          high = mid - 1
      runClasses(low)

  /** The code point that stands for this one in terms */
  def fold(codePoint: Int): Int =
    if codePoint < 0x10000 && bmpFolds(codePoint) != InOtherFolds then
      bmpFolds(codePoint)
    else
      otherFolds.getOrElse(codePoint, codePoint)

  /**
    * The character that a base and a combining character are written as together, or -1. Covers the
    * voiced marks of kana and the letters of Hangul, which some systems (macOS file names) store
    * apart.
    */
  def compose(base: Int, mark: Int): Int =
    if mark == 0x3099 || mark == 0x309a then
      composeKana(base, mark == 0x3099)
    else if base >= 0x1100 && base <= 0x1112 && mark >= 0x1161 && mark <= 0x1175 then
      0xac00 + ((base - 0x1100) * 21 + (mark - 0x1161)) * 28
    else if base >= 0xac00 && base <= 0xd7a3 &&
      (base - 0xac00) % 28 == 0 && mark > 0x11a7 && mark <= 0x11c2
    then
      base + (mark - 0x11a7)
    else
      -1

  private def composeKana(base: Int, voiced: Boolean): Int =
    val isKatakana = base >= 0x30a1 && base <= 0x30fe
    // Hiragana and katakana are laid out the same way, 0x60 apart
    val kana =
      if isKatakana then
        base - 0x60
      else
        base
    val composed =
      if kana >= 0x306f && kana <= 0x307b && (kana - 0x306f) % 3 == 0 then
        kana + (
          if voiced then
            1
          else
            2
        )
      else if !voiced then
        -1
      else if (kana >= 0x304b && kana <= 0x3061 && kana % 2 == 1) ||
        (kana >= 0x3064 && kana <= 0x3068 && kana % 2 == 0) || kana == 0x309d
      then
        kana + 1
      else if kana == 0x3046 then
        0x3094
      else if isKatakana && kana >= 0x308f && kana <= 0x3092 then
        kana + 8
      else
        -1
    if composed >= 0 && isKatakana then
      composed + 0x60
    else
      composed

  end composeKana

end UnicodeTable
