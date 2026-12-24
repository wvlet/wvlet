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

import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.log.LogSupport

import java.lang.Character as JChar
import java.lang.Character.UnicodeScript
import java.text.Normalizer
import java.util.Locale

/**
  * Generates UnicodeTableData.scala from the JDK's Unicode data:
  * {{{
  *   ./sbt "apiJVM/Test/runMain wvlet.lang.api.search.UnicodeTableGenerator"
  * }}}
  * A change to the table changes tokens, so it must come with a new `TextAnalyzer.Version`.
  */
object UnicodeTableGenerator extends LogSupport:
  /** The JDK whose Unicode data (16.0) the table holds */
  val JdkVersion = 25

  private val path = "wvlet-api/src/main/scala/wvlet/lang/api/search/UnicodeTableData.scala"

  private val cjkScripts = Set(
    UnicodeScript.HAN,
    UnicodeScript.HIRAGANA,
    UnicodeScript.KATAKANA,
    UnicodeScript.HANGUL,
    UnicodeScript.BOPOMOFO
  )

  private def isAccent(cp: Int): Boolean =
    (cp >= 0x300 && cp <= 0x36f) ||
      (cp >= 0x1ab0 && cp <= 0x1aff) ||
      (cp >= 0x1dc0 && cp <= 0x1dff) ||
      (cp >= 0x20d0 && cp <= 0x20ff) ||
      (cp >= 0xfe20 && cp <= 0xfe2f)

  private def isIgnorable(cp: Int): Boolean =
    isAccent(cp) ||
      (cp >= 0xfe00 && cp <= 0xfe0f) ||
      (cp >= 0xe0100 && cp <= 0xe01ef) ||
      // Tone marks beside Han characters
      (cp >= 0x302a && cp <= 0x302f) ||
      // Soft hyphen, joiners, and the byte order mark. Not U+200B, which separates words
      cp == 0xad || cp == 0x200c || cp == 0x200d || cp == 0x2060 || cp == 0xfeff

  def classOf(cp: Int): Int =
    if isIgnorable(cp) then
      UnicodeTable.Ignorable
    else
      JChar.getType(cp).toByte match
        case JChar.UPPERCASE_LETTER | JChar.LOWERCASE_LETTER | JChar.TITLECASE_LETTER | JChar
              .MODIFIER_LETTER | JChar.OTHER_LETTER | JChar.DECIMAL_DIGIT_NUMBER | JChar
              .LETTER_NUMBER | JChar.OTHER_NUMBER | JChar.NON_SPACING_MARK | JChar.ENCLOSING_MARK |
            JChar.COMBINING_SPACING_MARK =>
          // The prolonged sound mark and the voiced marks are shared by both kana scripts
          val isKanaMark =
            cp == 0x30fc || cp == 0xff70 || cp == 0x3099 || cp == 0x309a || cp == 0xff9e ||
              cp == 0xff9f
          val isLetter =
            !JChar.getName(cp).startsWith("CIRCLED") &&
              !JChar.getName(cp).startsWith("PARENTHESIZED")
          if isKanaMark || (isLetter && cjkScripts.contains(UnicodeScript.of(cp))) then
            UnicodeTable.Cjk
          else
            UnicodeTable.Word
        case _ =>
          UnicodeTable.Separator

  def fold(cp: Int): Int =
    if classOf(cp) == UnicodeTable.Separator || classOf(cp) == UnicodeTable.Ignorable then
      cp
    else
      val folded = foldOnce(cp)
      if folded == cp then
        cp
      else
        fold(folded)

  private def foldOnce(cp: Int): Int =
    // Through uppercase, which joins the final sigma with the others
    val lower = JChar.toLowerCase(JChar.toUpperCase(cp))
    // The full-width forms of ASCII and the half-width forms of katakana
    val form =
      if cp >= 0xff01 && cp <= 0xff9f then
        Normalizer.Form.NFKD
      else
        Normalizer.Form.NFD
    val parts = Normalizer.normalize(JChar.toString(lower), form).codePoints().toArray
    if parts.tail.forall(isAccent) then
      parts.head
    else
      lower

  private def encode(values: Seq[Int]): String = values.map(Integer.toString(_, 36)).mkString(",")

  def classes: String =
    val all  = (0 to JChar.MAX_CODE_POINT).map(classOf)
    val runs = List.newBuilder[Int]
    var from = 0
    for i <- 1 to all.length do
      if i == all.length || all(i) != all(from) then
        runs += i - from
        runs += all(from)
        from = i
    encode(runs.result())

  def folds: String =
    val changed   = (0 to JChar.MAX_CODE_POINT).map(cp => cp -> (fold(cp) - cp)).filter(_._2 != 0)
    val runs      = List.newBuilder[Int]
    var i         = 0
    var lastStart = 0
    while i < changed.length do
      val (start, diff)                      = changed(i)
      def isNext(k: Int, step: Int): Boolean =
        k < changed.length && changed(k)._2 == diff && changed(k)._1 - changed(k - 1)._1 == step
      val step =
        if isNext(i + 1, 1) then
          1
        else
          2
      var end = i + 1
      while isNext(end, step) do
        end += 1
      runs ++= List(start - lastStart, end - i, step, diff)
      lastStart = start
      i = end
    encode(runs.result())

  def main(args: Array[String]): Unit =
    require(Runtime.version().feature() == JdkVersion, s"Run this on JDK ${JdkVersion}")
    val header = FileSystem
      .readString(IOPath.parse(path.replace("Data", "")))
      .linesIterator
      .take(13)
    // A list, as a long chain of `+` overflows the compiler's stack
    def parts(data: String): String = data
      .grouped(80)
      .map(line => s"\"${line}\"")
      .mkString("List(\n    ", ",\n    ", "\n  ).mkString")
    val source =
      s"""${header.mkString("\n")}
         |package wvlet.lang.api.search
         |
         |// Generated by UnicodeTableGenerator from Unicode 16.0. Do not edit
         |// format: off
         |private[search] object UnicodeTableData:
         |  /** Runs of code points from 0 as (length, class), in base 36 */
         |  def classes: String = ${parts(classes)}
         |
         |  /** Runs of (gap from the previous start, count, step, difference), in base 36 */
         |  def folds: String = ${parts(folds)}
         |
         |end UnicodeTableData
         |// format: on
         |""".stripMargin
    FileSystem.writeString(IOPath.parse(path), source)
    info(s"Wrote ${path}")

end UnicodeTableGenerator
