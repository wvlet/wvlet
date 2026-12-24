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
  * The Porter stemmer (M. F. Porter, "An algorithm for suffix stripping", 1980), which cuts English
  * words to a common stem: `connection`, `connected`, and `connects` become `connect`.
  */
private[search] object PorterStemmer:
  // Longer than any English word
  private final val MaxLength = 64

  private val step2 = rules(
    "ational" -> "ate",
    "tional"  -> "tion",
    "enci"    -> "ence",
    "anci"    -> "ance",
    "izer"    -> "ize",
    "logi"    -> "log",
    "bli"     -> "ble",
    "alli"    -> "al",
    "entli"   -> "ent",
    "eli"     -> "e",
    "ousli"   -> "ous",
    "ization" -> "ize",
    "ation"   -> "ate",
    "ator"    -> "ate",
    "alism"   -> "al",
    "iveness" -> "ive",
    "fulness" -> "ful",
    "ousness" -> "ous",
    "aliti"   -> "al",
    "iviti"   -> "ive",
    "biliti"  -> "ble"
  )

  private val step3 = rules(
    "icate" -> "ic",
    "ative" -> "",
    "alize" -> "al",
    "iciti" -> "ic",
    "ical"  -> "ic",
    "ful"   -> "",
    "ness"  -> ""
  )

  private val step4 = rules(
    List(
      "al",
      "ance",
      "ence",
      "er",
      "ic",
      "able",
      "ible",
      "ant",
      "ement",
      "ment",
      "ent",
      "ion",
      "ou",
      "ism",
      "ate",
      "iti",
      "ous",
      "ive",
      "ize"
    ).map(_ -> "")*
  )

  // The longest suffix decides, even when its condition then fails
  private def rules(suffixes: (String, String)*): Array[(Array[Char], Array[Char])] =
    suffixes
      .sortBy(-_._1.length)
      .map((suffix, replacement) => (suffix.toCharArray, replacement.toCharArray))
      .toArray

  /**
    * Stems the word in the first `length` chars of the buffer in place, and returns its new length.
    * Words with other than ASCII letters and digits are left as they are.
    */
  def stem(word: Array[Char], length: Int): Int =
    if length < 3 || length > MaxLength || !isAscii(word, length) then
      length
    else
      val s = Stem(word, length)
      s.step1a()
      s.step1b()
      s.step1c()
      s.replaceSuffix(step2, 0)
      s.replaceSuffix(step3, 0)
      s.replaceSuffix(step4, 1)
      s.step5()
      s.length

  private def isAscii(word: Array[Char], length: Int): Boolean =
    var i = 0
    while i < length && word(i) < 128 do
      i += 1
    i == length

  private class Stem(b: Array[Char], var length: Int):
    private def isConsonant(i: Int): Boolean =
      b(i) match
        case 'a' | 'e' | 'i' | 'o' | 'u' =>
          false
        case 'y' =>
          i == 0 || !isConsonant(i - 1)
        case _ =>
          true

    // The number of vowel-consonant sequences in the first n chars
    private def measure(n: Int): Int =
      var count     = 0
      var lastVowel = false
      var i         = 0
      var consonant = false
      while i < n do
        consonant =
          if b(i) == 'y' then
            i == 0 || !consonant
          else
            isConsonant(i)
        if consonant && lastVowel then
          count += 1
        lastVowel = !consonant
        i += 1
      count

    private def hasVowel(n: Int): Boolean =
      var i = 0
      while i < n && isConsonant(i) do
        i += 1
      i < n

    private def endsWith(suffix: Array[Char]): Boolean =
      val from = length - suffix.length
      var i    = 0
      while from > 0 && i < suffix.length && b(from + i) == suffix(i) do
        i += 1
      from > 0 && i == suffix.length

    private def endsWith(suffix: String): Boolean =
      val from = length - suffix.length
      var i    = 0
      while from > 0 && i < suffix.length && b(from + i) == suffix.charAt(i) do
        i += 1
      from > 0 && i == suffix.length

    private def endsWithDoubleConsonant: Boolean =
      length >= 2 && b(length - 1) == b(length - 2) && isConsonant(length - 1)

    // Ends with consonant, vowel, consonant, where the last one isn't w, x, or y
    private def endsWithCvc(n: Int): Boolean =
      n >= 3 && isConsonant(n - 1) && !isConsonant(n - 2) && isConsonant(n - 3) &&
        b(n - 1) != 'w' && b(n - 1) != 'x' && b(n - 1) != 'y'

    private def append(c: Char): Unit =
      b(length) = c
      length += 1

    def step1a(): Unit =
      if endsWith("sses") || endsWith("ies") then
        length -= 2
      else if b(length - 1) == 's' && b(length - 2) != 's' then
        length -= 1

    def step1b(): Unit =
      if endsWith("eed") then
        if measure(length - 3) > 0 then
          length -= 1
      else
        val cut =
          if endsWith("ed") then
            2
          else if endsWith("ing") then
            3
          else
            0
        if cut > 0 && hasVowel(length - cut) then
          length -= cut
          if endsWith("at") || endsWith("bl") || endsWith("iz") then
            append('e')
          else if endsWithDoubleConsonant && !"lsz".contains(b(length - 1)) then
            length -= 1
          else if measure(length) == 1 && endsWithCvc(length) then
            append('e')

    def step1c(): Unit =
      if b(length - 1) == 'y' && hasVowel(length - 1) then
        b(length - 1) = 'i'

    def replaceSuffix(rules: Array[(Array[Char], Array[Char])], minMeasure: Int): Unit =
      var i = 0
      while i < rules.length do
        val (suffix, replacement) = rules(i)
        if endsWith(suffix) then
          val n     = length - suffix.length
          val isIon = suffix.length == 3 && suffix(0) == 'i' && suffix(1) == 'o' && suffix(2) == 'n'
          if measure(n) > minMeasure && (!isIon || b(n - 1) == 's' || b(n - 1) == 't') then
            replacement.copyToArray(b, n)
            length = n + replacement.length
          i = rules.length
        else
          i += 1

    def step5(): Unit =
      if b(length - 1) == 'e' then
        val m = measure(length - 1)
        if m > 1 || (m == 1 && !endsWithCvc(length - 1)) then
          length -= 1
      if b(length - 1) == 'l' && endsWithDoubleConsonant && measure(length) > 1 then
        length -= 1

  end Stem

end PorterStemmer
