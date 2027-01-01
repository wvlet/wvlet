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
import wvlet.lang.api.WvletLangException
import wvlet.uni.test.UniTest

class TokenizerTest extends UniTest:
  private def terms(text: String, analyzer: TextAnalyzer = TextAnalyzer.default): List[String] =
    val found                 = List.newBuilder[String]
    var count                 = 0
    val collect: TermConsumer =
      (chars, length, position, start, end) =>
        position shouldBe count
        (start < end && end <= text.length) shouldBe true
        count += 1
        found += String(chars, 0, length)
    analyzer.newTokenizer().tokenize(text, collect) shouldBe count
    found.result()

  private def sources(text: String, analyzer: TextAnalyzer = TextAnalyzer.default): List[String] =
    val found = List.newBuilder[String]
    analyzer
      .newTokenizer()
      .tokenize(text, (_, _, _, start, end) => found += text.substring(start, end))
    found.result()

  test("should keep the terms of a version of the analyzers") {
    // Indexes store the version, and are read with the terms of this build
    val text =
      """The engineers' connections were hopefully relational, running generalizations of conditional
        |agreed ponies caresses. Café ÀÉÎ Straße ΣΊΣΥΦΟΣ ﬁne Ａｂｃ１２３ 3.14 v2.0-rc1 foo_bar a@b.com
        |東京都港区にある、ガギグ ｶﾞｷﾞｸﾞ 한국어 각 ① ㈱ 👨‍👩‍👧 🇯🇵 naïve İstanbul हिन्दी ไทย עברית
        |العربية 𠮷野家
        |valency hesitancy digitizer conformably radically differently vilely analogously
        |vietnamization predication operator feudalism decisiveness hopefulness callousness formality
        |sensitivity sensibility triplicate formative formalize electricity electrical goodness revival
        |allowance inference airliner gyroscopic adjustable defensible irritant replacement adjustment
        |dependent adoption communism activate angularity homologous effective bowdlerize probate rate
        |cease controlling analogy plastered motoring sized hissing fizzed failing
        |conflated troubled snowing boxed""".stripMargin +
        // Raw strings keep these escapes as they are
        " か\u3099 cafe\u0301 x\u200by soft\u00adhyphen \u1112\u1161\u11ab"
    val terms = TextAnalyzer
      .all
      .map { analyzer =>
        val found  = StringBuilder()
        val length = analyzer
          .newTokenizer()
          .tokenize(
            text,
            (chars, length, position, start, end) =>
              found ++= s"${String(chars, 0, length)} ${position} ${start} ${end}\n"
          )
        analyzer.name -> (length, found.result().hashCode)
      }
    val table    = (UnicodeTableData.classes.hashCode, UnicodeTableData.folds.hashCode)
    val found    = (TextAnalyzer.Version, table, terms)
    val expected = (
      1,
      (1520893034, 1517378820),
      List(
        "words"        -> (120, 1292038814),
        "words+porter" -> (120, 1160700433),
        "trigrams"     -> (847, 351349154)
      )
    )
    if found != expected then
      fail(
        s"Texts give other terms than before, so indexes built by released versions would miss rows. Raise TextAnalyzer.Version, and then write here: ${found}"
      )
  }

  test("should fold a folded character to itself") {
    (0 to Character.MAX_CODE_POINT).filter { cp =>
      UnicodeTable.fold(UnicodeTable.fold(cp)) != UnicodeTable.fold(cp)
    } shouldBe Nil
  }

  test("should cut text into lowercase words without accents") {
    terms("The Quick, brown-fox's 2nd café! ÀÉÎ") shouldBe
      List("the", "quick", "brown", "fox", "s", "2nd", "cafe", "aei")
    terms("") shouldBe Nil
    terms(" ,.- ") shouldBe Nil
    terms("a" * 1000) shouldBe List("a" * 1000)
  }

  test("should give the same terms for composed and decomposed text") {
    terms("cafe\u0301 Å A\u030a") shouldBe List("cafe", "a", "a")
    sources("cafe\u0301!") shouldBe List("cafe\u0301")
    // Kana with voiced marks, and Hangul letters
    terms("か\u3099は\u309aカ\u3099ウ\u3099") shouldBe terms("がぱガヴ")
    terms("\u1112\u1161\u11ab\u1100\u116e\u11a8") shouldBe terms("한국")
  }

  test("should fold letters beyond ASCII") {
    terms("ΟΔΟΣ οδος Ёлка ΌΧΙ ſ ı İ \ud801\udc00") shouldBe
      List("οδοσ", "οδοσ", "елка", "οχι", "s", "i", "i", "\ud801\udc28")
    terms("Straße") shouldBe List("straße")
    // Full-width and half-width forms
    terms("ＡＢＣ１２") shouldBe List("abc12")
    terms("ｶﾞｷﾞ") shouldBe terms("ガギ")
  }

  test("should ignore invisible characters inside words") {
    terms("co\u00adlumn a\u200db") shouldBe List("column", "ab")
    terms("葛\udb40\udd00城") shouldBe terms("葛城")
  }

  test("should keep the marks of scripts that need them") {
    terms("हिन्दी भाषा") shouldBe List("हिन्दी", "भाषा")
  }

  test("should cut Chinese, Japanese, and Korean text into pairs") {
    terms("東京都") shouldBe List("東京", "京都", "都")
    terms("東") shouldBe List("東")
    terms("全文検索engineの") shouldBe List("全文", "文検", "検索", "索", "engine", "の")
    terms("データー") shouldBe List("デー", "ータ", "ター", "ー")
    terms("東京。大阪") shouldBe List("東京", "京", "大阪", "阪")
    terms("\ud842\udfb7野家") shouldBe List("\ud842\udfb7野", "野家", "家")
    sources("ab東京x") shouldBe List("ab", "東京", "京", "x")
  }

  test("should cut text into trigrams") {
    val trigrams = TextAnalyzer(TermKind.Trigrams)
    terms("Ab-Ça", trigrams) shouldBe List("ab-", "b-c", "-ca", "ca", "a")
    sources("Ab-Ça", trigrams) shouldBe List("Ab-", "b-Ç", "-Ça", "Ça", "a")
    terms("a", trigrams) shouldBe List("a")
  }

  test("should cut English words to stems") {
    val stemming = TextAnalyzer(stemming = true)
    terms("Connections connected connecting relational happy caresses ponies 検索", stemming) shouldBe
      List("connect", "connect", "connect", "relat", "happi", "caress", "poni", "検索", "索")
    terms("generalizations oscillators hopping hoping filing falling agreed sky", stemming) shouldBe
      List("gener", "oscil", "hop", "hope", "file", "fall", "agre", "sky")
  }

  test("should read an analyzer from its name") {
    TextAnalyzer.all.map(_.name) shouldBe List("words", "words+porter", "trigrams")
    TextAnalyzer.all.foreach(a => TextAnalyzer.of(a.name) shouldBe a)
    intercept[WvletLangException] {
      TextAnalyzer.of("soundex")
    }.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    intercept[WvletLangException] {
      TextAnalyzer(TermKind.Trigrams, stemming = true)
    }.statusCode shouldBe StatusCode.INVALID_ARGUMENT
  }

end TokenizerTest
