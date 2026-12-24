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
package wvlet.lang.api

import wvlet.uni.test.UniTest

class AnsiReaderTest extends UniTest:
  private val e = "\u001b"

  private def read(line: String): List[AnsiSpan] = AnsiReader().read(line)
  private def plain(line: String): String        = AnsiReader.plainText(read(line))
  private def style(codes: String): AnsiStyle    = read(s"${e}[${codes}mx").head.style

  private val none = AnsiStyle.plain

  test("should split a line at its styles") {
    read(s"a ${e}[31mred${e}[1m bold${e}[0m b") shouldBe
      List(
        AnsiSpan("a "),
        AnsiSpan("red", none.withColor(AnsiColor.Named(1))),
        AnsiSpan(" bold", none.withColor(AnsiColor.Named(1)).withBold(true)),
        AnsiSpan(" b")
      )
    read("plain\ttext") shouldBe List(AnsiSpan("plain\ttext"))
    read("") shouldBe Nil
    // A code that changes nothing splits nothing
    read(s"a${e}[mb${e}[0mc") shouldBe List(AnsiSpan("abc"))
  }

  test("should read font styles and colors") {
    style("1;2;3;4") shouldBe none.withBold(true).withDim(true).withItalic(true).withUnderline(true)
    style("1;2;3;4;22;23;24") shouldBe none
    style("93;104") shouldBe none.withColor(AnsiColor.Named(11)).withBackground(AnsiColor.Named(12))
    style("31;41;39;49") shouldBe none
    style("38;5;9") shouldBe none.withColor(AnsiColor.Named(9))
    style("38;5;208") shouldBe none.withColor(AnsiColor.Rgb(255, 135, 0))
    style("48;5;232") shouldBe none.withBackground(AnsiColor.Rgb(8, 8, 8))
    style("38;2;1;2;3;1") shouldBe none.withColor(AnsiColor.Rgb(1, 2, 3)).withBold(true)
    style("38:2::1:2:3") shouldBe none.withColor(AnsiColor.Rgb(1, 2, 3))
    style("38:5:208") shouldBe none.withColor(AnsiColor.Rgb(255, 135, 0))
    style("4:3") shouldBe none.withUnderline(true)
    style("4:0") shouldBe none
  }

  test("should take no parameter of a color for a code") {
    // Not bold (1), dim (2), or underlined (4)
    style("58;5;1") shouldBe none
    style("58;2;1;2;4") shouldBe none
    style("38;5;999") shouldBe none
    style("38;2;1") shouldBe none
    style("38;5") shouldBe none
    style("99999999999999999999") shouldBe none
  }

  test("should keep a style over lines") {
    val r   = AnsiReader()
    val red = none.withColor(AnsiColor.Named(1))
    r.read(s"${e}[31ma") shouldBe List(AnsiSpan("a", red))
    r.read("b") shouldBe List(AnsiSpan("b", red))
    r.read(s"${e}[0m") shouldBe Nil
    r.read("c") shouldBe List(AnsiSpan("c"))
  }

  test("should drop what else is for a terminal") {
    // A link, whose target is not shown either
    plain(s"${e}]8;;https://example.com${e}\\here${e}]8;;${e}\\!") shouldBe "here!"
    plain(s"${e}]0;title\u0007a") shouldBe "a"
    plain(s"a${e}[2J${e}[1;5Hb${e}[?25lc") shouldBe "abc"
    plain(s"a${e}Pq#0;1${e}\\b${e}(Bc${e}7d${e}=e") shouldBe "abcde"
    plain("a\u009b31mb\u009d0;title\u009cc\u0085d") shouldBe "abcd"
    plain("a\u0000\u0007\b\u007fb") shouldBe "ab"
    // A quotation mark in a wrong encoding
    plain("\u00e2\u0080\u009d: disk full") shouldBe "\u00e2: disk full"
    // Private codes with the same end as a style are none
    read(s"${e}[>4;1mx") shouldBe List(AnsiSpan("x"))
  }

  test("should show no part of a sequence that isn't complete") {
    Seq("[31", "[", "", "]8;;https://example.com", "(", "[38;5;").foreach { s =>
      plain(s"a${e}${s}") shouldBe "a"
    }
    // One that is cut off by another
    read(s"${e}[3${e}[31mx") shouldBe List(AnsiSpan("x", none.withColor(AnsiColor.Named(1))))
  }

  test("should show the last state of a line that is written again") {
    plain("10%\r50%\r100%") shouldBe "100%"
    plain("100%\r") shouldBe "100%"
    plain(s"working\r${e}[Kdone") shouldBe "done"
    plain(s"working\r${e}[K") shouldBe ""
    plain(s"[1/2] a${e}[2K${e}[1G[2/2] b") shouldBe "[2/2] b"
    // These erase what is after the text, or nothing that shows
    plain(s"a${e}[Kb${e}[0K") shouldBe "ab"
    plain(s"a${e}[5Gb") shouldBe "ab"
    read(s"${e}[33m10%${e}[0m\r${e}[32mok") shouldBe
      List(AnsiSpan("ok", none.withColor(AnsiColor.Named(2))))
  }

end AnsiReaderTest
