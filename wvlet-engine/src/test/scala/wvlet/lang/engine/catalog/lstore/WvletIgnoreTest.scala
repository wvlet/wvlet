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
package wvlet.lang.engine.catalog.lstore

import wvlet.uni.test.UniTest

class WvletIgnoreTest extends UniTest:
  test("should match names at any depth, and anchored paths from the root") {
    val r = WvletIgnore.parse("*.log\n/top.txt\ndocs/tmp\n")
    r.ignores("a.log", false) shouldBe true
    r.ignores("x/y/a.log", false) shouldBe true
    r.ignores("top.txt", false) shouldBe true
    r.ignores("x/top.txt", false) shouldBe false
    r.ignores("docs/tmp", false) shouldBe true
    r.ignores("x/docs/tmp", false) shouldBe false
    r.ignores("a.md", false) shouldBe false
  }

  test("should ignore folders, and everything under them") {
    val r = WvletIgnore.parse("node_modules/\nbuild\n")
    r.ignores("node_modules", true) shouldBe true
    r.ignores("node_modules", false) shouldBe false
    r.ignores("node_modules/x/y.js", false) shouldBe true
    r.ignores("a/build/out", false) shouldBe true
  }

  test("should re-include with !, except under an ignored folder") {
    val r = WvletIgnore.parse("*.md\n!keep.md\nout/\n!out/a.txt\n")
    r.ignores("x.md", false) shouldBe true
    r.ignores("keep.md", false) shouldBe false
    r.ignores("out/a.txt", false) shouldBe true
  }

  test("should support **, ?, character classes, comments, and escapes") {
    val r = WvletIgnore.parse(
      "# comment\n\na/**/z\nlogs/**\nfile?.txt\n[abc].csv\n[!x]y.txt\n\\#hash\n"
    )
    r.ignores("a/z", false) shouldBe true
    r.ignores("a/b/c/z", false) shouldBe true
    r.ignores("logs/x/y", false) shouldBe true
    r.ignores("file1.txt", false) shouldBe true
    r.ignores("file10.txt", false) shouldBe false
    r.ignores("b.csv", false) shouldBe true
    r.ignores("d.csv", false) shouldBe false
    r.ignores("ay.txt", false) shouldBe true
    r.ignores("xy.txt", false) shouldBe false
    r.ignores("#hash", false) shouldBe true
    r.ignores("comment", false) shouldBe false
  }

  test("should skip patterns that match nothing, and keep / out of classes") {
    val r = WvletIgnore.parse("[z-a].log\na[/]b\n[a&&b].txt\n")
    r.ignores("x.log", false) shouldBe false
    r.ignores("a/b", false) shouldBe false
    r.ignores("&.txt", false) shouldBe true
  }

  test("should read classes, ranges, and characters as git does") {
    def ignores(pattern: String, path: String) = WvletIgnore.parse(pattern).ignores(path, false)
    ignores("😀.md", "😀.md") shouldBe true
    ignores("[😀-😂].md", "😁.md") shouldBe true
    ignores("my[[:space:]]f", "my f") shouldBe true
    ignores("my[[:space:]_]f", "my_f") shouldBe true
    ignores("x[[:digit:][:upper:]-]", "x-") shouldBe true
    ignores("x[^[:digit:]]", "x1") shouldBe false
    ignores("x[[:none:]]", "x:") shouldBe false
    ignores("[!-z]q", "mq") shouldBe true
    ignores("[!-z]q", "zq") shouldBe false
    ignores("a[!x]b", "a/b") shouldBe false
    ignores("a[+-9]b", "a/b") shouldBe false
    ignores("a[+-9]b", "a5b") shouldBe true
    ignores("[]a]", "]") shouldBe true
    ignores("[!]a]", "]") shouldBe false
    ignores("[\\]a]", "]") shouldBe true
    ignores("[z-ab]", "b") shouldBe true
    Seq("z", "a", "m").map(ignores("[z-a]", _)) shouldBe Seq(true, false, false)
    Seq("z", "a", "m").map(ignores("[!z-a]", _)) shouldBe Seq(false, true, true)
    Seq("x_y", "x:y", "x[y", "xay").map(ignores("x[[:_]y", _)) shouldBe Seq(true, true, true, false)
    ignores("[ab", "[ab") shouldBe false
    ignores("a**b", "a/b") shouldBe false
    ignores("a**b", "axb") shouldBe true
  }

  test("should always ignore .wvlet and .git at the root") {
    WvletIgnore.empty.ignores(".wvlet", true) shouldBe true
    WvletIgnore.empty.ignores(".wvlet/index.json", false) shouldBe true
    WvletIgnore.empty.ignores(".git/HEAD", false) shouldBe true
    WvletIgnore.empty.ignores("a/.git", true) shouldBe false
  }

end WvletIgnoreTest
