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
package wvlet.lang.lstore.text

import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.*
import wvlet.uni.test.UniTest

import scala.util.Random

class Diff3Test extends UniTest:
  test("should take the side that changed") {
    val base = "a\nb\nc\n"
    Diff3.merge(base, "a\nB\nc\n", base) shouldBe Diff3.Result("a\nB\nc\n", 0)
    Diff3.merge(base, base, "a\nb\nC\n") shouldBe Diff3.Result("a\nb\nC\n", 0)
  }

  test("should merge changes of separate lines") {
    Diff3.merge("a\nb\nc\nd\ne\n", "A\nb\nc\nd\ne\n", "a\nb\nc\nd\nE\n") shouldBe
      Diff3.Result("A\nb\nc\nd\nE\n", 0)
  }

  test("should take a change made on both sides once") {
    Diff3.merge("a\nb\n", "a\nx\nb\n", "a\nx\nb\n") shouldBe Diff3.Result("a\nx\nb\n", 0)
  }

  test("should write a conflict with git's diff3 markers") {
    Diff3.merge("a\nb\nc\n", "a\nX\nc\n", "a\nY\nc\n") shouldBe
      Diff3.Result("a\n<<<<<<< ours\nX\n||||||| base\nb\n=======\nY\n>>>>>>> theirs\nc\n", 1)
  }

  test("should conflict on changes of adjacent lines, as git does") {
    Diff3.merge("a\nb\nc\nd\n", "a\nB\nc\nd\n", "a\nb\nC\nd\n").conflicts shouldBe 1
  }

  test("should end a conflict side without a final newline before the marker") {
    Diff3.merge("a", "b", "c") shouldBe
      Diff3.Result("<<<<<<< ours\nb\n||||||| base\na\n=======\nc\n>>>>>>> theirs\n", 1)
  }

  test("should keep CRLF line endings, markers included") {
    Diff3.merge("a\r\nb\r\n", "a\r\nX\r\n", "a\r\nY\r\n").text shouldBe
      "a\r\n<<<<<<< ours\r\nX\r\n||||||| base\r\nb\r\n=======\r\nY\r\n>>>>>>> theirs\r\n"
  }

  private val vocab = IndexedSeq("a\n", "b\n", "c\n", "\n", "}\n", "x\r\n", "日本\n")

  private def edit(rng: Random, lines: IndexedSeq[String]): IndexedSeq[String] =
    var out = lines
    (0 until rng.nextInt(4)).foreach { _ =>
      val r = rng.nextInt(3)
      if out.isEmpty || r == 0 then
        out = out.patch(rng.nextInt(out.size + 1), Seq(vocab(rng.nextInt(vocab.size))), 0)
      else if r == 1 then
        out = out.patch(rng.nextInt(out.size), Nil, 1)
      else
        out = out.updated(rng.nextInt(out.size), vocab(rng.nextInt(vocab.size)))
    }
    out

  test("should merge to the other side when one side equals the base, and be symmetric") {
    val rng = Random(7)
    (0 until 1000).foreach { _ =>
      val base   = IndexedSeq.fill(rng.nextInt(12))(vocab(rng.nextInt(vocab.size))).mkString
      val ours   = edit(rng, TextLines.split(base)).mkString
      val theirs = edit(rng, TextLines.split(base)).mkString
      Diff3.merge(base, base, theirs) shouldBe Diff3.Result(theirs, 0)
      Diff3.merge(base, ours, base) shouldBe Diff3.Result(ours, 0)
      Diff3.merge(base, ours, ours) shouldBe Diff3.Result(ours, 0)
      val ab = Diff3.merge(base, ours, theirs)
      val ba = Diff3.merge(base, theirs, ours)
      ab.conflicts shouldBe ba.conflicts
      if ab.isClean then
        ab.text shouldBe ba.text
    }
  }

  test("should merge edits of regions a common line apart without conflict") {
    val rng = Random(11)
    (0 until 500).foreach { _ =>
      // Distinct base lines, so each edit stays in its own half
      val n      = 4 + rng.nextInt(10)
      val base   = (0 until 2 * n + 1).map(i => s"line ${i}\n")
      val ours   = (edit(rng, base.take(n)) ++ base.drop(n)).mkString
      val theirs = (base.take(n + 1) ++ edit(rng, base.drop(n + 1))).mkString
      val merged = Diff3.merge(base.mkString, ours, theirs)
      merged.isClean shouldBe true
      // Both edits are in the result
      merged.text shouldBe (
        TextLines.split(ours).take(TextLines.split(ours).size - (n + 1)) ++
          TextLines.split(theirs).drop(n)
      ).mkString
    }
  }

  test("should merge as git merge-file --diff3 does") {
    val file = Seq("spec", "../spec", "../../spec")
      .map(d => IOPath.parse(s"${d}/text-merge/diff3-cases.json"))
      .find(FileSystem.isFile)
      .getOrElse(fail("spec/text-merge/diff3-cases.json is missing"))
    val cases =
      JSON.parse(FileSystem.readString(file)) match
        case JSONArray(cs) =>
          cs.map {
            case JSONObject(fs) =>
              fs.toMap
            case other =>
              fail(s"Not a case: ${other}")
          }
        case other =>
          fail(s"Not a list of cases: ${other}")
    def str(m: Map[String, JSONValue], k: String): String =
      m(k) match
        case JSONString(s) =>
          s
        case _ =>
          ""
    def num(m: Map[String, JSONValue], k: String): Long =
      m(k) match
        case JSONLong(n) =>
          n
        case _ =>
          -1L
    val results = cases.map(c => (c, Diff3.merge(str(c, "base"), str(c, "ours"), str(c, "theirs"))))
    results.foreach { (c, r) =>
      r.conflicts.toLong shouldBe num(c, "conflicts")
      if r.isClean then
        r.text shouldBe str(c, "merged")
    }
    // git slides ambiguous hunks (its indent heuristic), so a few conflicts span other lines
    results.count((c, r) => r.text != str(c, "merged")) <= 3 shouldBe true
  }

end Diff3Test
