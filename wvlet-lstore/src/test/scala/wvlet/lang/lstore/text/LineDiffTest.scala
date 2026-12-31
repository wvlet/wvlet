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

import wvlet.uni.test.UniTest

import scala.util.Random

class LineDiffTest extends UniTest:
  private def lines(s: String): IndexedSeq[String] = TextLines.split(s)

  // Applies the hunks of a diff of a to b, which must give b back
  private def applied(a: IndexedSeq[String], b: IndexedSeq[String]): IndexedSeq[String] = applied(
    a,
    b,
    LineDiff.diff(a, b)
  )

  private def applied(
      a: IndexedSeq[String],
      b: IndexedSeq[String],
      hunks: Seq[Hunk]
  ): IndexedSeq[String] =
    val out = IndexedSeq.newBuilder[String]
    var pos = 0
    hunks.foreach { h =>
      out ++= a.slice(pos, h.aStart)
      out ++= b.slice(h.bStart, h.bEnd)
      pos = h.aEnd
    }
    out ++= a.drop(pos)
    out.result()

  test("should keep line terminators when splitting") {
    lines("a\nb\r\nc") shouldBe IndexedSeq("a\n", "b\r\n", "c")
    lines("a\n") shouldBe IndexedSeq("a\n")
    lines("") shouldBe IndexedSeq.empty
    lines("x\n\n").mkString shouldBe "x\n\n"
  }

  test("should find no hunk between equal texts") {
    LineDiff.diff(lines("a\nb\n"), lines("a\nb\n")) shouldBe IndexedSeq.empty
  }

  test("should diff insertions, deletions, and replacements") {
    LineDiff.diff(lines("a\nc\n"), lines("a\nb\nc\n")) shouldBe IndexedSeq(Hunk(1, 1, 1, 2))
    LineDiff.diff(lines("a\nb\nc\n"), lines("a\nc\n")) shouldBe IndexedSeq(Hunk(1, 2, 1, 1))
    LineDiff.diff(lines("a\nb\nc\n"), lines("a\nB\nc\n")) shouldBe IndexedSeq(Hunk(1, 2, 1, 2))
    LineDiff.diff(lines("a"), lines("a\n")) shouldBe IndexedSeq(Hunk(0, 1, 0, 1))
  }

  test("should anchor on rare lines rather than on frequent ones") {
    val a = lines("\n\nx\n\n")
    val b = lines("x\n\n\n\n")
    applied(a, b) shouldBe b
    LineDiff.diff(a, b) shouldBe IndexedSeq(Hunk(0, 2, 0, 0), Hunk(3, 3, 1, 3))
    // Without anchors, Myers aligns the blank lines and moves x
    LineDiff.diff(a, b, maxOccurrences = 0) shouldBe IndexedSeq(Hunk(0, 0, 0, 1), Hunk(2, 3, 3, 3))
  }

  test("should turn any text into any other") {
    val rng   = Random(42)
    val vocab = IndexedSeq("a\n", "b\n", "c\n", "\n", "}\n", "x\r\n", "日本\n", "end")
    (0 until 2000).foreach { _ =>
      def gen() = IndexedSeq.fill(rng.nextInt(20))(vocab(rng.nextInt(vocab.size)))
      val a     = gen()
      val b     = gen()
      val hs    = LineDiff.diff(a, b)
      applied(a, b) shouldBe b
      // Hunks are in order, and a common line separates each from the next
      hs.zip(hs.drop(1)).foreach((h, n) => (n.aStart > h.aEnd && n.bStart > h.bEnd) shouldBe true)
      hs.foreach(h => (h.aStart < h.aEnd || h.bStart < h.bEnd) shouldBe true)
    }
  }

  test("should fall back to Myers where every common line repeats often") {
    val a = IndexedSeq.fill(200)("}\n") ++ IndexedSeq("a\n") ++ IndexedSeq.fill(200)("}\n")
    val b = IndexedSeq.fill(150)("}\n") ++ IndexedSeq("b\n") ++ IndexedSeq.fill(250)("}\n")
    applied(a, b) shouldBe b
    LineDiff.diff(a, b).map(h => (h.aEnd - h.aStart) + (h.bEnd - h.bStart)).sum shouldBe 2
  }

  test("should find a shortest edit with the Myers diff") {
    val rng   = Random(3)
    val vocab = IndexedSeq("a\n", "b\n", "c\n", "\n", "}\n")
    // The fewest lines inserted or deleted: n + m - 2 * LCS
    def shortest(a: IndexedSeq[String], b: IndexedSeq[String]): Int =
      val lcs = Array.ofDim[Int](a.size + 1, b.size + 1)
      for
        i <- a.indices.reverse;
        j <- b.indices.reverse
      do
        lcs(i)(j) =
          if a(i) == b(j) then
            lcs(i + 1)(j + 1) + 1
          else
            lcs(i + 1)(j).max(lcs(i)(j + 1))
      a.size + b.size - 2 * lcs(0)(0)
    (0 until 2000).foreach { _ =>
      def gen() = IndexedSeq.fill(rng.nextInt(30))(vocab(rng.nextInt(vocab.size)))
      val a     = gen()
      val b     = gen()
      // No line anchors, so every region goes to Myers
      val hs = LineDiff.diff(a, b, maxOccurrences = 0)
      applied(a, b, hs) shouldBe b
      hs.map(h => (h.aEnd - h.aStart) + (h.bEnd - h.bStart)).sum shouldBe shortest(a, b)
    }
  }

  test("should turn any text into any other when it follows few edits") {
    val rng   = Random(5)
    val vocab = IndexedSeq("a\n", "b\n", "c\n", "\n", "}\n")
    (0 until 2000).foreach { i =>
      def gen() = IndexedSeq.fill(rng.nextInt(60))(vocab(rng.nextInt(vocab.size)))
      val a     = gen()
      val b     = gen()
      applied(a, b, LineDiff.diff(a, b, maxOccurrences = 0, maxEdits = 1 + i % 20)) shouldBe b
    }
  }

  test("should diff long files of a few distinct lines") {
    // Takes minutes when it looks for the shortest edit
    val rng   = Random(7)
    def gen() = IndexedSeq.fill(100000)(s"label ${rng.nextInt(10)}\n")
    val a     = gen()
    val b     = gen()
    applied(a, b) shouldBe b
  }

  test("should diff long files without deep recursion") {
    val a = (0 until 200000).map(i => s"line ${i}\n")
    val b = a
      .zipWithIndex
      .map((l, i) =>
        if i % 2 == 0 then
          l
        else
          s"changed ${i}\n"
      )
    applied(a, b) shouldBe b
  }

  test("should render a unified diff as git does") {
    val a = lines("1\n2\n3\n4\n5\n6\n7\n8\n9\n10\n11\n12\n")
    val b = lines("1\n2\nthree\n4\n5\n6\n7\n8\n9\n10\n11\n12")
    LineDiff.unified(a, b, "a/f", "b/f") shouldBe """--- a/f
        |+++ b/f
        |@@ -1,6 +1,6 @@
        | 1
        | 2
        |-3
        |+three
        | 4
        | 5
        | 6
        |@@ -9,4 +9,4 @@
        | 9
        | 10
        | 11
        |-12
        |+12
        |\ No newline at end of file
        |""".stripMargin
    LineDiff.unified(a, a, "a/f", "b/f") shouldBe ""
    LineDiff.unified(IndexedSeq.empty, lines("x\n"), "a/f", "b/f") shouldBe
      "--- a/f\n+++ b/f\n@@ -0,0 +1 @@\n+x\n"
  }

end LineDiffTest
