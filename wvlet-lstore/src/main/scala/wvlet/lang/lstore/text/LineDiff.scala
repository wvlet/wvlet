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

import scala.collection.mutable

/**
  * One change between two sequences of lines: lines `[aStart, aEnd)` of the old side are replaced
  * by lines `[bStart, bEnd)` of the new side. An empty old range is an insertion before `aStart`,
  * and an empty new range a deletion
  */
case class Hunk(aStart: Int, aEnd: Int, bStart: Int, bEnd: Int):
  def isInsertion: Boolean = aStart == aEnd
  def isDeletion: Boolean  = bStart == bEnd

/**
  * A line differ: the histogram diff of git's `--diff-algorithm=histogram`, which anchors on the
  * rarest common lines, with a Myers diff for regions whose common lines all repeat more than
  * [[MaxOccurrences]] times. Lines keep their terminators ([[TextLines.split]]), so two lines that
  * differ only in `\r\n` against `\n` differ
  */
object LineDiff:
  /** A line occurring more often than this in a region is not an anchor, as in git */
  val MaxOccurrences = 64

  // How many edits from each end the Myers diff follows before it splits a region where it is. The
  // shortest edit of long files with few distinct lines would take time quadratic in their length
  private val MaxEdits = 256

  /** The hunks that turn `a` into `b`, in order, each separated from the next by a common line */
  def diff(a: IndexedSeq[String], b: IndexedSeq[String]): IndexedSeq[Hunk] = diff(
    a,
    b,
    MaxOccurrences
  )

  /**
    * [[diff]] with lines occurring more than `maxOccurrences` times in a region never anchors, and
    * at most `maxEdits` edits followed from each end of a region
    */
  private[text] def diff(
      a: IndexedSeq[String],
      b: IndexedSeq[String],
      maxOccurrences: Int,
      maxEdits: Int = MaxEdits
  ): IndexedSeq[Hunk] =
    // Lines as ints, so comparisons don't compare strings
    val ids                           = mutable.HashMap.empty[String, Int]
    def id(s: String): Int            = ids.getOrElseUpdate(s, ids.size)
    val ai                            = a.map(id).toArray
    val bi                            = b.map(id).toArray
    val matchOfA                      = Array.fill(ai.length)(-1)
    val matchedB                      = Array.fill(bi.length)(false)
    def matched(i: Int, j: Int): Unit =
      matchOfA(i) = j
      matchedB(j) = true
    Regions(ai, bi, matched, maxOccurrences, maxEdits).run()
    hunksOf(matchOfA, matchedB)

  /** The hunks between the matched lines: `matchOfA(i)` is the line of b that line i matches */
  private def hunksOf(matchOfA: Array[Int], matchedB: Array[Boolean]): IndexedSeq[Hunk] =
    val out = IndexedSeq.newBuilder[Hunk]
    var i   = 0
    var j   = 0
    while i < matchOfA.length || j < matchedB.length do
      if i < matchOfA.length && matchOfA(i) == j then
        i += 1
        j += 1
      else
        val si = i
        val sj = j
        while i < matchOfA.length && matchOfA(i) < 0 do
          i += 1
        while j < matchedB.length && !matchedB(j) do
          j += 1
        out += Hunk(si, i, sj, j)
    out.result()

  /**
    * Matches lines of `a` and `b` region by region, with an explicit stack of regions, so deep
    * splits of long files don't overflow the thread's stack
    */
  private class Regions(
      a: Array[Int],
      b: Array[Int],
      matched: (Int, Int) => Unit,
      maxOccurrences: Int,
      maxEdits: Int
  ):
    // Each region: a0, a1, b0, b1, and whether it falls back to Myers
    private val work = mutable.Stack.empty[(Int, Int, Int, Int, Boolean)]

    def run(): Unit =
      work.push((0, a.length, 0, b.length, false))
      while work.nonEmpty do
        val (a0, a1, b0, b1, myers) = work.pop()
        region(a0, a1, b0, b1, myers)

    private def region(a0: Int, a1: Int, b0: Int, b1: Int, myers: Boolean): Unit =
      // Common prefix and suffix
      var s0 = a0
      var t0 = b0
      while s0 < a1 && t0 < b1 && a(s0) == b(t0) do
        matched(s0, t0)
        s0 += 1
        t0 += 1
      var s1 = a1
      var t1 = b1
      while s1 > s0 && t1 > t0 && a(s1 - 1) == b(t1 - 1) do
        s1 -= 1
        t1 -= 1
        matched(s1, t1)
      if s0 < s1 && t0 < t1 then
        if myers then
          middleSnake(s0, s1, t0, t1)
        else
          histogram(s0, s1, t0, t1)

    /** Splits the region at the longest match among those of its rarest common lines */
    private def histogram(a0: Int, a1: Int, b0: Int, b1: Int): Unit =
      val positions = mutable.HashMap.empty[Int, mutable.ArrayBuffer[Int]]
      var i         = a0
      while i < a1 do
        positions.getOrElseUpdate(a(i), mutable.ArrayBuffer.empty) += i
        i += 1
      def count(line: Int): Int = positions(line).size
      var hasCommon             = false
      var bestCount             = maxOccurrences
      var bestA0                = -1
      var bestA1                = -1
      var bestB0                = -1
      var bestB1                = -1
      var j                     = b0
      while j < b1 do
        var next = j + 1
        positions.get(b(j)) match
          case Some(ps) =>
            hasCommon = true
            if ps.size <= bestCount then
              ps.foreach { p =>
                var as = p
                var ae = p + 1
                var bs = j
                var be = j + 1
                var rc = ps.size
                while as > a0 && bs > b0 && a(as - 1) == b(bs - 1) do
                  as -= 1
                  bs -= 1
                  rc = rc.min(count(a(as)))
                while ae < a1 && be < b1 && a(ae) == b(be) do
                  rc = rc.min(count(a(ae)))
                  ae += 1
                  be += 1
                if be > next then
                  next = be
                // Among equally rare and long matches, the one nearest the middle keeps splits
                // balanced, so a file of unique lines changed throughout costs n log n
                def offCenter(x: Int) = (2 * x + (ae - as) - (a0 + a1)).abs
                if rc < bestCount ||
                  (rc == bestCount && ae - as > bestA1 - bestA0) || (
                    rc == bestCount && ae - as == bestA1 - bestA0 &&
                      offCenter(as) < offCenter(bestA0)
                  )
                then
                  bestCount = rc
                  bestA0 = as
                  bestA1 = ae
                  bestB0 = bs
                  bestB1 = be
              }
            end if
          case None =>
        end match
        j = next
      end while
      if bestA0 >= 0 then
        var k = 0
        while k < bestA1 - bestA0 do
          matched(bestA0 + k, bestB0 + k)
          k += 1
        work.push((bestA1, a1, bestB1, b1, false))
        work.push((a0, bestA0, b0, bestB0, false))
      else if hasCommon then
        work.push((a0, a1, b0, b1, true))

    end histogram

    /**
      * Myers' linear-space diff: finds the middle snake of an optimal edit path and splits the
      * region there (E. Myers, "An O(ND) difference algorithm and its variations", 1986). When the
      * path has more than twice `maxEdits` edits, it splits where the edits from the start came
      * furthest
      */
    private def middleSnake(a0: Int, a1: Int, b0: Int, b1: Int): Unit =
      val n      = a1 - a0
      val m      = b1 - b0
      val delta  = n - m
      val odd    = (delta & 1) != 0
      val max    = ((n + m + 1) / 2).min(maxEdits)
      val offset = max + 1
      // By diagonal, those of vb counted from the one of the end
      val vf = Array.fill(2 * offset + 1)(0)
      val vb = Array.fill(2 * offset + 1)(0)
      vf(offset + 1) = 0
      vb(offset - 1) = n
      // The snake found: (x, y) to (u, v), relative to a0 and b0
      var snake = Option.empty[(Int, Int, Int, Int)]
      var d     = 0
      while snake.isEmpty && d <= max do
        var k = -d
        while snake.isEmpty && k <= d do
          var x =
            if k == -d || (k != d && vf(offset + k - 1) < vf(offset + k + 1)) then
              vf(offset + k + 1)
            else
              vf(offset + k - 1) + 1
          var y  = x - k
          val sx = x
          val sy = y
          while x < n && y < m && a(a0 + x) == b(b0 + y) do
            x += 1
            y += 1
          vf(offset + k) = x
          if odd && k >= delta - (d - 1) && k <= delta + (d - 1) && x >= vb(offset + k - delta) then
            snake = Some((sx, sy, x, y))
          k += 2
        k = -d
        while snake.isEmpty && k <= d do
          val kk = k + delta
          var x  =
            if k == d || (k != -d && vb(offset + k - 1) < vb(offset + k + 1) - 1) then
              vb(offset + k - 1)
            else
              vb(offset + k + 1) - 1
          var y  = x - kk
          val ex = x
          val ey = y
          while x > 0 && y > 0 && a(a0 + x - 1) == b(b0 + y - 1) do
            x -= 1
            y -= 1
          vb(offset + k) = x
          if !odd && kk >= -d && kk <= d && vf(offset + kk) >= x then
            snake = Some((x, y, ex, ey))
          k += 2
        d += 1
      end while
      if snake.isEmpty && max == maxEdits then
        snake = (-max to max by 2)
          .map(k => (vf(offset + k), vf(offset + k) - k))
          .filter((x, y) => x <= n && y <= m)
          .maxByOption(_ + _)
          .map((x, y) => (x, y, x, y))
      snake match
        case Some((x, y, u, v)) if !(x == 0 && y == 0 && u == 0 && v == 0) && !(x == n && y == m) =>
          var k = 0
          while k < u - x do
            matched(a0 + x + k, b0 + y + k)
            k += 1
          work.push((a0 + u, a1, b0 + v, b1, true))
          work.push((a0, a0 + x, b0, b0 + y, true))
        case _ =>
        // No split makes progress: the whole region is one change
    end middleSnake

  end Regions

  /**
    * A unified diff of `a` and `b` (lines with terminators), as `git diff` prints one: `---` and
    * `+++` headers naming `aName` and `bName`, then hunks with `context` common lines around each
    * change. Empty when the two are equal
    */
  def unified(
      a: IndexedSeq[String],
      b: IndexedSeq[String],
      aName: String,
      bName: String,
      context: Int = 3
  ): String =
    val hunks = diff(a, b)
    if hunks.isEmpty then
      ""
    else
      val out = StringBuilder()
      out ++= s"--- ${aName}\n+++ ${bName}\n"
      def line(prefix: Char, s: String): Unit =
        out += prefix
        out ++= s
        if !s.endsWith("\n") then
          out ++= "\n\\ No newline at end of file\n"
      // Groups of hunks whose context would touch
      val groups = mutable.ArrayBuffer(mutable.ArrayBuffer(hunks.head))
      hunks
        .tail
        .foreach { h =>
          if h.aStart - groups.last.last.aEnd <= 2 * context then
            groups.last += h
          else
            groups += mutable.ArrayBuffer(h)
        }
      groups.foreach { g =>
        val first                               = g.head
        val last                                = g.last
        val aStart                              = (first.aStart - context).max(0)
        val aEnd                                = (last.aEnd + context).min(a.length)
        val bStart                              = first.bStart - (first.aStart - aStart)
        val bEnd                                = last.bEnd + (aEnd - last.aEnd)
        def range(start: Int, len: Int): String =
          val s =
            if len == 0 then
              start
            else
              start + 1
          if len == 1 then
            s"${s}"
          else
            s"${s},${len}"
        out ++= s"@@ -${range(aStart, aEnd - aStart)} +${range(bStart, bEnd - bStart)} @@\n"
        var pos = aStart
        g.foreach { h =>
          (pos until h.aStart).foreach(i => line(' ', a(i)))
          (h.aStart until h.aEnd).foreach(i => line('-', a(i)))
          (h.bStart until h.bEnd).foreach(j => line('+', b(j)))
          pos = h.aEnd
        }
        (pos until aEnd).foreach(i => line(' ', a(i)))
      }
      out.result()
    end if

  end unified

end LineDiff
