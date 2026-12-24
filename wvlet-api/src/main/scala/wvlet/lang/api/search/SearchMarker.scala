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

import scala.collection.mutable.ArrayBuffer

/**
  * Marks the matches of a query in a text, to show why the text was found. It marks the phrases
  * that add to a score, also in a text that doesn't match the whole query, as the row may match by
  * its other columns. For one thread.
  *
  * Columns that the query names are ignored: `title: engine` marks `engine` in any text
  */
class SearchMarker(query: SearchQuery):
  import SearchMarker.*

  private val phrases               = query.phrases.filter(p => query.isScored(p.id))
  private var starts                = new Array[Int](64)
  private var ends                  = new Array[Int](64)
  private var count                 = 0
  private val collect: TermConsumer =
    (_, _, position, start, end) =>
      if position == starts.length then
        starts = java.util.Arrays.copyOf(starts, position * 2)
        ends = java.util.Arrays.copyOf(ends, position * 2)
      starts(position) = start
      ends(position) = end

  private val postings = ScannedPostings(query, Some(collect))

  /** The text with `open` before and `close` after each match. Matches that overlap are one */
  def highlight(text: String, open: String, close: String): String = render(
    text,
    0,
    text.length,
    find(text),
    open,
    close
  )

  /**
    * The part of the text of at most `size` words with the most phrases of the query, its matches
    * marked as in [[highlight]], and [[Ellipsis]] where text is left out. A text without a match
    * gives its beginning. A character of Chinese, Japanese, or Korean text counts as a word
    */
  def snippet(text: String, size: Int, open: String, close: String): String =
    val found = find(text)
    if count <= size then
      render(text, 0, text.length, found, open, close)
    else
      val first = bestStart(found, size)
      val last  = first + size - 1
      val from  =
        if first == 0 then
          0
        else
          starts(first)
      val until =
        if last == count - 1 then
          text.length
        else
          endOf(last)
      val b = StringBuilder()
      if first > 0 then
        b.append(Ellipsis)
      b.append(render(text, from, until, found, open, close))
      if last < count - 1 then
        b.append(Ellipsis)
      b.result()

  /** The matches in the order of their places */
  private def find(text: String): IndexedSeq[Match] =
    postings.clear()
    postings.add(_ => text)
    count = postings.length(0, 0)
    val found = ArrayBuffer.empty[Match]
    phrases.foreach { p =>
      val places = p
        .terms
        .map { t =>
          val cursor = postings.postings(0, t.text, t.isPrefix)
          val set    = java.util.BitSet()
          if cursor.advance(0) == 0 then
            for i <- 0 until cursor.frequency do
              // Where the phrase would start
              if cursor.position(i) >= t.offset then
                set.set(cursor.position(i) - t.offset)
          set
        }
      val all = places.reduce { (a, b) =>
        a.and(b)
        a
      }
      var at = all.nextSetBit(0)
      while at >= 0 do
        val t     = p.terms.last
        val start = at + t.offset
        found += (
          if isGram(t.text) then
            // The grams of a run start at each of its characters
            val last = (start + t.text.codePointCount(0, t.text.length) - 1).min(count - 1)
            Match(p.id, at, last, starts(at), endOf(last))
          else
            Match(p.id, at, start, starts(at), ends(start))
        )
        at = all.nextSetBit(at + 1)
    }
    found.sortBy(m => (m.first, m.last)).toIndexedSeq

  end find

  private def isGram(term: String): Boolean =
    query.analyzer.kind == TermKind.Trigrams ||
      UnicodeTable.classOf(term.codePointAt(0)) == UnicodeTable.Cjk

  /** Where the first character of a gram ends, or a word */
  private def endOf(position: Int): Int =
    if position + 1 < count then
      ends(position).min(starts(position + 1))
    else
      ends(position)

  /** The first word of the best snippet, with the matches in its middle */
  private def bestStart(found: IndexedSeq[Match], size: Int): Int =
    val fitting = found.filter(m => m.last - m.first < size)
    if found.isEmpty then
      0
    else if fitting.isEmpty then
      // Every match is longer than the snippet: show the start of the first one
      found.head.first.min(count - size)
    else
      // Slides a window that starts at each match. A match enters by its end, and leaves by its start
      val entering  = fitting.sortBy(_.last)
      val inside    = new Array[Int](query.phrases.size)
      var distinct  = 0
      var entered   = 0
      var left      = 0
      var best      = 0
      var bestLast  = 0
      var bestScore = (0, 0)
      fitting.foreach { m =>
        while entered < entering.size && entering(entered).last < m.first + size do
          val phrase = entering(entered).phrase
          if inside(phrase) == 0 then
            distinct += 1
          inside(phrase) += 1
          entered += 1
        while fitting(left).first < m.first do
          val phrase = fitting(left).phrase
          inside(phrase) -= 1
          if inside(phrase) == 0 then
            distinct -= 1
          left += 1
        val score = (distinct, entered - left)
        if Ordering[(Int, Int)].gt(score, bestScore) then
          best = m.first
          bestLast = entering(entered - 1).last
          bestScore = score
      }
      (best - (size - 1 - (bestLast - best)) / 2).max(0).min(count - size)
    end if

  end bestStart

  private def render(
      text: String,
      from: Int,
      until: Int,
      found: IndexedSeq[Match],
      open: String,
      close: String
  ): String =
    // Scala's builder has no append of a part of a text
    val b  = java.lang.StringBuilder()
    var at = from
    var i  = 0
    while i < found.length do
      val start = found(i).start.max(at)
      var end   = found(i).end
      i += 1
      while i < found.length && found(i).start < end do
        end = end.max(found(i).end)
        i += 1
      end = end.min(until)
      if start < end then
        b.append(text, at, start).append(open).append(text, start, end).append(close)
        at = end
    b.append(text, at, until)
    b.toString

end SearchMarker

object SearchMarker:
  /** Stands for the text that a snippet leaves out */
  val Ellipsis: String = "…"

  def apply(query: String, analyzer: TextAnalyzer): SearchMarker =
    new SearchMarker(SearchQuery.parseForText(query, analyzer))

  /** A phrase at the terms `first` to `last` of a text, in its chars `start` until `end` */
  private case class Match(phrase: Int, first: Int, last: Int, start: Int, end: Int)

end SearchMarker
