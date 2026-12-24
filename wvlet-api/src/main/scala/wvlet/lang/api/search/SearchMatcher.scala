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

import PostingsCursor.End

/**
  * Runs a query over one source: gives its statistics, and then the rows that match, in ascending
  * order, with what their scores need. For one thread, and one pass.
  * {{{
  *   val statistics = sources.map(s => SearchMatcher(query, s).statistics).reduce(_ + _)
  *   val bm25       = Bm25(statistics)
  *   for s <- sources do
  *     val m = SearchMatcher(query, s)
  *     while m.next() do
  *       emit(m.row, m.score(bm25))
  * }}}
  */
class SearchMatcher(query: SearchQuery, source: PostingsSource):
  import SearchMatcher.*

  private val root: Cursor       = query.root.map(cursorOf(_, source)).getOrElse(NoRows)
  private val counts: Array[Int] = new Array[Int](query.phrases.size)
  private val fieldCount         = query.fields.size

  /** The row of the last `next` that returned true */
  def row: Int = root.row

  /** Moves to the next live row that matches. False after the last one */
  def next(): Boolean =
    var r = root.row
    while
      r = root.advance(r + 1)
      r != End && !source.isLive(r)
    do
      (
    )
    if r == End then
      false
    else
      java.util.Arrays.fill(counts, 0)
      root.count(counts)
      true

  /**
    * How many times the row has a phrase of the query, over all fields. 0 for a phrase in an
    * alternative (of an OR) that doesn't match the row as a whole, or in an excluded part
    */
  def frequency(phrase: Int): Int = counts(phrase)

  /** The number of terms of the row, over all searched fields */
  def length: Int =
    var sum = 0
    var f   = 0
    while f < fieldCount do
      sum += source.length(f, row)
      f += 1
    sum

  /** The score of the row */
  def score(bm25: Bm25): Double =
    var sum = 0.0
    val len = length
    var i   = 0
    while i < counts.length do
      if counts(i) > 0 then
        sum += bm25.score(i, counts(i), len)
      i += 1
    sum

  /** The source's part of the statistics. Does not move this matcher */
  def statistics: SearchStatistics = SearchStatistics(
    rowCount = source.liveRowCount,
    totalLength = query.fields.indices.map(source.totalLength).sum,
    phraseRowCounts = query
      .phrases
      .map { p =>
        if query.isScored(p.id) then
          countRows(p)
        else
          0L
      }
  )

  private def countRows(phrase: SearchNode.Phrase): Long =
    val cursor = cursorOf(phrase, source)
    var n      = 0L
    var r      = cursor.advance(0)
    while r != End do
      if source.isLive(r) then
        n += 1
      r = cursor.advance(r + 1)
    n

end SearchMatcher

object SearchMatcher:
  /** Rows of a part of the query. Moves as a PostingsCursor does */
  private trait Cursor:
    def row: Int
    def advance(target: Int): Int

    /** Sets the number of occurrences in the current row for each phrase that adds to the score */
    def count(counts: Array[Int]): Unit

  private object NoRows extends Cursor:
    override def row: Int                        = End
    override def advance(target: Int): Int       = End
    override def count(counts: Array[Int]): Unit = ()

  private def cursorOf(node: SearchNode, source: PostingsSource): Cursor =
    node match
      case SearchNode.Phrase(id, terms, fields) =>
        PhraseCursor(
          id,
          fields
            .map { field =>
              val postings = terms.map(t => source.postings(field, t.text, t.isPrefix)).toArray
              if postings.length == 1 then
                TermInField(postings(0))
              else
                TermsInField(postings, terms.map(_.offset).toArray)
            }
            .toArray
        )
      case SearchNode.And(nodes) =>
        AndCursor(nodes.map(cursorOf(_, source)).toArray)
      case SearchNode.Or(nodes) =>
        OrCursor(nodes.map(cursorOf(_, source)).toArray)
      case SearchNode.Not(node, excluded) =>
        NotCursor(cursorOf(node, source), cursorOf(excluded, source))

  /** Rows with a phrase in one field */
  private trait FieldCursor:
    def row: Int
    def advance(target: Int): Int
    def frequency: Int

  private class TermInField(postings: PostingsCursor) extends FieldCursor:
    override def row: Int                  = postings.row
    override def advance(target: Int): Int = postings.advance(target)
    override def frequency: Int            = postings.frequency

  private class TermsInField(postings: Array[PostingsCursor], offsets: Array[Int])
      extends FieldCursor:
    private var current = -1
    private var found   = 0
    private val at      = new Array[Int](postings.length)

    override def row: Int       = current
    override def frequency: Int = found

    override def advance(target: Int): Int =
      if current < target then
        var r = target
        while
          r = alignRows(postings.length, r)(i => t => postings(i).advance(t))
          found =
            if r == End then
              0
            else
              countPhrases()
          r != End && found == 0
        do
          r += 1
        current = r
      current

    // Every occurrence of the first term is the start of at most one phrase
    private def countPhrases(): Int =
      java.util.Arrays.fill(at, 0)
      var n     = 0
      var first = 0
      val count = postings(0).frequency
      while first < count do
        val start   = postings(0).position(first)
        var i       = 1
        var matches = true
        while matches && i < postings.length do
          val p      = postings(i)
          val wanted = start + offsets(i)
          while at(i) < p.frequency && p.position(at(i)) < wanted do
            at(i) += 1
          if at(i) == p.frequency then
            // No later start can match either
            return n
          matches = p.position(at(i)) == wanted
          i += 1
        if matches then
          n += 1
        first += 1
      n

  end TermsInField

  /** The first row at or after the target that all cursors have */
  private inline def alignRows(size: Int, target: Int)(inline advance: Int => Int => Int): Int =
    var row     = target
    var aligned = 0
    var i       = 0
    while aligned < size && row != End do
      val r = advance(i)(row)
      if r == row then
        aligned += 1
      else
        row = r
        aligned = 1
      i += 1
      if i == size then
        i = 0
    row

  private class PhraseCursor(id: Int, fields: Array[FieldCursor]) extends Cursor:
    private var current = -1

    override def row: Int = current

    override def advance(target: Int): Int =
      if current < target then
        var min = End
        var i   = 0
        while i < fields.length do
          min = math.min(min, fields(i).advance(target))
          i += 1
        current = min
      current

    override def count(counts: Array[Int]): Unit =
      var i = 0
      while i < fields.length do
        if fields(i).row == current then
          counts(id) += fields(i).frequency
        i += 1

  private class AndCursor(nodes: Array[Cursor]) extends Cursor:
    private var current = -1

    override def row: Int = current

    override def advance(target: Int): Int =
      if current < target then
        current = alignRows(nodes.length, target)(i => t => nodes(i).advance(t))
      current

    override def count(counts: Array[Int]): Unit = nodes.foreach(_.count(counts))

  private class OrCursor(nodes: Array[Cursor]) extends Cursor:
    private var current = -1

    override def row: Int = current

    override def advance(target: Int): Int =
      if current < target then
        var min = End
        var i   = 0
        while i < nodes.length do
          min = math.min(min, nodes(i).advance(target))
          i += 1
        current = min
      current

    override def count(counts: Array[Int]): Unit = nodes.foreach { n =>
      if n.row == current then
        n.count(counts)
    }

  private class NotCursor(node: Cursor, excluded: Cursor) extends Cursor:
    override def row: Int = node.row

    override def advance(target: Int): Int =
      var r = node.advance(target)
      while r != End && excluded.advance(r) == r do
        r = node.advance(r + 1)
      r

    override def count(counts: Array[Int]): Unit = node.count(counts)

end SearchMatcher
