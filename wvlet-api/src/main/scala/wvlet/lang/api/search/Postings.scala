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

import java.util.Arrays

/** The rows that have a term, in ascending order. It starts before the first row */
trait PostingsCursor:
  /** The current row, -1 before the first one, or [[PostingsCursor.End]] after the last one */
  def row: Int

  /**
    * Moves to the first row at or after the target, and returns it. Stays when the current row is
    * already there
    */
  def advance(target: Int): Int

  /** How many times the current row has the term. At least 1 */
  def frequency: Int

  /** The position of the i-th occurrence in the current row, in ascending order */
  def position(i: Int): Int

  /**
    * Finds the block of rows that has the first row at or after the target, without moving to it,
    * and returns the last row the block may have. [[maxFrequency]] and [[minLength]] then hold for
    * the rows from the target up to that one. Targets must not decrease. Without blocks, all rows
    * are in one that nothing is known of
    */
  def findBlock(target: Int): Int = PostingsCursor.End

  /** No row of the found block has the term more often. 0 when there is no such row */
  def maxFrequency: Int = Int.MaxValue

  /** No row of the found block that has the term is shorter in the cursor's field */
  def minLength: Int = 0

object PostingsCursor:
  /** The row after the last one */
  final val End: Int = Int.MaxValue

  val empty: PostingsCursor =
    new PostingsCursor:
      override def row: Int                  = End
      override def advance(target: Int): Int = End
      override def frequency: Int            = 0
      override def maxFrequency: Int         = 0
      override def position(i: Int): Int     = throw IndexOutOfBoundsException(i.toString)

/**
  * The terms of a set of rows, such as a batch of a scan or a data file with an index. Rows are
  * numbered from 0 within it, and fields are the columns of the query in its order.
  *
  * A search over any split of a table's rows into sources gives the same rows and scores, provided
  * that every source gives what a [[ScannedPostings]] of its rows would.
  */
trait PostingsSource:
  /** The number of rows, live or not */
  def rowCount: Int

  /** False for a row that is deleted. It can't match, and isn't part of the statistics */
  def isLive(row: Int): Boolean

  /** The number of live rows, also counting those without any text */
  def liveRowCount: Long

  /** The number of terms in a field of a row. 0 for NULL */
  def length(field: Int, row: Int): Int

  /** The sum of `length` over the live rows */
  def totalLength(field: Int): Long

  /**
    * A new cursor over the rows that have a term in a field. It may include deleted rows.
    *
    * @param isPrefix
    *   find all terms that start with `term`. A row's occurrences of them are merged, in the order
    *   of their positions
    */
  def postings(field: Int, term: String, isPrefix: Boolean): PostingsCursor

  /** The number of rows, live or not, that have a term in a field, if known without a cursor */
  def termRowCount(field: Int, term: String): Option[Long] = None

/**
  * The postings of the terms of one query, made by reading the texts of rows. For one thread
  *
  * @param listener
  *   receives every term of the texts too, for their places
  */
class ScannedPostings(query: SearchQuery, listener: Option[TermConsumer] = None)
    extends PostingsSource:
  private case class Key(text: String, isPrefix: Boolean)

  private val tokenizer = query.analyzer.newTokenizer()

  private val keys: Array[Key] =
    query.phrases.flatMap(_.terms).map(t => Key(t.text, t.isPrefix)).distinct.toArray

  private val keyIndex: Map[Key, Int] = keys.zipWithIndex.toMap

  // Open addressing over the exact terms, so that a term of the text is looked up from its chars.
  // -1 is an empty slot
  private val slots: Array[Int] =
    val size  = Integer.highestOneBit(keys.length.max(1)) * 4
    val table = Array.fill(size)(-1)
    for
      (key, i) <- keys.zipWithIndex
      if !key.isPrefix
    do
      var slot = hash(key.text.toCharArray, key.text.length) & (size - 1)
      while table(slot) >= 0 do
        slot = (slot + 1) & (size - 1)
      table(slot) = i
    table

  private val prefixes: Array[Int] = keys.indices.filter(i => keys(i).isPrefix).toArray

  private val fieldCount                = query.fields.size
  private val lists: Array[PostingList] = Array.fill(fieldCount * keys.length)(PostingList())

  private var rows                       = 0
  private val lengths: Array[Array[Int]] = Array.fill(fieldCount)(new Array[Int](16))
  private val totals: Array[Long]        = new Array[Long](fieldCount)
  private var field                      = 0

  private val collect: TermConsumer =
    (chars, length, position, _, _) =>
      if keys.length > 0 then
        var slot = hash(chars, length) & (slots.length - 1)
        while slots(slot) >= 0 do
          val key = slots(slot)
          if keys(key).text.length == length && startsWith(chars, length, keys(key).text) then
            lists(field * keys.length + key).add(rows, position)
          slot = (slot + 1) & (slots.length - 1)
        var i = 0
        while i < prefixes.length do
          if startsWith(chars, length, keys(prefixes(i)).text) then
            lists(field * keys.length + prefixes(i)).add(rows, position)
          i += 1

  private val consumer: TermConsumer =
    listener match
      case None =>
        collect
      case Some(l) =>
        (chars, length, position, start, end) =>
          collect.accept(chars, length, position, start, end)
          l.accept(chars, length, position, start, end)

  private def hash(chars: Array[Char], length: Int): Int =
    var h = length
    var i = 0
    while i < length do
      h = h * 31 + chars(i)
      i += 1
    h ^ (h >>> 15)

  private def startsWith(chars: Array[Char], length: Int, prefix: String): Boolean =
    var i = 0
    while i < prefix.length && i < length && chars(i) == prefix.charAt(i) do
      i += 1
    i == prefix.length

  /**
    * Adds a row
    *
    * @param textOf
    *   the text of a field by its index, or null
    */
  def add(textOf: Int => String): Unit =
    field = 0
    while field < fieldCount do
      val text   = textOf(field)
      val length =
        if text == null then
          0
        else
          tokenizer.tokenize(text, consumer)
      if rows == lengths(field).length then
        lengths(field) = Arrays.copyOf(lengths(field), rows * 2)
      lengths(field)(rows) = length
      totals(field) += length
      field += 1
    rows += 1

  /** Forgets the rows, to be used for the next ones */
  def clear(): Unit =
    rows = 0
    Arrays.fill(totals, 0L)
    lists.foreach(_.clear())

  override def rowCount: Int                     = rows
  override def isLive(row: Int): Boolean         = true
  override def liveRowCount: Long                = rows
  override def length(field: Int, row: Int): Int = lengths(field)(row)
  override def totalLength(field: Int): Long     = totals(field)
  override def postings(field: Int, term: String, isPrefix: Boolean): PostingsCursor =
    keyIndex.get(Key(term, isPrefix)) match
      case None =>
        throw StatusCode.INVALID_ARGUMENT.newException(s"'${term}' is not a term of the query")
      case Some(key) =>
        lists(field * keys.length + key).cursor

end ScannedPostings

/** The rows and positions of one term, in arrays that grow */
private class PostingList:
  private var rows = new Array[Int](8)
  // Where the positions of each row start
  private var starts    = new Array[Int](8)
  private var count     = 0
  private var positions = new Array[Int](8)
  private var used      = 0

  def clear(): Unit =
    count = 0
    used = 0

  def add(row: Int, position: Int): Unit =
    if count == 0 || rows(count - 1) != row then
      if count == rows.length then
        rows = Arrays.copyOf(rows, count * 2)
        starts = Arrays.copyOf(starts, count * 2)
      rows(count) = row
      starts(count) = used
      count += 1
    if used == positions.length then
      positions = Arrays.copyOf(positions, used * 2)
    positions(used) = position
    used += 1

  def cursor: PostingsCursor =
    new PostingsCursor:
      private var at = -1

      override def row: Int =
        if at < 0 then
          -1
        else if at < count then
          rows(at)
        else
          PostingsCursor.End

      override def advance(target: Int): Int =
        if at < 0 then
          at = 0
        while at < count && rows(at) < target do
          at += 1
        row

      override def frequency: Int =
        val end =
          if at + 1 < count then
            starts(at + 1)
          else
            used
        end - starts(at)

      override def position(i: Int): Int = positions(starts(at) + i)

end PostingList
