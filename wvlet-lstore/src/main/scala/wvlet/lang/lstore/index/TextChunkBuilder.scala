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
package wvlet.lang.lstore.index

import wvlet.lang.api.search.TextAnalyzer
import wvlet.uni.io.CRC32

import java.util.Arrays

/**
  * Encodes the texts of up to about a million rows as one chunk of a text segment
  * (design/lstore-format.md, Index files). For one thread; [[encode]] leaves it empty for the next
  * chunk
  */
private[index] class TextChunkBuilder(analyzer: TextAnalyzer, fieldCount: Int):
  private val tokenizer = analyzer.newTokenizer()
  private val fields    = Array.fill(fieldCount)(TextFieldBuilder())
  private var rows      = 0

  def rowCount: Int = rows

  /** Whether the chunk should end here */
  def isFull: Boolean =
    rows >= TextSegment.MaxChunkRows || fields.exists(_.termCount >= TextSegment.MaxChunkTerms)

  /** Adds a row; `textOf` gives the text of a field by its index, or null */
  def add(textOf: Int => String): Unit =
    var f = 0
    while f < fieldCount do
      val text  = textOf(f)
      val field = fields(f)
      if text != null then
        tokenizer.tokenize(text, field.consumer)
      field.endRow()
      f += 1
    rows += 1

  /** The chunk's bytes, and where its parts are */
  def encode(): (Array[Byte], TextChunkInfo) =
    val out   = ByteSink(1 << 16)
    val infos = fields.toIndexedSeq.map(_.encode(out, rows))
    val pages = (out.size + TextSegment.PageBytes - 1) / TextSegment.PageBytes
    val crcs  =
      Array.tabulate(pages) { i =>
        val from = i * TextSegment.PageBytes
        CRC32.compute(out.bytes, from, math.min(TextSegment.PageBytes, out.size - from))
      }
    val info = TextChunkInfo(0, out.size, rows, infos, crcs)
    rows = 0
    (Arrays.copyOf(out.bytes, out.size), info)

end TextChunkBuilder

/**
  * The terms of one field of a chunk. Every position of a text has one term, so only ids are kept
  */
private class TextFieldBuilder:
  import wvlet.lang.api.search.TermConsumer

  // The chars of the terms seen so far, one after another
  private var pool     = new Array[Char](1 << 12)
  private var termEnds = new Array[Int](1 << 8)
  private var terms    = 0
  private var slots    = Array.fill(1 << 10)(-1)
  private var ids      = new Array[Int](1 << 10)
  private var used     = 0
  private var lengths  = new Array[Int](1 << 8)
  private var rows     = 0
  private var rowStart = 0

  /** How many terms the texts have, repeated ones included */
  def termCount: Int = used

  val consumer: TermConsumer =
    (chars, length, _, _, _) =>
      if used == ids.length then
        ids = Arrays.copyOf(ids, used * 2)
      ids(used) = idOf(chars, length)
      used += 1

  def endRow(): Unit =
    if rows == lengths.length then
      lengths = Arrays.copyOf(lengths, rows * 2)
    lengths(rows) = used - rowStart
    rowStart = used
    rows += 1

  private def startOf(term: Int): Int =
    if term == 0 then
      0
    else
      termEnds(term - 1)

  private def hash(chars: Array[Char], from: Int, until: Int): Int =
    var h = until - from
    var i = from
    while i < until do
      h = h * 31 + chars(i)
      i += 1
    h ^ (h >>> 15)

  private def idOf(chars: Array[Char], length: Int): Int =
    var slot = hash(chars, 0, length) & (slots.length - 1)
    while slots(slot) >= 0 do
      val term = slots(slot)
      val from = startOf(term)
      if termEnds(term) - from == length then
        var i = 0
        while i < length && pool(from + i) == chars(i) do
          i += 1
        if i == length then
          return term
      slot = (slot + 1) & (slots.length - 1)
    val from = startOf(terms)
    if from + length > pool.length then
      pool = Arrays.copyOf(pool, math.max(pool.length * 2, from + length))
    System.arraycopy(chars, 0, pool, from, length)
    if terms == termEnds.length then
      termEnds = Arrays.copyOf(termEnds, terms * 2)
    termEnds(terms) = from + length
    slots(slot) = terms
    terms += 1
    if terms * 2 > slots.length then
      grow()
    terms - 1

  private def grow(): Unit =
    slots = Array.fill(slots.length * 2)(-1)
    var t = 0
    while t < terms do
      var slot = hash(pool, startOf(t), termEnds(t)) & (slots.length - 1)
      while slots(slot) >= 0 do
        slot = (slot + 1) & (slots.length - 1)
      slots(slot) = t
      t += 1

  def encode(out: ByteSink, rowCount: Int): TextFieldInfo =
    val lengthsAt = out.size
    encodeLengths(out, rowCount)
    // The occurrences by term, in the order of rows and positions
    val starts = new Array[Int](terms + 1)
    var i      = 0
    while i < used do
      starts(ids(i) + 1) += 1
      i += 1
    i = 0
    while i < terms do
      starts(i + 1) += starts(i)
      i += 1
    val next      = Arrays.copyOf(starts, terms)
    val rowOf     = new Array[Int](used)
    val positions = new Array[Int](used)
    var row       = 0
    var at        = 0
    while row < rowCount do
      var p = 0
      while p < lengths(row) do
        val to = next(ids(at))
        next(ids(at)) = to + 1
        rowOf(to) = row
        positions(to) = p
        at += 1
        p += 1
      row += 1
    val names  = Array.tabulate(terms)(t => String(pool, startOf(t), termEnds(t) - startOf(t)))
    val sorted = names.indices.sortBy(names(_)).toArray

    val postings   = PostingsEncoder(rowOf, positions, lengths)
    val dictionary = ByteSink(1 << 12)
    val blocks     = ByteSink(1 << 10)
    var previous   = Array.emptyByteArray
    i = 0
    while i < terms do
      val term = sorted(i)
      val name = TermBytes.of(names(term))
      if i % TextSegment.DictionaryBlockTerms == 0 then
        blocks.fixed(dictionary.size, 4)
        dictionary.varint(postings.size)
        previous = Array.emptyByteArray
      var shared = 0
      while shared < previous.length && shared < name.length && previous(shared) == name(shared) do
        shared += 1
      dictionary.varint(shared)
      dictionary.varint(name.length - shared)
      dictionary.append(name, shared, name.length - shared)
      postings.add(starts(term), starts(term + 1), dictionary)
      previous = name
      i += 1

    val dictionaryAt = out.size
    out.append(blocks)
    out.append(dictionary)
    val postingsAt = out.size
    out.append(postings.out)
    val info = TextFieldInfo(
      used,
      terms,
      lengthsAt,
      dictionaryAt,
      postingsAt,
      out.size - postingsAt
    )
    clear()
    info

  end encode

  private def encodeLengths(out: ByteSink, rowCount: Int): Unit =
    var from = 0
    while from < rowCount do
      val until = math.min(from + TextSegment.LengthBlockRows, rowCount)
      var max   = 0
      var i     = from
      while i < until do
        max = math.max(max, lengths(i))
        i += 1
      val width =
        if max < (1 << 8) then
          1
        else if max < (1 << 16) then
          2
        else
          4
      out.byte(width)
      i = from
      while i < until do
        out.fixed(lengths(i), width)
        i += 1
      from = until

  private def clear(): Unit =
    terms = 0
    used = 0
    rows = 0
    rowStart = 0
    Arrays.fill(slots, -1)

end TextFieldBuilder

/** Encodes the postings of one term after another */
private class PostingsEncoder(rowOf: Array[Int], positions: Array[Int], lengths: Array[Int]):
  import TextSegment.BlockRows

  val out: ByteSink  = ByteSink(1 << 12)
  private val table  = ByteSink(256)
  private val blocks = ByteSink(1 << 10)
  private val places = ByteSink(1 << 10)
  private val rows   = new Array[Int](BlockRows)
  private val counts = new Array[Int](BlockRows)

  def size: Int = out.size

  /** Adds the occurrences `from` until `until`, and describes them in `dictionary` */
  def add(from: Int, until: Int, dictionary: ByteSink): Unit =
    table.clear()
    blocks.clear()
    places.clear()
    var rowCount = 0
    var last     = -1
    var i        = from
    while i < until do
      // One block
      val blockAt  = blocks.size
      val placesAt = places.size
      val before   = last
      var n        = 0
      var max      = 0
      var shortest = Int.MaxValue
      while n < BlockRows && i < until do
        val row = rowOf(i)
        var f   = 0
        var p   = 0
        while i < until && rowOf(i) == row do
          places.varint(positions(i) - p)
          p = positions(i)
          f += 1
          i += 1
        rows(n) = row - last - 1
        counts(n) = f - 1
        max = math.max(max, f)
        shortest = math.min(shortest, lengths(row))
        last = row
        n += 1
      if n == BlockRows then
        blocks.packed(rows, n)
        blocks.packed(counts, n)
      else
        var j = 0
        while j < n do
          if counts(j) == 0 then
            blocks.varint(rows(j) << 1)
          else
            blocks.varint((rows(j) << 1) | 1)
            blocks.varint(counts(j))
          j += 1
      rowCount += n
      table.varint(last - before - 1)
      table.varint(blocks.size - blockAt)
      table.varint(places.size - placesAt)
      table.varint(max)
      table.varint(shortest)
    end while
    val start = out.size
    // One block needs no table: its bounds cost no more to read than its rows
    if rowCount > BlockRows then
      out.append(table)
    out.append(blocks)
    val rowBytes = out.size - start
    out.append(places)
    dictionary.varint(rowCount)
    dictionary.varint(rowBytes)
    dictionary.varint(places.size)

  end add

end PostingsEncoder
