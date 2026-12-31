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
package wvlet.lang.engine.catalog

import wvlet.lang.api.StatusCode
import wvlet.lang.engine.exec.QueryToken
import wvlet.lang.engine.vector.PType

import java.nio.charset.StandardCharsets

/**
  * Reads the records of a CSV text from the record that starts at `start`, holding one window of
  * the text, of `window` bytes unless a record is longer. The fields of the record that [[next]]
  * read are bytes `starts(i)` until `ends(i)` of [[data]], and `escaped(i)` when they hold doubled
  * quotes.
  *
  * Any text reads as records, as uni's lenient parser with ragged rows does: a quote inside an
  * unquoted field is text, a quoted field with text after its closing quote, or without one, is
  * read again as unquoted text, and lines end at `\n`, `\r\n`, or `\r`. A record of one empty value
  * is skipped, or with `keepBlank` read as such: it is a row of a file of one column. What a record
  * holds depends only on the text from its start, so that a text can be read from any record.
  */
private[catalog] final class CsvRecords(
    reader: TextInput.Reader,
    size: Long,
    delimiter: Byte,
    start: Long,
    window: Int,
    keepBlank: Boolean = false
):
  import CsvRecords.*

  // The text from `base`, up to `limit`
  private var buf: Array[Byte] = new Array[Byte](math.max(window, MinWindow))
  private var base: Long       = start
  private var limit: Int       = 0

  // Where the next record starts in the window
  private var pos: Int = 0

  private var fieldStarts  = new Array[Int](16)
  private var fieldEnds    = new Array[Int](16)
  private var fieldEscaped = new Array[Boolean](16)
  private var fields       = 0

  // No quote is at or after this position of the text
  private var noQuoteFrom: Long = Long.MaxValue

  // What closes reads of the text outside the window
  private var ahead: Array[Byte] = null

  def data: Array[Byte]       = buf
  def starts: Array[Int]      = fieldStarts
  def ends: Array[Int]        = fieldEnds
  def escaped: Array[Boolean] = fieldEscaped
  def fieldCount: Int         = fields

  /** The position in the text of the next record */
  def position: Long = base + pos

  private def atEnd: Boolean = base + limit >= size

  // Hold more of the text from `pos` on
  private def fill(): Unit =
    if pos > 0 then
      System.arraycopy(buf, pos, buf, 0, limit - pos)
      base += pos
      limit -= pos
      pos = 0
    if limit == buf.length then
      if limit > MaxWindow / 2 then
        throw StatusCode
          .QUERY_EXECUTION_FAILURE
          .newException(s"A CSV record is longer than ${MaxWindow / 2} bytes")
      buf = java.util.Arrays.copyOf(buf, limit * 2)
    // Past the first window only the rest of its last record is needed, however long that is
    val most =
      if base + limit >= start + window then
        math.max(limit, LookAhead)
      else
        buf.length
    val want = math.min(math.min(buf.length - limit, most).toLong, size - base - limit).toInt
    val n    = reader.read(base + limit, buf, limit, want)
    if n < want then
      throw reader.changed
    limit += n

  /** Move to the first line that starts at or after the current position plus one */
  def skipLine(): Unit =
    var done = false
    while !done do
      while pos < limit && buf(pos) != '\n' && buf(pos) != '\r' do
        pos += 1
      if pos >= limit then
        if atEnd then
          done = true
        else
          fill()
      else if buf(pos) == '\r' && pos + 1 >= limit && !atEnd then
        fill()
      else
        pos = lineEnd(pos)
        done = true

  // After the line break at i
  private def lineEnd(i: Int): Int =
    if buf(i) == '\r' && i + 1 < limit && buf(i + 1) == '\n' then
      i + 2
    else
      i + 1

  /** Read the next record that starts before position `until` of the text. False without one */
  def next(until: Long): Boolean =
    var found = false
    var done  = false
    while !done do
      if position >= until || (pos >= limit && atEnd) then
        done = true
      else if pos >= limit then
        fill()
      else
        val end = record(pos)
        if end < 0 then
          fill()
        else
          pos = end
          found = keepBlank || fields > 1 || fieldStarts(0) < fieldEnds(0)
          done = found
    found

  private def addField(from: Int, to: Int, hasEscapes: Boolean): Unit =
    if fields == fieldStarts.length then
      fieldStarts = java.util.Arrays.copyOf(fieldStarts, fields * 2)
      fieldEnds = java.util.Arrays.copyOf(fieldEnds, fields * 2)
      fieldEscaped = java.util.Arrays.copyOf(fieldEscaped, fields * 2)
    fieldStarts(fields) = from
    fieldEnds(fields) = to
    fieldEscaped(fields) = hasEscapes
    fields += 1

  // Reads the record at `from`. The start of the next one, or -1 when the window ends too early
  private def record(from: Int): Int =
    val b    = buf
    val n    = limit
    val last = atEnd
    val d    = delimiter
    fields = 0
    var i   = from
    var end = -2
    while end == -2 do
      // The end of the field that starts at i, or -1 when it has to be read as unquoted text
      var to =
        if i < n && b(i) == '"' then
          quoted(i)
        else
          -1
      if to == NeedsMore then
        end = -1
      else
        if to < 0 then
          to = i
          while to < n && {
              val c = b(to)
              c != d && c != '\n' && c != '\r'
            }
          do
            to += 1
          if to < n || last then
            addField(i, to, false)
        if to >= n && !last then
          end = -1
        else if to >= n then
          end = n
        else if b(to) == d then
          i = to + 1
          // The next field may start in what isn't read yet
          if i >= n && !last then
            end = -1
        else if b(to) == '\r' && to + 1 >= n && !last then
          end = -1
        else
          end = lineEnd(to)
    end while
    end

  end record

  private def isTerminator(c: Byte): Boolean = c == delimiter || c == '\n' || c == '\r'

  // Adds the quoted field whose quote is at `open` and returns the position after its closing quote.
  // -1 when it isn't well-formed, and NeedsMore when the window ends too early to tell
  private def quoted(open: Int): Int =
    val b          = buf
    val n          = limit
    var i          = open + 1
    var hasEscapes = false
    var result     = 0
    while result == 0 do
      while i < n && b(i) != '"' do
        i += 1
      if i + 1 < n && b(i + 1) == '"' then
        hasEscapes = true
        i += 2
      else if i + 1 < n || (i < n && atEnd) then
        if i + 1 >= n || isTerminator(b(i + 1)) then
          addField(open + 1, i, hasEscapes)
          result = i + 1
        else
          result = -1
      else if !atEnd && closes(base + i) then
        result = NeedsMore
      else
        result = -1
    result

  // Whether the quoted field that goes on at `from`, outside the window, is well-formed. Nothing is
  // held of the text on the way, as a stray quote may have no closing one in the whole file
  private def closes(from: Long): Boolean =
    if from >= noQuoteFrom then
      return false
    if ahead == null then
      ahead = new Array[Byte](LookAhead)
    var at     = from
    var n      = 0
    var i      = 0
    var quote  = false // Whether the byte before is a quote that may close the field
    var seen   = false
    var result = 0
    while result == 0 do
      if i >= n then
        at += n
        n = reader.read(at, ahead, 0, LookAhead)
        i = 0
        QueryToken.check()
      if n <= 0 then
        result =
          if quote then
            1
          else
            -1
      else
        val c = ahead(i)
        if quote then
          if c == '"' then
            quote = false
          else
            result =
              if isTerminator(c) then
                1
              else
                -1
        else if c == '"' then
          quote = true
          seen = true
        i += 1
    if !seen then
      noQuoteFrom = math.min(noQuoteFrom, from)
    result > 0

  end closes

end CsvRecords

private[catalog] object CsvRecords:
  private inline val NeedsMore = -3
  private inline val MinWindow = 16
  private inline val LookAhead = 64 * 1024
  private inline val MaxWindow = 1 << 30

/** The values of CSV cells, given as bytes `from` until `to` of `b` */
private[catalog] object CsvCell:
  /** The type of a cell: an integer, a double, a boolean, or a string, and null when empty */
  def typeOf(b: Array[Byte], from: Int, to: Int): PType =
    if from >= to then
      PType.Null
    else
      val c = b(from)
      if (c >= '0' && c <= '9') || c == '-' || c == '.' then
        if isLong(b, from, to) then
          PType.Int64
        else if isDouble(b, from, to) then
          PType.Float64
        else
          PType.Str
      else if (c == 't' || c == 'T') && isWord(b, from, to, "true") then
        PType.Bool
      else if (c == 'f' || c == 'F') && isWord(b, from, to, "false") then
        PType.Bool
      else
        PType.Str

  /** The value of a cell, of the type that [[typeOf]] gives it */
  def valueOf(b: Array[Byte], from: Int, to: Int): Any =
    typeOf(b, from, to) match
      case PType.Null =>
        null
      case PType.Int64 =>
        longOf(b, from, to)
      case PType.Float64 =>
        doubleOf(b, from, to)
      case PType.Bool =>
        isTrue(b, from)
      case _ =>
        textOf(b, from, to)

  def textOf(b: Array[Byte], from: Int, to: Int): String = String(
    b,
    from,
    to - from,
    StandardCharsets.UTF_8
  )

  /** The value of a boolean cell */
  def isTrue(b: Array[Byte], from: Int): Boolean = b(from) == 't' || b(from) == 'T'

  private def isWord(b: Array[Byte], from: Int, to: Int, word: String): Boolean =
    val n = to - from
    if n == word.length then
      var i = 0
      while i < n && (b(from + i) | 0x20) == word.charAt(i) do
        i += 1
      i == n
    else
      // equalsIgnoreCase folds a non-ASCII letter into `s`
      n == word.length + 1 && textOf(b, from, to).equalsIgnoreCase(word)

  private def signEnd(b: Array[Byte], from: Int): Int =
    if b(from) == '-' then
      from + 1
    else
      from

  private def digitsEnd(b: Array[Byte], from: Int, to: Int): Int =
    var i = from
    while i < to && b(i) >= '0' && b(i) <= '9' do
      i += 1
    i

  // -?\d{1,18}
  private def isLong(b: Array[Byte], from: Int, to: Int): Boolean =
    val start  = signEnd(b, from)
    val digits = to - start
    digits >= 1 && digits <= 18 && digitsEnd(b, start, to) == to

  // -?(\d+\.\d*|\.\d+)([eE][-+]?\d+)?
  private def isDouble(b: Array[Byte], from: Int, to: Int): Boolean =
    val start  = signEnd(b, from)
    val intEnd = digitsEnd(b, start, to)
    if intEnd >= to || b(intEnd) != '.' then
      false
    else
      val fracEnd = digitsEnd(b, intEnd + 1, to)
      if intEnd == start && fracEnd == intEnd + 1 then
        false
      else if fracEnd == to then
        true
      else if b(fracEnd) != 'e' && b(fracEnd) != 'E' then
        false
      else
        val exp =
          if fracEnd + 1 < to && (b(fracEnd + 1) == '-' || b(fracEnd + 1) == '+') then
            fracEnd + 2
          else
            fracEnd + 1
        exp < to && digitsEnd(b, exp, to) == to

  /** The value of an integer cell */
  def longOf(b: Array[Byte], from: Int, to: Int): Long =
    var i = signEnd(b, from)
    var v = 0L
    while i < to do
      v = v * 10 + (b(i) - '0')
      i += 1
    if b(from) == '-' then
      -v
    else
      v

  // The powers of ten that a double holds exactly
  private val PowersOfTen: Array[Double] = Array.iterate(1.0, 23)(_ * 10)

  /** The value of an integer or double cell, as `String.toDouble` gives it */
  def doubleOf(b: Array[Byte], from: Int, to: Int): Double =
    // Up to 15 digits and a small power of ten are both exact, so that one division rounds once
    var i      = signEnd(b, from)
    var digits = 0
    var v      = 0L
    var scale  = -1
    while i < to && digits <= 15 && {
        val c = b(i)
        (c >= '0' && c <= '9') || (c == '.' && scale < 0)
      }
    do
      val c = b(i)
      if c == '.' then
        scale = 0
      else
        v = v * 10 + (c - '0')
        if v != 0 then
          digits += 1
        if scale >= 0 then
          scale += 1
      i += 1
    if i < to || digits > 15 || scale >= PowersOfTen.length then
      textOf(b, from, to).toDouble
    else
      val d =
        if scale > 0 then
          v.toDouble / PowersOfTen(scale)
        else
          v.toDouble
      if b(from) == '-' then
        -d
      else
        d

  end doubleOf

end CsvCell
