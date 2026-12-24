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
import wvlet.lang.engine.vector.*
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.*
import wvlet.uni.json.JSONSource

import java.nio.charset.StandardCharsets
import scala.collection.mutable

/** The lines that start from byte `start` until `end` of a JSON Lines text, `rows` of them */
private[catalog] case class JsonPart(start: Long, end: Long, rows: Int)

/**
  * What one pass over a JSON Lines text finds: its columns in the order they first appear, with the
  * type that all their values have in common ([[TypeInference]]), and the parts that can be read on
  * their own
  */
private[catalog] case class JsonLayout(
    columns: IndexedSeq[(String, PType)],
    parts: IndexedSeq[JsonPart]
):
  def rows: Long = parts.iterator.map(_.rows.toLong).sum

  /** The bytes that reading part `k` holds at once: its text and `columns` vectors of its values */
  def partMemory(k: Int, columns: Int): Long =
    val p = parts(k)
    4 * (p.end - p.start) + 8L * p.rows * columns

  /**
    * The rows of part `k` of `input`, with the columns at positions `read`. With `stringBytes`,
    * strings are held as their bytes ([[StrVec.ofBytes]]). With `fromBytes`, values are read from
    * the bytes of a line where [[JsonFields]] accepts it
    */
  def read(
      input: TextInput,
      k: Int,
      read: IndexedSeq[Int],
      stringBytes: Boolean,
      fromBytes: Boolean
  ): Batch =
    val part  = parts(k)
    val names = JsonColumns(columns.map(_._1))
    val types = read.map(columns(_)._2).toArray
    val out   = types.map(
      CsvColumn(_, part.rows, (part.end - part.start) / math.max(1, columns.size), stringBytes)
    )
    // By column: the value of a line, and the field of a line that is read from its bytes
    val row    = new Array[JSONValue](columns.size)
    val at     = new Array[Int](columns.size)
    val fields = JsonFields()

    def add(c: Int, v: JSONValue): Unit =
      TypeInference.valueAs(JsonRows.toValue(v), types(c)) match
        case null =>
          out(c).addNull()
        case x =>
          out(c).addValue(x)

    input.reading { r =>
      val lines                     = JsonLines(r, input.size, part.start, JsonLayout.window(part))
      def checked(column: Int): Int =
        if column < 0 then
          throw r.changed
        column

      var n = 0
      while lines.next(part.end) do
        if (n & 1023) == 0 then
          QueryToken.check()
        n += 1
        if n > part.rows then
          throw r.changed
        if fromBytes && lines.scan(fields) then
          val b = lines.data
          java.util.Arrays.fill(at, -1)
          var i = 0
          while i < fields.count do
            at(checked(names.indexOf(b, fields.nameStarts(i), fields.nameEnds(i), i))) = i
            i += 1
          var c = 0
          while c < out.length do
            val f = at(read(c))
            if f < 0 || fields.kinds(f) == JsonFields.Null then
              out(c).addNull()
            else if !JsonLayout.addBytes(out(c), types(c), b, fields, f) then
              add(c, JsonLines.parseValue(b, fields.starts(f), fields.ends(f)))
            c += 1
        else
          java.util.Arrays.fill(row.asInstanceOf[Array[AnyRef]], null)
          JsonLayout.fieldsOf(lines.value) { (i, name, v) =>
            row(checked(names.indexOf(name, i))) = v
          }
          var c = 0
          while c < out.length do
            row(read(c)) match
              case null =>
                out(c).addNull()
              case v =>
                add(c, v)
            c += 1
      end while
      if n != part.rows then
        throw r.changed
    }
    Batch(out.map(_.result()), part.rows)

  end read

end JsonLayout

private[catalog] object JsonLayout:
  private def window(p: JsonPart): Int = math.min(p.end - p.start, 1L << 28).toInt + 1

  // Add field `f` to a column of type `t` when it can be read from its bytes
  private def addBytes(
      column: CsvColumn,
      t: PType,
      b: Array[Byte],
      fields: JsonFields,
      f: Int
  ): Boolean =
    val from  = fields.starts(f)
    val to    = fields.ends(f)
    val kind  = fields.kinds(f)
    val reads =
      t match
        case PType.Int64 =>
          kind == JsonFields.Integer
        case PType.Float64 =>
          kind == JsonFields.Integer || kind == JsonFields.Decimal
        case PType.Bool =>
          kind == JsonFields.Bool
        case PType.Str =>
          kind == JsonFields.PlainString
        case _ =>
          false
    if reads then
      if kind == JsonFields.PlainString then
        column.add(b, from + 1, to - 1, escaped = false)
      else
        column.add(b, from, to, escaped = false)
    reads

  /**
    * The layout of `input`, whose parts are typed as tasks with `parallel`, and from the bytes of a
    * line where [[JsonFields]] accepts it with `fromBytes`. None for a text that is one JSON array
    * or object, which only a reader of the whole text can parse
    */
  def of(
      input: TextInput,
      parallel: Boolean = true,
      partBytes: Int = CsvLayout.PartBytes,
      fromBytes: Boolean = true
  ): Option[JsonLayout] =
    Option.when(isLines(input)) {
      val step    = CsvLayout.stepOf(input.size, partBytes)
      val n       = ((input.size + step - 1) / step).toInt
      val scanned =
        CsvLayout.each(n, parallel) { k =>
          scan(input, step * k, math.min(input.size, step * (k + 1)), fromBytes)
        }
      val types = mutable.LinkedHashMap.empty[String, PType]
      scanned.foreach { (_, columns) =>
        columns.foreach((name, t) =>
          types.update(name, types.get(name).fold(t)(TypeInference.merge(_, t)))
        )
      }
      JsonLayout(
        types.iterator.map((name, t) => name -> TypeInference.columnType(t)).toIndexedSeq,
        scanned.map(_._1).filter(_.rows > 0)
      )
    }

  /** Whether each line of `input` is a record, by the rules of [[JsonSource]] for a whole text */
  private def isLines(input: TextInput): Boolean = input.reading { r =>
    val buf      = new Array[Byte](64 * 1024)
    var position = 0L
    // The first byte of the text, and the one before the next, once the first is found
    var first    = 0
    var previous = 0
    var found    = false
    while !found && first != '[' && (first == 0 || first == '{') && position < input.size do
      val n = r.read(position, buf, 0, buf.length)
      if n <= 0 then
        throw r.changed
      QueryToken.check()
      position += n
      var i = 0
      while i < n && !found do
        val b = buf(i)
        if first == '{' then
          found = b == '{' && previous == '\n'
          previous = b
        else if first == 0 && (b < 0 || b > ' ') then
          first = b
        i += 1
    found || first != '[' && first != '{'
  }

  // The lines that start from `from` until `until`, and the types of their values by column
  private def scan(
      input: TextInput,
      from: Long,
      until: Long,
      fromBytes: Boolean
  ): (JsonPart, Seq[(String, PType)]) = input.reading { r =>
    val lines = JsonLines(
      r,
      input.size,
      math.max(0L, from - 1),
      math.min(until - from, 1L << 28).toInt + 1
    )
    if from > 0 then
      lines.skipLine(until)
    val start = lines.position
    val names = JsonColumns(Nil)
    val types = mutable.ArrayBuffer.empty[PType]
    // The types of a line, of which only the last value of a name counts
    val row = mutable.ArrayBuffer.empty[PType]

    def added(c: Int): Int =
      if c == types.size then
        types += PType.Null
        row += PType.Null
      c

    val fields = JsonFields()
    var rows   = 0
    while lines.next(until) do
      if (rows & 1023) == 0 then
        QueryToken.check()
      rows += 1
      if fromBytes && lines.scan(fields) then
        val b = lines.data
        var i = 0
        while i < fields.count do
          val c = added(names.indexOrAdd(b, fields.nameStarts(i), fields.nameEnds(i), i))
          row(c) = typeOf(b, fields, i, types(c))
          i += 1
      else
        fieldsOf(lines.value) { (i, name, v) =>
          row(added(names.indexOrAdd(name, i))) = TypeInference.typeOf(v)
        }
      var c = 0
      while c < row.size do
        val t = row(c)
        if t ne PType.Null then
          if t ne types(c) then
            types(c) = TypeInference.merge(types(c), t)
          row(c) = PType.Null
        c += 1
    (JsonPart(start, lines.position, rows), names.names.zip(types))
  }

  // The type of field `i`, or `known`, the type of its column so far, when that holds the value
  private def typeOf(b: Array[Byte], fields: JsonFields, i: Int, known: PType): PType =
    fields.kinds(i) match
      case JsonFields.Null =>
        PType.Null
      case JsonFields.Bool =>
        PType.Bool
      case JsonFields.Integer =>
        PType.Int64
      case JsonFields.Decimal =>
        PType.Float64
      case JsonFields.Nested =>
        if fields.fits(fields.starts(i), known) then
          known
        else
          TypeInference.typeOf(JsonLines.parseValue(b, fields.starts(i), fields.ends(i)))
      case _ =>
        PType.Str

  /** Call `f` with the position, name, and value of each field of the row that `line` is */
  private inline def fieldsOf(line: JSONValue)(inline f: (Int, String, JSONValue) => Unit): Unit =
    line match
      case o: JSONObject =>
        var i = 0
        o.v
          .foreach { (name, v) =>
            f(i, name, v)
            i += 1
          }
      case other =>
        f(0, JsonRows.ValueColumn, other)

end JsonLayout

/** Positions of columns by name. Most lines have the same names in the same order */
private final class JsonColumns(initial: Seq[String]):
  private val list      = mutable.ArrayBuffer.from(initial)
  private val positions = mutable.HashMap.from(initial.zipWithIndex)
  private val bytes     = mutable.ArrayBuffer.from(initial.map(utf8))

  // Null for a name that UTF-8 can't hold (half a surrogate pair), which only an escape can write
  private def utf8(name: String): Array[Byte] =
    val b = name.getBytes(StandardCharsets.UTF_8)
    if String(b, StandardCharsets.UTF_8) == name then
      b
    else
      null

  def names: Seq[String] = list.toSeq

  /** The position of `name`, probably `guess`, or -1 */
  def indexOf(name: String, guess: Int): Int =
    if guess < list.size && list(guess) == name then
      guess
    else
      positions.getOrElse(name, -1)

  def indexOrAdd(name: String, guess: Int): Int =
    val i = indexOf(name, guess)
    if i >= 0 then
      i
    else
      positions(name) = list.size
      list += name
      bytes += utf8(name)
      list.size - 1

  private def isAt(i: Int, b: Array[Byte], from: Int, to: Int): Boolean =
    i < bytes.size && bytes(i) != null && {
      val name = bytes(i)
      var n    = 0
      if name.length == to - from then
        while n < name.length && name(n) == b(from + n) do
          n += 1
      n == to - from && n == name.length
    }

  /** The position of the name in bytes `from` until `to` of `b`, probably `guess`, or -1 */
  def indexOf(b: Array[Byte], from: Int, to: Int, guess: Int): Int =
    if isAt(guess, b, from, to) then
      guess
    else
      indexOf(String(b, from, to - from, StandardCharsets.UTF_8), guess)

  def indexOrAdd(b: Array[Byte], from: Int, to: Int, guess: Int): Int =
    if isAt(guess, b, from, to) then
      guess
    else
      indexOrAdd(String(b, from, to - from, StandardCharsets.UTF_8), guess)

end JsonColumns

/**
  * The lines of a text from the one at `start`, read through a window of about `window` bytes that
  * grows for a longer line
  */
private[catalog] final class JsonLines(
    reader: TextInput.Reader,
    size: Long,
    start: Long,
    window: Int
):
  import JsonLines.*

  // The text from `base`, up to `limit`. The next line starts at `pos`
  private var buf   = new Array[Byte](math.max(window, LookAhead))
  private var base  = start
  private var limit = 0
  private var pos   = 0

  // The line that `next` found, without the white space around it
  private var from = 0
  private var to   = 0

  /** The position in the text of the next line */
  def position: Long = base + pos

  /** Go to the next line that isn't blank and starts before `until`. False if there is none */
  def next(until: Long): Boolean =
    var found = false
    while !found && position < math.min(until, size) do
      val end = endOfLine()
      from = pos
      to = end
      while from < to && isSpace(buf(from)) do
        from += 1
      while from < to && isSpace(buf(to - 1)) do
        to -= 1
      found = from < to
      pos = math.min(end + 1, limit)
    found

  /** Go past the end of this line, or at least to `until`, holding none of the text on the way */
  def skipLine(until: Long): Unit =
    var found = false
    while !found && position < math.min(until, size) do
      if pos == limit then
        fill()
      while pos < limit && buf(pos) != '\n' do
        pos += 1
      if pos < limit then
        pos += 1
        found = true

  /** The line that `next` found, parsed */
  def value: JSONValue = JsonLines.parse(buf, from, to)

  /** Find the fields of the line that `next` found, in the bytes of [[data]] */
  def scan(fields: JsonFields): Boolean = fields.scan(buf, from, to)

  def data: Array[Byte] = buf

  // The offset in the window of the line break that ends the line at `pos`, or of the text's end
  private def endOfLine(): Int =
    var i     = pos
    var found = false
    while !found do
      while i < limit && buf(i) != '\n' do
        i += 1
      if i < limit || base + limit >= size then
        found = true
      else
        i -= pos
        fill()
    i

  // Hold more of the text from `pos` on, which moves to the start of the window
  private def fill(): Unit =
    if pos > 0 then
      System.arraycopy(buf, pos, buf, 0, limit - pos)
      base += pos
      limit -= pos
      pos = 0
    if limit == buf.length then
      if limit > MaxLine then
        throw StatusCode
          .QUERY_EXECUTION_FAILURE
          .newException(s"A line of a JSON file is longer than ${MaxLine} bytes")
      buf = java.util.Arrays.copyOf(buf, limit * 2)
    // Past the first window only the rest of its last line is needed
    val most =
      if base + limit >= start + window then
        math.max(limit, LookAhead)
      else
        buf.length
    val want = math.min(math.min(buf.length - limit, most).toLong, size - base - limit).toInt
    if reader.read(base + limit, buf, limit, want) < want then
      throw reader.changed
    limit += want

end JsonLines

private object JsonLines:
  private val LookAhead = 4 * 1024
  private val MaxLine   = 1 << 29

  /** The JSON value in bytes `from` until `to` of `b`, of any kind */
  def parseValue(b: Array[Byte], from: Int, to: Int): JSONValue =
    if b(from) == '{' || b(from) == '[' then
      parse(b, from, to)
    else
      // The parser takes only an object or an array on its own
      JSON.parse(s"[${String(b, from, to - from, StandardCharsets.UTF_8)}]") match
        case a: JSONArray =>
          a.v.head
        case other =>
          other

  /** The JSON object or array in bytes `from` until `to` of `b` */
  def parse(b: Array[Byte], from: Int, to: Int): JSONValue =
    var ascii = true
    var i     = from
    while ascii && i < to do
      ascii = b(i) >= 0
      i += 1
    if ascii then
      JSON.parse(JSONSource.fromBytes(b, from, to - from))
    else
      // Malformed UTF-8 reads as replacement characters, as in a text that is read whole
      JSON.parse(String(b, from, to - from, StandardCharsets.UTF_8))

  // What String.trim removes
  private def isSpace(b: Byte): Boolean = b >= 0 && b <= ' '

end JsonLines
