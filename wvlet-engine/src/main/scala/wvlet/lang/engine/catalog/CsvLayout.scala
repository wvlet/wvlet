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
import wvlet.lang.engine.exec.TaskRunner
import wvlet.lang.engine.vector.*

import java.nio.charset.StandardCharsets

/** The records that start from byte `start` until `end` of a CSV text, `rows` of them */
private[engine] case class CsvPart(start: Long, end: Long, rows: Int)

/** A column `name` with the values of `column` of a CSV file as they are written, not parsed */
private[engine] case class CsvText(column: String, name: String)

/**
  * What one pass over a CSV text finds: the names in its header, the type that all values of each
  * column have in common, and the parts that can be read on their own. The parts depend only on the
  * text and `partBytes`, so that every process cuts a file alike
  *
  * @param texts
  *   more columns, after those of the header, that give the values of a column as they are written:
  *   their names, and the positions of the columns
  */
private[engine] case class CsvLayout(
    header: IndexedSeq[String],
    types: IndexedSeq[PType],
    parts: IndexedSeq[CsvPart],
    delimiter: Byte,
    texts: IndexedSeq[(String, Int)] = IndexedSeq.empty
):
  def rows: Long = parts.iterator.map(_.rows.toLong).sum

  /** The columns. Of columns with one name, each has the values of the last one */
  def columns: IndexedSeq[(String, PType)] =
    header.map { name =>
      val t = types(header.lastIndexOf(name))
      name -> (
        if t == PType.Null then
          PType.Str
        else
          t
      )
    } ++ texts.map((name, _) => name -> PType.Str)

  /** With a column for each of `added`, the text of a column and the name for it */
  def withTexts(added: Seq[CsvText]): CsvLayout = copy(texts =
    added
      .map { t =>
        val i = header.lastIndexWhere(_.equalsIgnoreCase(t.column))
        if i < 0 then
          throw StatusCode.COLUMN_NOT_FOUND.newException(s"Column not found: ${t.column}")
        t.name -> i
      }
      .toIndexedSeq
  )

  /** The bytes that reading part `k` holds at once: its text and `columns` vectors */
  def partMemory(k: Int, columns: Int): Long =
    val p = parts(k)
    2 * (p.end - p.start) + 8L * p.rows * columns

  /**
    * The rows of part `k` of `input`, with the columns at positions `read`. With `stringBytes`,
    * strings are held as their bytes ([[StrVec.ofBytes]])
    */
  def read(input: TextInput, k: Int, read: IndexedSeq[Int], stringBytes: Boolean): Batch =
    val part  = parts(k)
    val all   = columns
    val cells =
      read
        .map(i =>
          if i < header.size then
            header.lastIndexOf(header(i))
          else
            texts(i - header.size)._2
        )
        .toArray
    val out =
      read
        .map(i =>
          CsvColumn(all(i)._2, part.rows, (part.end - part.start) / header.size, stringBytes)
        )
        .toArray
    input.reading { r =>
      val records = CsvRecords(
        r,
        input.size,
        delimiter,
        part.start,
        CsvLayout.window(part),
        keepBlank = header.size == 1
      )
      var n = 0
      while records.next(part.end) do
        if (n & 4095) == 0 then
          QueryToken.check()
        n += 1
        if n > part.rows then
          throw r.changed
        val b      = records.data
        val fields = records.fieldCount
        var c      = 0
        while c < cells.length do
          val f = cells(c)
          if f >= fields || records.starts(f) >= records.ends(f) then
            out(c).addNull()
          else
            out(c).add(b, records.starts(f), records.ends(f), records.escaped(f))
          c += 1
      if n != part.rows then
        throw r.changed
    }
    Batch(out.map(_.result()), part.rows)

  end read

end CsvLayout

private[engine] object CsvLayout:
  /** The bytes of a part: enough rows for a batch, and few enough to have many parts in flight */
  val PartBytes: Int = 4 * 1024 * 1024

  // A layout of a huge file holds this many parts
  private val MaxParts = 4096

  /** The bytes from the start of one part to that of the next, in a text of `size` bytes */
  def stepOf(size: Long, partBytes: Int): Long = math.max(partBytes.toLong, size / MaxParts + 1)

  private val HeaderWindow = 64 * 1024

  // The text of a part and the end of its last record, mostly
  private def window(p: CsvPart): Int = math.min(p.end - p.start, 1L << 28).toInt + 1

  /** The delimiter of the file at `path`, which may be a URL with a query string */
  def delimiterOf(path: String): Byte =
    val name = RemoteFiles.withoutQuery(path).toLowerCase
    if name.endsWith(".tsv") || name.endsWith(".tsv.gz") then
      '\t'
    else
      ','

  private class Scanned(val part: CsvPart, val types: Array[PType])

  /**
    * The layout of `input`, whose parts are typed as tasks with `parallel`. A part is first read
    * from the line that starts in its byte range. When the part before ends elsewhere, that line
    * was inside a quoted value, and the part is read again from the right place
    */
  def of(
      input: TextInput,
      delimiter: Byte,
      parallel: Boolean = true,
      partBytes: Int = PartBytes
  ): CsvLayout =
    val size                                        = input.size
    val (header, first): (IndexedSeq[String], Long) = input.reading { r =>
      val bom     = new Array[Byte](3)
      val hasBom  = r.read(0, bom, 0, 3) == 3 && String(bom, StandardCharsets.UTF_8) == "\ufeff"
      val records = CsvRecords(
        r,
        size,
        delimiter,
        if hasBom then
          3
        else
          0
        ,
        math.min(HeaderWindow, partBytes)
      )
      if records.next(size) then
        val names = (0 until records.fieldCount).map { i =>
          val s = CsvCell.textOf(records.data, records.starts(i), records.ends(i))
          if records.escaped(i) then
            s.replace("\"\"", "\"")
          else
            s
        }
        (names, records.position)
      else
        (IndexedSeq.empty, size)
    }
    if header.isEmpty then
      CsvLayout(IndexedSeq.empty, IndexedSeq.empty, IndexedSeq.empty, delimiter)
    else
      val step                = stepOf(size - first, partBytes)
      val n                   = math.max(1L, (size - first + step - 1) / step).toInt
      def until(k: Int): Long = math.min(size, first + step * (k + 1))
      val guessed             =
        CsvLayout.each(n, parallel) { k =>
          scan(input, delimiter, header.size, first + step * k, until(k), aligned = k == 0)
        }
      val types = Array.fill[PType](header.size)(PType.Null)
      val parts = IndexedSeq.newBuilder[CsvPart]
      var end   = first
      guessed
        .indices
        .foreach { k =>
          val s =
            if guessed(k).part.start == end then
              guessed(k)
            else
              scan(input, delimiter, header.size, end, until(k), aligned = true)
          types.indices.foreach(i => types(i) = TypeInference.merge(types(i), s.types(i)))
          if s.part.rows > 0 then
            parts += s.part
          end = s.part.end
        }
      CsvLayout(header, types.toIndexedSeq, parts.result(), delimiter)

  end of

  /** f(0), ..., f(n - 1), as tasks with `parallel` */
  def each[A](n: Int, parallel: Boolean)(f: Int => A): IndexedSeq[A] =
    if parallel then
      TaskRunner.inParallel(TaskRunner.default, n)(f)
    else
      (0 until n).map(f)

  // The records that start from `from`, or from the first line that starts there or later when it
  // isn't known to be the start of a record (`aligned`), until `until`
  private def scan(
      input: TextInput,
      delimiter: Byte,
      columns: Int,
      from: Long,
      until: Long,
      aligned: Boolean
  ): Scanned = input.reading { r =>
    val records = CsvRecords(
      r,
      input.size,
      delimiter,
      if aligned then
        from
      else
        from - 1
      ,
      math.max(0L, until - from).toInt + 1,
      keepBlank = columns == 1
    )
    if !aligned then
      records.skipLine()
    val start = records.position
    val types = Array.fill[PType](columns)(PType.Null)
    var rows  = 0
    while records.next(until) do
      if (rows & 4095) == 0 then
        QueryToken.check()
      rows += 1
      val b = records.data
      val n = math.min(columns, records.fieldCount)
      var i = 0
      while i < n do
        val t = types(i)
        if (t ne PType.Str) && records.starts(i) < records.ends(i) then
          val v =
            if records.escaped(i) then
              PType.Str
            else
              CsvCell.typeOf(b, records.starts(i), records.ends(i))
          if v ne t then
            types(i) = TypeInference.merge(t, v)
        i += 1
    Scanned(CsvPart(start, records.position, rows), types)
  }

end CsvLayout

/** The values of one column of a [[CsvPart]] or a [[JsonPart]] */
private[catalog] sealed abstract class CsvColumn(rows: Int):
  protected var n                     = 0
  protected var nulls: Array[Boolean] = null

  /** Add the cell in bytes `from` until `to` of `b`, not empty and of the column's type */
  def add(b: Array[Byte], from: Int, to: Int, escaped: Boolean): Unit

  /** Add a value of the column's type, not null */
  def addValue(v: Any): Unit
  def result(): Vec

  def addNull(): Unit =
    if nulls == null then
      nulls = new Array[Boolean](rows)
    nulls(n) = true
    n += 1

private[catalog] object CsvColumn:
  /** A column of `rows` values, whose text has about `textBytes` */
  def apply(t: PType, rows: Int, textBytes: Long, stringBytes: Boolean): CsvColumn =
    t match
      case PType.Int64 =>
        Longs(rows)
      case PType.Float64 =>
        Doubles(rows)
      case PType.Str if stringBytes =>
        StringBytes(rows, textBytes)
      case PType.Str =>
        Strings(rows)
      case other =>
        Values(other, rows)

  private final class Longs(rows: Int) extends CsvColumn(rows):
    private val values                                                  = new Array[Long](rows)
    def add(b: Array[Byte], from: Int, to: Int, escaped: Boolean): Unit =
      values(n) = CsvCell.longOf(b, from, to)
      n += 1

    def addValue(v: Any): Unit =
      values(n) = v.asInstanceOf[Long]
      n += 1

    def result(): Vec = LongVec(PType.Int64, values, nulls)

  private final class Doubles(rows: Int) extends CsvColumn(rows):
    private val values                                                  = new Array[Double](rows)
    def add(b: Array[Byte], from: Int, to: Int, escaped: Boolean): Unit =
      values(n) = CsvCell.doubleOf(b, from, to)
      n += 1

    def addValue(v: Any): Unit =
      values(n) = v.asInstanceOf[Double]
      n += 1

    def result(): Vec = DoubleVec(values, nulls)

  private final class Strings(rows: Int) extends CsvColumn(rows):
    private val values                                                  = new Array[String](rows)
    def add(b: Array[Byte], from: Int, to: Int, escaped: Boolean): Unit =
      val s = CsvCell.textOf(b, from, to)
      values(n) =
        if escaped then
          s.replace("\"\"", "\"")
        else
          s
      n += 1

    def addValue(v: Any): Unit =
      values(n) = v.asInstanceOf[String]
      n += 1

    def result(): Vec = StrVec(values, nulls)

  private final class StringBytes(rows: Int, textBytes: Long) extends CsvColumn(rows):
    private var bytes   = new Array[Byte](math.min(math.max(textBytes, 64L), 1L << 20).toInt)
    private var used    = 0
    private var ascii   = true
    private val offsets = new Array[Int](rows + 1)

    private def ensure(more: Int): Unit =
      if used + more > bytes.length then
        bytes = java.util.Arrays.copyOf(bytes, math.max(used + more, bytes.length * 2))

    def add(b: Array[Byte], from: Int, to: Int, escaped: Boolean): Unit =
      ensure(to - from)
      val out  = bytes
      var at   = used
      var i    = from
      var bits = 0
      while i < to do
        val c = b(i)
        out(at) = c
        bits |= c
        at += 1
        // The second quote of a pair
        if escaped && c == '"' then
          i += 1
        i += 1
      if bits < 0 then
        ascii = false
        // Malformed UTF-8 reads as replacement characters, whichever way the string is held
        val s = String(out, used, at - used, StandardCharsets.UTF_8).getBytes(
          StandardCharsets.UTF_8
        )
        ensure(s.length)
        System.arraycopy(s, 0, bytes, used, s.length)
        at = used + s.length
      used = at
      n += 1
      offsets(n) = used

    // Strings that UTF-8 can't hold (half a surrogate pair), by row
    private var unencodable = Map.empty[Int, String]

    def addValue(v: Any): Unit =
      val s = v.asInstanceOf[String]
      val b = s.getBytes(StandardCharsets.UTF_8)
      if String(b, StandardCharsets.UTF_8) != s then
        unencodable += n -> s
      add(b, 0, b.length, escaped = false)

    override def addNull(): Unit =
      super.addNull()
      offsets(n) = used

    def result(): Vec =
      if unencodable.isEmpty then
        StrVec.ofBytes(bytes, offsets, nulls, rows, ascii)
      else
        val values =
          Array.tabulate(rows) { i =>
            if nulls != null && nulls(i) then
              null
            else
              unencodable.getOrElse(
                i,
                String(bytes, offsets(i), offsets(i + 1) - offsets(i), StandardCharsets.UTF_8)
              )
          }
        StrVec(values, nulls)

  end StringBytes

  // Booleans, and the values of a column that has booleans and numbers
  private final class Values(t: PType, rows: Int) extends CsvColumn(rows):
    private val values                                                  = VecBuilder(t, rows)
    def add(b: Array[Byte], from: Int, to: Int, escaped: Boolean): Unit = values.add(
      CsvCell.valueOf(b, from, to)
    )

    def addValue(v: Any): Unit   = values.add(v)
    override def addNull(): Unit = values.addNull()
    def result(): Vec            = values.result()

end CsvColumn
