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

import wvlet.lang.compiler.SourceIO
import wvlet.lang.compiler.remote.RemoteAccess
import wvlet.lang.engine.exec.QueryToken
import wvlet.lang.engine.vector.*
import wvlet.uni.io.IOPath
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.*
import wvlet.uni.text.csv.CSV
import wvlet.uni.text.csv.CSVReader
import wvlet.uni.text.csv.TSV

import scala.collection.immutable.ListMap
import scala.collection.mutable

/**
  * Infers column types from sampled values (DuckDB-like: integers, doubles, booleans, strings, and
  * structs of them). Lists have type any
  */
private[catalog] object TypeInference:
  // An object with more keys than this holds data in its keys, and has type any
  private val MaxStructFields = 200

  def typeOf(v: Any): PType =
    v match
      case null =>
        PType.Null
      case _: Boolean =>
        PType.Bool
      case _: Long | _: Int =>
        PType.Int64
      case _: Double =>
        PType.Float64
      case _: String =>
        PType.Str
      case m: Map[?, ?] =>
        structOf(m.iterator.map((k, x) => k.toString -> typeOf(x)).toList)
      case _ =>
        PType.AnyT

  private def structOf(fields: List[(String, PType)]): PType =
    if fields.sizeIs > MaxStructFields then
      PType.AnyT
    else
      PType.StructT(fields)

  def merge(a: PType, b: PType): PType =
    (a, b) match
      case (x, y) if x == y =>
        x
      case (PType.Null, y) =>
        y
      case (x, PType.Null) =>
        x
      case (PType.Int64, PType.Float64) | (PType.Float64, PType.Int64) =>
        PType.Float64
      case (PType.Str, _) | (_, PType.Str) =>
        PType.Str
      case (PType.StructT(xs), PType.StructT(ys)) =>
        val types = mutable.LinkedHashMap.from(xs)
        ys.foreach((n, t) => types.update(n, types.get(n).fold(t)(merge(_, t))))
        structOf(types.toList)
      case _ =>
        PType.AnyT

  /**
    * The type of a column whose values have the merged type `t`: no struct is empty, or only null
    */
  private def columnType(t: PType): PType =
    t match
      case PType.StructT(Nil) =>
        PType.AnyT
      case PType.StructT(fields) =>
        // A field of only nulls is unknown rather than text, so that its struct combines with one
        // that has a value there
        PType.StructT(
          fields.map((n, f) =>
            n -> (
              if f == PType.Null then
                PType.AnyT
              else
                columnType(f)
            )
          )
        )
      case PType.Null =>
        PType.Str
      case other =>
        other

  /** The value `v` of a column or field of type `t`: a struct has all its fields, in order */
  private def valueAs(v: Any, t: PType): Any =
    (v, t) match
      case (null, _) =>
        null
      case (m: Map[?, ?], PType.StructT(fields)) =>
        // A ListMap finds a key by a scan
        val values = mutable.HashMap.from(m.asInstanceOf[Map[String, Any]])
        ListMap.from(fields.map((n, f) => n -> valueAs(values.getOrElse(n, null), f)))
      case (l: Long, PType.Float64) =>
        l.toDouble
      case (_: String, PType.Str) =>
        v
      case (_, PType.Str) =>
        jsonText(v)
      case _ =>
        v

  /** A table of `rows`. Without `structs`, a column of objects has type any */
  def build(
      name: String,
      rows: Seq[Map[String, Any]],
      columns: Seq[String],
      structs: Boolean
  ): (Schema, Batch) =
    val types = columns.map { c =>
      QueryToken.check()
      val t = columnType(
        rows.iterator.map(r => typeOf(r.getOrElse(c, null))).foldLeft(PType.Null: PType)(merge)
      )
      if structs || !t.isNested then
        t
      else
        PType.AnyT
    }
    val schema = Schema(
      columns.indices.map(i => Field(columns(i), types(i), List(name))).toIndexedSeq
    )
    val cols = columns
      .indices
      .map { i =>
        val b = VecBuilder(types(i), rows.size)
        var n = 0
        rows.foreach { r =>
          if (n & 4095) == 0 then
            QueryToken.check()
          n += 1
          valueAs(r.getOrElse(columns(i), null), types(i)) match
            case null =>
              b.addNull()
            case v =>
              b.add(v)
        }
        b.result()
      }
    (schema, Batch(cols.toArray, rows.size))

  end build

  /** A nested value (list, map) as JSON text */
  def jsonText(v: Any): String = JSON.format(toJSON(v))

  private def toJSON(v: Any): JSONValue =
    v match
      case null =>
        JSONNull()
      case b: Boolean =>
        JSONBoolean(b)
      case l: Long =>
        JSONLong(l)
      case d: Double =>
        JSONDouble(d)
      case s: String =>
        JSONString(s)
      case s: Seq[?] =>
        JSONArray(s.map(toJSON).toIndexedSeq)
      case m: Map[?, ?] =>
        JSONObject(m.toSeq.map((k, x) => k.toString -> toJSON(x)))
      case other =>
        JSONString(other.toString)

end TypeInference

/** Rows given as JSON objects, e.g. the rows a source connector streams */
object JsonRows:

  /**
    * An in-memory table of JSON object `lines`. Columns follow `schema` when given (values are
    * converted to its column types, and extra keys are ignored); otherwise names and types are
    * inferred from the rows as for JSON files
    */
  def toMemTable(name: String, lines: Iterator[String], schema: Option[Schema] = None): MemTable =
    val rows = lines.map(_.trim).filter(_.nonEmpty).map(l => toRow(JSON.parse(l))).toIndexedSeq
    schema match
      case Some(s) =>
        val fields = s.fields.map(f => Field(f.name, f.ptype, List(name)))
        val cols   = fields.map { f =>
          val b = VecBuilder(f.ptype, rows.size)
          rows.foreach { r =>
            r.getOrElse(f.name, null) match
              case null =>
                b.addNull()
              case v: String if f.ptype != PType.Str && !f.ptype.isNested =>
                b.add(ValueOps.cast(v, PType.Str, f.ptype))
              case v if f.ptype == PType.Str && !v.isInstanceOf[String] =>
                b.add(TypeInference.jsonText(v))
              case v =>
                b.add(v)
          }
          b.result()
        }
        MemTable(name, Schema(fields), Seq(Batch(cols.toArray, rows.size)))
      case None =>
        val columns = mutable.LinkedHashSet.empty[String]
        rows.foreach(r => columns ++= r.keys)
        // Which optional fields the fetched rows have must not decide whether a query can read one
        val (s, b) = TypeInference.build(name, rows, columns.toSeq, structs = false)
        MemTable(name, s, Seq(b))

  end toMemTable

  private[catalog] def toRow(v: JSONValue): Map[String, Any] =
    v match
      case o: JSONObject =>
        ListMap.from(o.v.map((k, x) => k -> toValue(x)))
      case other =>
        ListMap("value" -> toValue(other))

  private def toValue(v: JSONValue): Any =
    v match
      case _: JSONNull =>
        null
      case b: JSONBoolean =>
        b.v
      case l: JSONLong =>
        l.v
      case d: JSONDouble =>
        d.v
      case s: JSONString =>
        s.v
      case a: JSONArray =>
        a.v.map(toValue).toList
      case o: JSONObject =>
        ListMap.from(o.v.map((k, x) => k -> toValue(x)))

end JsonRows

private[catalog] object TextSource:
  /** Called with the numbers of rows and columns before the rows of a file are built */
  val anySize: (Int, Int) => Unit = (_, _) => ()

/**
  * A CSV or JSON file, read whole. With `version` ([[pinned]]), it is one query's own source, which
  * reads that version of the file or fails
  */
sealed abstract class TextSource extends TableSource:
  def path: String

  /** The version of the file that this source reads, None for whatever it finds */
  def version: Option[FileVersion]

  // Whether the rows come from the local file at `path`, rather than from bytes held in memory
  protected def isLocalFile: Boolean

  protected def withVersion(v: FileVersion): TextSource

  /** Whether this source reads a local file that [[pinned]] can hold to one version */
  private[engine] def isPinnable: Boolean = isLocalFile && version.isEmpty

  // The source that pinned gave last, with when it was taken
  @volatile
  private var lastPinned: Option[(TextSource, Long)] = None

  /**
    * A source for one query that reads the version the file has now, whichever process reads it, or
    * fails (`distributed_local_versions`). This source itself when no regular file is there, which
    * only this process then reads
    */
  private[engine] def pinned(): TextSource =
    // Before the file is looked at
    val now = System.currentTimeMillis()
    FileVersion.of(path).fold(this)(pinnedAt(_, now))

  /** This source, reading the version that `other`, a [[pinned]] source of its file, does */
  private[engine] def pinnedAs(other: TextSource): TextSource =
    if getClass == other.getClass && name == other.name then
      other
    else
      other.version.fold(this)(pinnedAt(_, System.currentTimeMillis()))

  private def pinnedAt(v: FileVersion, now: Long): TextSource = lastPinned
    .collect {
      case (s, takenAt)
          if s.version.contains(v) && !ParquetFooterCache.isRecentWrite(v.lastModified, takenAt) =>
        s
    }
    .getOrElse {
      val s = withVersion(v)
      lastPinned = Some((s, now))
      s
    }

  /** What `body` reads of the file, once the file is seen to still have `version` */
  protected def reading[A](body: => A): A =
    version.fold(body)(v => LocalSnapshot.checked(path, Some(v))(body))

end TextSource

/** JSON array, JSON object, or JSON Lines file (optionally gzipped) */
class JsonSource(
    val name: String,
    val path: String,
    held: Option[Array[Byte]] = None,
    beforeRows: (Int, Int) => Unit = TextSource.anySize,
    val version: Option[FileVersion] = None
) extends TextSource:
  override def key: Any = ("json", path, held.map(System.identityHashCode), version)

  override def descriptor: Option[SourceDescriptor] =
    Option.when(isLocalFile)(SourceDescriptor.Json(name, SourceDescriptor.absolute(path), version))

  protected def isLocalFile: Boolean =
    held.isEmpty && (beforeRows eq TextSource.anySize) && !RemoteAccess.isRemote(path)

  protected def withVersion(v: FileVersion): TextSource = JsonSource(name, path, version = Some(v))

  private lazy val loaded: (Schema, Batch) =
    val bytes = held.getOrElse(
      reading {
        if path.endsWith(".gz") then
          SourceIO.readGzipAsBytes(path)
        else
          SourceIO.readAsBytes(path)
      }
    )
    val text                   = String(bytes, "UTF-8").trim
    val values: Seq[JSONValue] =
      if text.startsWith("[") then
        JSON.parse(text) match
          case a: JSONArray =>
            a.v
          case other =>
            Seq(other)
      else if text.startsWith("{") && !text.contains("\n{") then
        Seq(JSON.parse(text))
      else
        text.split("\n").iterator.map(_.trim).filter(_.nonEmpty).map(JSON.parse).toSeq
    QueryToken.check()
    val rows    = values.map(JsonRows.toRow)
    val columns = mutable.LinkedHashSet.empty[String]
    rows.foreach(r => columns ++= r.keys)
    beforeRows(rows.size, columns.size)
    TypeInference.build(name, rows, columns.toSeq, structs = true)

  def schema: Schema = loaded._1

  override def estimatedRows: Option[Long] = Some(loaded._2.size.toLong)

  def scan(spec: ScanSpec): Iterator[Batch] =
    val (s, b) = loaded
    spec.columns match
      case None =>
        Iterator(b)
      case Some(cols) =>
        Iterator(b.select(cols.map(c => s.names.indexOf(c)).toArray))

end JsonSource

/** CSV / TSV file with a header row; column types are inferred from the values */
class CsvSource(
    val name: String,
    val path: String,
    held: Option[Array[Byte]] = None,
    beforeRows: (Int, Int) => Unit = TextSource.anySize,
    val version: Option[FileVersion] = None
) extends TextSource:
  override def key: Any = ("csv", path, held.map(System.identityHashCode), version)

  override def descriptor: Option[SourceDescriptor] =
    Option.when(isLocalFile)(SourceDescriptor.Csv(name, SourceDescriptor.absolute(path), version))

  protected def isLocalFile: Boolean =
    held.isEmpty && (beforeRows eq TextSource.anySize) && !RemoteAccess.isRemote(path)

  protected def withVersion(v: FileVersion): TextSource = CsvSource(name, path, version = Some(v))

  private lazy val loaded: (Schema, Batch) =
    val records = reading(CsvSource.withRecords(path, held)(_.toIndexedSeq))
    if records.isEmpty then
      (Schema.empty, Batch.ofRows(0))
    else
      val header = records.head
      val rows   = records.tail
      beforeRows(rows.size, header.size)
      val types   = CsvTypes.typesOf(records.iterator)
      val schema  = Schema(types.map((c, t) => Field(c, t, List(name))).toIndexedSeq)
      val columns =
        types
          .map { (c, t) =>
            // A row keeps one value per name, that of the last such column
            val i = header.lastIndexOf(c)
            val b = VecBuilder(t, rows.size)
            var n = 0
            rows.foreach { r =>
              if (n & 4095) == 0 then
                QueryToken.check()
              n += 1
              val v = r.lift(i).orNull
              if v == null || v.isEmpty then
                b.addNull()
              else
                // Values of the column's type, which typesOf has checked
                t match
                  case PType.Str =>
                    b.add(v)
                  case PType.Int64 if CsvSource.isLong(v) =>
                    b.add(v.toLong)
                  case PType.Float64 =>
                    b.add(v.toDouble)
                  case PType.Bool =>
                    b.add(v.equalsIgnoreCase("true"))
                  case _ =>
                    b.add(CsvSource.typed(v))
            }
            b.result()
          }
          .toArray
      (schema, Batch(columns, rows.size))
    end if

  end loaded

  def schema: Schema = loaded._1

  override def estimatedRows: Option[Long] = Some(loaded._2.size.toLong)

  def scan(spec: ScanSpec): Iterator[Batch] =
    val (s, b) = loaded
    spec.columns match
      case None =>
        Iterator(b)
      case Some(cols) =>
        Iterator(b.select(cols.map(c => s.names.indexOf(c)).toArray))

end CsvSource

object CsvSource:
  /**
    * The header and the rows of the file at `path` (or of its `held` bytes), read by uni's CSV
    * parser. TSV is quoted as CSV is, as DuckDB reads it. Malformed quoting reads as text (`1"2"3`
    * is `1"2"3`, and an unclosed quote ends at the line break), a short row has nulls for its
    * missing values, and a row of one empty value is skipped, so that no file fails to parse
    */
  def withRecords[A](path: String, held: Option[Array[Byte]])(
      body: Iterator[IndexedSeq[String]] => A
  ): A =
    val format =
      if path.toLowerCase.contains(".tsv") then
        TSV.quoted
      else
        CSV
    val lenient = format.withLenient().withRaggedRows()
    val reader  =
      held.orElse(Option.when(path.endsWith(".gz"))(SourceIO.readGzipAsBytes(path))) match
        case Some(bytes) =>
          lenient.recordReader(CSVReader.decodeUTF8(Iterator.single(bytes)))
        case None =>
          lenient.readFileRecords(IOPath.parse(path))
    try
      var n = 0
      body(
        reader.filter { r =>
          if (n & 4095) == 0 then
            QueryToken.check()
          n += 1
          !(r.size == 1 && r.head.isEmpty)
        }
      )
    finally
      reader.close()

  end withRecords

  /** Interpret a CSV cell: empty as NULL, then integer, double, boolean, or string */
  def typed(s: String): Any =
    if s == null || s.isEmpty then
      null
    else if !mayBeValue(s.charAt(0)) then
      s
    else if isLong(s) then
      s.toLong
    else if isDouble(s) then
      s.toDouble
    else if s.equalsIgnoreCase("true") then
      true
    else if s.equalsIgnoreCase("false") then
      false
    else
      s

  // Whether a cell starting with `c` can be a number or a boolean
  private def mayBeValue(c: Char): Boolean =
    (c >= '0' && c <= '9') || c == '-' || c == '.' || c == 't' || c == 'T' || c == 'f' || c == 'F'

  // -?(\d+\.\d*|\.\d+)([eE][-+]?\d+)?
  private def isDouble(s: String): Boolean =
    def digitsFrom(i: Int): Int =
      var j = i
      while j < s.length && s.charAt(j) >= '0' && s.charAt(j) <= '9' do
        j += 1
      j
    val start =
      if s.charAt(0) == '-' then
        1
      else
        0
    val intEnd = digitsFrom(start)
    if intEnd >= s.length || s.charAt(intEnd) != '.' then
      false
    else
      val fracEnd = digitsFrom(intEnd + 1)
      if intEnd == start && fracEnd == intEnd + 1 then
        false
      else if fracEnd == s.length then
        true
      else if s.charAt(fracEnd) != 'e' && s.charAt(fracEnd) != 'E' then
        false
      else
        val sign =
          if fracEnd + 1 < s.length &&
            (s.charAt(fracEnd + 1) == '-' || s.charAt(fracEnd + 1) == '+')
          then
            fracEnd + 2
          else
            fracEnd + 1
        val expEnd = digitsFrom(sign)
        expEnd > sign && expEnd == s.length

  end isDouble

  // -?\d{1,18}
  private[catalog] def isLong(s: String): Boolean =
    val start =
      if s.charAt(0) == '-' then
        1
      else
        0
    val digits = s.length - start
    digits >= 1 && digits <= 18 && {
      var i = start
      while i < s.length && s.charAt(i) >= '0' && s.charAt(i) <= '9' do
        i += 1
      i == s.length
    }

end CsvSource
