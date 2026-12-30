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
import wvlet.lang.compiler.analyzer.JSONAnalyzer
import wvlet.lang.compiler.remote.RemoteAccess
import wvlet.lang.engine.exec.QueryToken
import wvlet.lang.engine.vector.*
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.*

import scala.collection.immutable.ListMap
import scala.collection.mutable

/**
  * Infers column types from sampled values (DuckDB-like: integers, doubles, booleans, strings, and
  * lists and structs of them). `JSONAnalyzer` finds the same types at compile time
  */
private[catalog] object TypeInference:
  /**
    * The type of the value that `v` is read as. A read value doesn't tell it: on Scala.js, 1.0 is
    * an integer too
    */
  def typeOf(v: JSONValue): PType =
    v match
      case _: JSONNull =>
        PType.Null
      case _: JSONBoolean =>
        PType.Bool
      case _: JSONLong =>
        PType.Int64
      case _: JSONString =>
        PType.Str
      case _: JSONDouble =>
        PType.Float64
      case a: JSONArray =>
        listOf(a.v.iterator.map(typeOf))
      case o: JSONObject =>
        structOf(JsonRows.fieldsOf(o).iterator.map((k, x) => k -> typeOf(x)).toList)

  private def listOf(elements: Iterator[PType]): PType = PType.ListT(
    elements.foldLeft(PType.Null: PType)(merge)
  )

  private def structOf(fields: List[(String, PType)]): PType =
    if fields.sizeIs > JSONAnalyzer.MaxStructFields then
      PType.AnyT
    else
      PType.StructT(fields)

  /**
    * The type that holds the values of both. Associative, as the parts of a file are typed on their
    * own
    */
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
      case (PType.ListT(x), PType.ListT(y)) =>
        PType.ListT(merge(x, y))
      case _ =>
        PType.AnyT

  /** The type of a column whose values have the merged type `t`: a column of only nulls is text */
  def columnType(t: PType): PType =
    if t == PType.Null then
      PType.Str
    else
      valueType(t)

  // A field or an element that is only null stays Null, which combines with any other type. No
  // struct is empty
  private def valueType(t: PType): PType =
    t match
      case PType.StructT(Nil) =>
        PType.AnyT
      case PType.StructT(fields) =>
        PType.StructT(fields.map((n, f) => n -> valueType(f)))
      case PType.ListT(e) =>
        PType.ListT(valueType(e))
      case other =>
        other

  /**
    * The value `v` of a column, field, or element of type `t`: a struct has all its fields, in
    * order
    */
  def valueAs(v: Any, t: PType): Any =
    (v, t) match
      case (null, _) =>
        null
      case (m: Map[?, ?], PType.StructT(fields)) =>
        // A ListMap finds a key by a scan
        val values = mutable.HashMap.from(m.asInstanceOf[Map[String, Any]])
        ListMap.from(fields.map((n, f) => n -> valueAs(values.getOrElse(n, null), f)))
      case (xs: Seq[?], PType.ListT(e)) =>
        xs.map(valueAs(_, e))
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
      rows: Seq[Map[String, JSONValue]],
      columns: Seq[String],
      structs: Boolean
  ): (Schema, Batch) =
    val types = columns.map { c =>
      QueryToken.check()
      val t = columnType(
        rows.iterator.flatMap(_.get(c)).map(typeOf).foldLeft(PType.Null: PType)(merge)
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
          valueAs(r.get(columns(i)).map(JsonRows.toValue).orNull, types(i)) match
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
  /** The column of the values of lines that aren't objects */
  private[catalog] val ValueColumn = "value"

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
            r.get(f.name).map(toValue).orNull match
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

  private[catalog] def toRow(v: JSONValue): Map[String, JSONValue] =
    v match
      case o: JSONObject =>
        fieldsOf(o)
      case other =>
        ListMap(ValueColumn -> other)

  /** The fields of `o`, the last value of each name */
  private[catalog] def fieldsOf(o: JSONObject): ListMap[String, JSONValue] = ListMap.from(o.v)

  private[catalog] def toValue(v: JSONValue): Any =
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

  /** The bytes of the local file or pipe at `path`, gunzipped */
  private[catalog] def readFile(path: String): Array[Byte] =
    if TextInput.isGzip(path) then
      SourceIO.readGzipAsBytes(path)
    else
      SourceIO.readAsBytes(path)

/**
  * A CSV or JSON file. With `version` ([[pinned]]), it is one query's own source, which reads that
  * version of the file or fails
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

  /** Whether a query reads the local file more than once, so that the reads need one version */
  private[engine] def isReadInParts: Boolean = false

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

/**
  * JSON array, JSON object, or JSON Lines file (optionally gzipped).
  *
  * A local JSON Lines file larger than `partBytes` is read as a large CSV file is ([[CsvSource]]):
  * once for its [[JsonLayout]], and then for the rows, a part at a time. Other text is parsed once
  * and kept. With `fromBytes` (`json_from_bytes`), lines read in parts are typed and read from
  * their bytes ([[JsonFields]])
  */
class JsonSource(
    val name: String,
    val path: String,
    held: Option[Array[Byte]] = None,
    beforeRows: (Int, Int) => Unit = TextSource.anySize,
    val version: Option[FileVersion] = None,
    val parallel: Boolean = true,
    partBytes: Int = CsvLayout.PartBytes,
    val fromBytes: Boolean = true,
    known: Option[JsonLayout] = None
) extends TextSource:
  override def key: Any = ("json", path, held.map(System.identityHashCode), version)

  override def descriptor: Option[SourceDescriptor] =
    Option.when(isLocalFile)(
      SourceDescriptor.Json(
        name,
        SourceDescriptor.absolute(path),
        version,
        parallel,
        fromBytes,
        version.flatMap(_ => parts).map(_.layout)
      )
    )

  protected def isLocalFile: Boolean =
    held.isEmpty && (beforeRows eq TextSource.anySize) && !RemoteAccess.isRemote(path)

  protected def withVersion(v: FileVersion): TextSource = JsonSource(
    name,
    path,
    version = Some(v),
    parallel = parallel,
    partBytes = partBytes,
    fromBytes = fromBytes,
    known = known.filter(_ => version.contains(v))
  )

  override private[engine] def isReadInParts: Boolean =
    isLocalFile && TextInput.versionInParts(path, None, partBytes).isDefined

  // The parts of a large JSON Lines file
  private case class Parts(layout: JsonLayout, input: TextInput):
    val schema: Schema = Schema(layout.columns.map((c, t) => Field(c, t, List(name))))

    def read(k: Int, spec: ScanSpec): Batch =
      FileErrors.namingText(path) {
        layout.read(input, k, positions(schema, spec), spec.plainStringBytes, fromBytes)
      }

  // Known without inflating the whole file, which is then read whole
  private def isGzippedArray: Boolean =
    TextInput.isGzip(path) &&
      SourceIO.readGzipPrefix(path, 4096).find(b => b < 0 || b > ' ').contains('['.toByte)

  private lazy val parts: Option[Parts] = known
    .zip(version)
    .map((layout, v) => Parts(layout, TextInput.ofFile(path, v)))
    .orElse(FileErrors.namingText(path)(findParts))

  private def findParts: Option[Parts] =
    val fileVersion =
      if isLocalFile then
        TextInput.versionInParts(path, version, partBytes)
      else
        None
    fileVersion
      .filterNot(_ => isGzippedArray)
      .flatMap { v =>
        val input  = TextInput.ofFile(path, v)
        val layout =
          if partBytes == CsvLayout.PartBytes && fromBytes then
            JsonLayoutCache.getOrElseUpdate(path, v, parallel)(input)
          else
            JsonLayout.of(input, parallel, partBytes, fromBytes)
        layout.map(Parts(_, input))
      }

  private def positions(s: Schema, spec: ScanSpec): IndexedSeq[Int] =
    spec.columns match
      case None =>
        s.fields.indices
      case Some(cols) =>
        cols.map(c => s.names.indexOf(c)).toIndexedSeq

  private lazy val loaded: (Schema, Batch) = FileErrors.namingText(path)(load())

  private def load(): (Schema, Batch) =
    val bytes = held.getOrElse(
      reading {
        TextSource.readFile(path)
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

  def schema: Schema = parts.fold(loaded._1)(_.schema)

  override def estimatedRows: Option[Long] = Some(parts.fold(loaded._2.size.toLong)(_.layout.rows))

  def scan(spec: ScanSpec): Iterator[Batch] =
    parts match
      case Some(p) if p.layout.parts.nonEmpty =>
        p.layout.parts.indices.iterator.map(p.read(_, spec))
      case Some(p) =>
        val read = positions(p.schema, spec)
        Iterator.single(Batch(read.map(i => VecBuilder(p.schema(i).ptype).result()).toArray, 0))
      case None =>
        val (s, b) = loaded
        if spec.columns.isEmpty then
          Iterator(b)
        else
          Iterator(b.select(positions(s, spec).toArray))

  override def canSplit: Boolean = parallel

  override def scanSplits(spec: ScanSpec): Option[ScanSplits] =
    if parallel then
      parts
        .filter(_.layout.parts.size > 1)
        .map { p =>
          val layout  = p.layout
          val columns = positions(p.schema, spec).size
          ScanSplits(
            layout.parts.indices.map(k => () => Iterator.single(p.read(k, spec))),
            () => (),
            layout.parts.map(_.rows.toLong),
            layout.parts.indices.map(layout.partMemory(_, columns))
          )
        }
    else
      None

end JsonSource

/**
  * CSV / TSV file with a header row; column types are inferred from all the values. TSV is quoted
  * as CSV is, as DuckDB reads it. No file fails to parse ([[CsvRecords]]), and a short row has
  * nulls for its missing values.
  *
  * A local file larger than `partBytes` is read twice, a part at a time: once for its
  * [[CsvLayout]], and then for the rows, as parts that tasks read on their own with `parallel`
  * (`parallel_text_scans`). Both reads see one version of the file, or the query fails. Other text
  * (a small file, a pipe, or `held` bytes) is parsed once and kept. A large gzipped file is
  * inflated to a file first ([[TextInput]])
  */
class CsvSource(
    val name: String,
    val path: String,
    held: Option[Array[Byte]] = None,
    beforeRows: (Int, Int) => Unit = TextSource.anySize,
    val version: Option[FileVersion] = None,
    val parallel: Boolean = true,
    partBytes: Int = CsvLayout.PartBytes,
    known: Option[CsvLayout] = None,
    texts: Seq[CsvText] = Nil
) extends TextSource:
  override def key: Any = ("csv", path, held.map(System.identityHashCode), version, texts)

  override private[engine] def withTexts(added: Seq[CsvText]): Option[CsvSource] = Some(
    // The size of a file that is held was checked when it was first read
    CsvSource(name, path, held, TextSource.anySize, version, parallel, partBytes, known, added)
  )

  override def descriptor: Option[SourceDescriptor] =
    Option.when(isLocalFile)(
      SourceDescriptor.Csv(
        name,
        SourceDescriptor.absolute(path),
        version,
        parallel,
        TextInput
          .versionInParts(path, version, partBytes)
          .filter(version.contains)
          .map(_ => loaded.layout.copy(texts = IndexedSeq.empty)),
        texts
      )
    )

  protected def isLocalFile: Boolean =
    held.isEmpty && (beforeRows eq TextSource.anySize) && !RemoteAccess.isRemote(path)

  protected def withVersion(v: FileVersion): TextSource = CsvSource(
    name,
    path,
    version = Some(v),
    parallel = parallel,
    partBytes = partBytes,
    known = known.filter(_ => version.contains(v)),
    texts = texts
  )

  override private[engine] def isReadInParts: Boolean =
    isLocalFile && TextInput.versionInParts(path, None, partBytes).isDefined

  // The parts of a large file, or the batches of any other text
  private case class Loaded(layout: CsvLayout, input: Option[TextInput], batches: IndexedSeq[Batch])

  private lazy val loaded: Loaded = known
    .zip(version)
    .map((layout, v) =>
      Loaded(layout.withTexts(texts), Some(TextInput.ofFile(path, v)), IndexedSeq.empty)
    )
    .getOrElse(FileErrors.namingText(path)(load()))

  private def load(): Loaded =
    val fileVersion =
      if held.isEmpty then
        TextInput.versionInParts(path, version, partBytes)
      else
        None
    fileVersion match
      case Some(v) =>
        val input  = TextInput.ofFile(path, v)
        val layout =
          if partBytes == CsvLayout.PartBytes then
            CsvLayoutCache.getOrElseUpdate(path, v, parallel)(input)
          else
            CsvLayout.of(input, CsvLayout.delimiterOf(path), parallel, partBytes)
        Loaded(layout.withTexts(texts), Some(input), IndexedSeq.empty)
      case _ =>
        val input  = TextInput.ofBytes(held.getOrElse(reading(TextSource.readFile(path))))
        val layout = CsvLayout
          .of(input, CsvLayout.delimiterOf(path), parallel, partBytes)
          .withTexts(texts)
        val all = layout.columns.indices
        beforeRows(math.min(layout.rows, Int.MaxValue.toLong).toInt, all.size)
        val batches =
          CsvLayout.each(layout.parts.size, parallel)(
            layout.read(input, _, all, stringBytes = false)
          )
        Loaded(layout, None, batches)

  lazy val schema: Schema = Schema(
    loaded.layout.columns.map((c, t) => Field(c, t, List(name))).toIndexedSeq
  )

  override def estimatedRows: Option[Long] = Some(loaded.layout.rows)

  private def positions(spec: ScanSpec): IndexedSeq[Int] =
    spec.columns match
      case None =>
        schema.fields.indices
      case Some(cols) =>
        cols.map(c => schema.names.indexOf(c)).toIndexedSeq

  private def readPart(k: Int, read: IndexedSeq[Int], spec: ScanSpec): Batch =
    loaded.input match
      case Some(input) =>
        FileErrors.namingText(path)(loaded.layout.read(input, k, read, spec.plainStringBytes))
      case None =>
        val b = loaded.batches(k)
        if spec.columns.isEmpty then
          b
        else
          b.select(read.toArray)

  def scan(spec: ScanSpec): Iterator[Batch] =
    val read = positions(spec)
    if loaded.layout.parts.isEmpty then
      Iterator.single(Batch(read.map(i => VecBuilder(schema(i).ptype).result()).toArray, 0))
    else
      loaded.layout.parts.indices.iterator.map(readPart(_, read, spec))

  override def canSplit: Boolean = parallel

  override def scanSplits(spec: ScanSpec): Option[ScanSplits] =
    val layout = loaded.layout
    Option.when(parallel && layout.parts.size > 1) {
      val read = positions(spec)
      ScanSplits(
        layout.parts.indices.map(k => () => Iterator.single(readPart(k, read, spec))),
        () => (),
        layout.parts.map(_.rows.toLong),
        layout.parts.indices.map(layout.partMemory(_, read.size))
      )
    }

end CsvSource
