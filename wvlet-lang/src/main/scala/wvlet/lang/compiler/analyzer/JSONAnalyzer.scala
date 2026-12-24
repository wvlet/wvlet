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
package wvlet.lang.compiler.analyzer

import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.io.OpenOptions
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.*
import wvlet.uni.json.JSONContext
import wvlet.uni.json.JSONScanner
import wvlet.uni.json.JSONSource
import wvlet.uni.json.JSONValueBuilder
import wvlet.lang.api.StatusCode
import wvlet.lang.compiler.SourceIO
import wvlet.lang.compiler.Name
import wvlet.lang.model.DataType.NamedType
import wvlet.lang.model.DataType.SchemaType
import wvlet.lang.model.DataType
import wvlet.lang.model.RelationType
import wvlet.uni.log.LogSupport

import java.nio.charset.StandardCharsets
import scala.collection.mutable
import scala.collection.mutable.ArrayBuffer
import scala.util.control.ControlThrowable

object JSONAnalyzer extends LogSupport:

  /**
    * Maximum number of records inspected when inferring a schema: the elements of a top-level JSON
    * array, or the lines of a JSON Lines file. Matches DuckDB's `read_json(sample_size)` default so
    * that wvlet's compile-time schema agrees with the schema DuckDB itself binds at query time.
    */
  val DefaultSampleSize: Int = 20480

  /** An object with more keys than this holds data in its keys, and has type any */
  val MaxStructFields: Int = 200

  /**
    * Infer the schema of a JSON (`.json`), or newline-delimited JSON (`.jsonl`, `.ndjson`) file.
    * Gzip-compressed files (`.gz` suffix) are decompressed on the fly.
    */
  def analyzeJSONFile(path: String): RelationType =
    val dataFile = DataFilePath.parse(path).getOrElse(DataFilePath(DataFilePath.Format.JSON, None))
    analyzeJSONFile(path, dataFile)

  /**
    * Same as [[analyzeJSONFile]] for a path whose extension has already been classified. Only the
    * first `sampleSize` records are inspected; the rest of the file is skipped.
    */
  def analyzeJSONFile(
      path: String,
      dataFile: DataFilePath,
      sampleSize: Int = DefaultSampleSize
  ): RelationType = analyzePrefix(
    path,
    dataFile.isJsonLines,
    sampleSize,
    FirstPrefixBytes,
    dataFile.isGzip
  )

  // The part of a file to read first. The sampled records of most files are in it
  private val FirstPrefixBytes = 4 * 1024 * 1024

  // Past this, reading the whole file succeeds or tells why it can't
  private val MaxPrefixBytes = 1 << 30

  /**
    * Read the start of a file, gunzipped if it `isGzip`, twice as much each time, until it has the
    * records to sample. A start that ends within a record isn't JSON, so what it gives is what the
    * whole file would
    */
  private[analyzer] def analyzePrefix(
      path: String,
      isJsonLines: Boolean,
      sampleSize: Int,
      firstBytes: Int,
      isGzip: Boolean = false
  ): RelationType =
    val file = IOPath.parse(path)
    val size =
      try
        val info = FileSystem.info(file)
        // A pipe has no size, and can be read only once
        if info.isFile then
          if isGzip then
            // Not known until it is inflated
            Long.MaxValue
          else
            info.size
        else
          0L
      catch
        case e: Exception =>
          0L

    def fromPrefix(bytes: Int): RelationType =
      if bytes >= size || bytes == MaxPrefixBytes then
        val whole =
          if isGzip then
            SourceIO.readGzipAsBytes(path)
          else
            SourceIO.readAsBytes(path)
        analyzeBytes(whole, isJsonLines, sampleSize)
      else
        val prefix =
          if isGzip then
            SourceIO.readGzipPrefix(path, bytes)
          else
            readPrefix(file, bytes)
        val found =
          if isGzip && prefix.length < bytes then
            // The whole text
            Some(analyzeBytes(prefix, isJsonLines, sampleSize))
          else if isJsonLines then
            // The last line may go on after the prefix
            val end  = prefix.lastIndexOf('\n'.toByte) + 1
            val text = String(prefix, 0, end, StandardCharsets.UTF_8)
            if text.linesIterator.filter(_.trim.nonEmpty).take(sampleSize).size == sampleSize then
              Some(analyzeJsonLines(text, sampleSize))
            else
              None
          else
            try
              Some(guessSchema(parseSample(JSONSource.fromBytes(prefix), sampleSize)))
            catch
              case e: Exception =>
                None
        found.getOrElse(fromPrefix(math.min(bytes * 2L, MaxPrefixBytes).toInt))

    fromPrefix(firstBytes)

  end analyzePrefix

  private def readPrefix(file: IOPath, bytes: Int): Array[Byte] =
    val prefix = new Array[Byte](bytes)
    val f      = FileSystem.openFile(file, OpenOptions.readOnly)
    try
      var total = 0
      var eof   = false
      while total < bytes && !eof do
        val n = f.read(total, prefix, total, bytes - total)
        if n <= 0 then
          eof = true
        else
          total += n
      prefix.take(total)
    finally
      f.close()

  private def analyzeBytes(
      bytes: Array[Byte],
      isJsonLines: Boolean,
      sampleSize: Int
  ): RelationType =
    if isJsonLines then
      analyzeJsonLines(String(bytes, StandardCharsets.UTF_8), sampleSize)
    else
      guessSchema(parseSample(JSONSource.fromBytes(bytes), sampleSize))

  private[analyzer] def analyzeJSONContent(
      json: String,
      isJsonLines: Boolean,
      sampleSize: Int = DefaultSampleSize
  ): RelationType =
    if isJsonLines then
      analyzeJsonLines(json, sampleSize)
    else
      guessSchema(parseSample(JSONSource.fromString(json), sampleSize))

  private def analyzeJsonLines(json: String, sampleSize: Int): RelationType =
    // Each non-blank line is a standalone JSON value; treat them as one array of records
    val records = json
      .linesIterator
      .zipWithIndex
      .map((line, i) => (line.trim, i + 1))
      .filter(_._1.nonEmpty)
      .take(sampleSize)
      .map { (line, lineNumber) =>
        try
          JSON.parse(line)
        catch
          case e: Exception =>
            throw StatusCode
              .SYNTAX_ERROR
              .newException(s"Invalid JSON at line ${lineNumber}: ${e.getMessage}", e)
      }
    guessSchema(JSONArray(records.toIndexedSeq))

  /**
    * Parse `source`, keeping at most `sampleSize` elements of a top-level array. Scanning stops as
    * soon as the sample is complete, so records past the limit are never materialized.
    */
  private def parseSample(source: JSONSource, sampleSize: Int): JSONValue =
    val root = SamplingBuilder(sampleSize)
    try
      JSONScanner.scan(source, root)
      root.result
    catch
      case SampleLimitReached =>
        root.result

  /** Control-flow signal for aborting the scanner once the sample is complete */
  private object SampleLimitReached extends ControlThrowable

  /**
    * Root builder (the equivalent of `JSONValueBuilder.singleContext`) that hands the top-level
    * array to a [[LimitedArrayContext]]. Nested containers are unaffected: the scanner creates
    * their contexts from the enclosing context, never from this root.
    */
  private class SamplingBuilder(limit: Int) extends JSONValueBuilder:
    private var holder: Option[JSONValue]                 = None
    private var topLevelArray: LimitedArrayContext | Null = null

    override def add(v: JSONValue): Unit = holder = Some(v)

    // When the root is an array, read it from the array context so that an aborted scan (which
    // never closes the context) still yields the sampled prefix
    override def result: JSONValue =
      topLevelArray match
        case null =>
          holder.getOrElse(throw IllegalStateException("no JSON value was scanned"))
        case ctx =>
          ctx.result

    override def arrayContext(s: JSONSource, start: Int): JSONContext[JSONValue] =
      val ctx = LimitedArrayContext(limit)
      topLevelArray = ctx
      ctx

  /**
    * Array context that aborts the scan once `limit` elements have been added. Extends
    * [[JSONValueBuilder]] so that element contexts (objects, nested arrays) and scalar events
    * created by the inherited builder methods all report their values through `add`.
    */
  private class LimitedArrayContext(limit: Int) extends JSONValueBuilder:
    private val sampled = ArrayBuffer.empty[JSONValue]

    override def isObjectContext: Boolean = false

    override def add(v: JSONValue): Unit =
      if sampled.size >= limit then
        throw SampleLimitReached
      sampled += v

    override def result: JSONValue = JSONArray(sampled.toIndexedSeq)

    // The root reads this context's result directly, so nothing to publish on close
    override def closeContext(s: JSONSource, end: Int): Unit = ()

  /**
    * The types of the values seen in a column, in a field of its structs, or in its lists. The
    * Wvlet engine types the rows it reads by the same rules (`TypeInference` in wvlet-engine)
    */
  private class ValueTypes:
    private val scalars       = mutable.LinkedHashSet.empty[DataType]
    private val fields        = mutable.LinkedHashMap.empty[String, ValueTypes]
    private var hasObject     = false
    private var hasList       = false
    private lazy val elements = ValueTypes()

    def observe(v: JSONValue): Unit =
      v match
        case _: JSONNull   =>
        case o: JSONObject =>
          hasObject = true
          o.v.foreach(observeField)
        case a: JSONArray =>
          hasList = true
          a.v.foreach(elements.observe)
        case _ =>
          scalars += scalarType(v)

    def observeField(name: String, v: JSONValue): Unit = fields
      .getOrElseUpdate(name, ValueTypes())
      .observe(v)

    def columns: List[NamedType] =
      fields.map((k, t) => NamedType(Name.termName(k), t.dataType)).toList

    /** The type that holds all the values: text beside any other type, or any if there is none */
    def dataType: DataType =
      if hasObject || hasList then
        if scalars.contains(DataType.StringType) then
          DataType.StringType
        else if scalars.nonEmpty || hasObject && hasList then
          DataType.AnyType
        else if hasList then
          DataType.ArrayType(elements.dataType)
        else if fields.isEmpty || fields.size > MaxStructFields then
          // DuckDB has no empty struct
          DataType.AnyType
        else
          DataType.RecordType(columns)
      else if scalars.isEmpty then
        DataType.NullType
      else if scalars.size == 1 then
        scalars.head
      else if scalars.contains(DataType.StringType) then
        DataType.StringType
      else if scalars.contains(DataType.BooleanType) then
        DataType.AnyType
      else
        DataType.DoubleType

  end ValueTypes

  /** The schema of the records of a JSON file: a column for each key, typed by its values */
  def guessSchema(json: JSONValue): RelationType =
    val root = ValueTypes()

    def traverse(v: JSONValue): Unit =
      v match
        case a: JSONArray =>
          a.v.foreach(traverse)
        case o: JSONObject =>
          o.v.foreach(root.observeField)
        case _ =>
          root.observeField("", v)

    traverse(json)
    SchemaType(None, Name.typeName(RelationType.newRelationTypeName), root.columns)

  end guessSchema

  private def scalarType(v: JSONValue): DataType =
    v match
      case b: JSONBoolean =>
        DataType.BooleanType
      case s: JSONString =>
        DataType.StringType
      case i: JSONLong =>
        DataType.LongType
      case d: JSONDouble =>
        DataType.DoubleType
      case _ =>
        DataType.AnyType

end JSONAnalyzer
