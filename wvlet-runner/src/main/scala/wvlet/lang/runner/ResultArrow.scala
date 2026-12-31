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
package wvlet.lang.runner

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.api.v1.query.StatementProtocol
import wvlet.lang.engine.vector.*
import wvlet.lang.model.DataType
import wvlet.uni.cloud.arrow.Arrow
import wvlet.uni.cloud.arrow.ArrowField
import wvlet.uni.cloud.arrow.ArrowSchema
import wvlet.uni.cloud.arrow.ArrowTimeUnit
import wvlet.uni.cloud.arrow.ArrowType
import wvlet.uni.cloud.arrow.ArrowWriter
import wvlet.uni.cloud.parquet.ColumnBatch
import wvlet.uni.cloud.parquet.ColumnVector
import wvlet.uni.cloud.parquet.ParquetField
import wvlet.uni.weaver.Weaver

import java.io.ByteArrayInputStream
import java.io.ByteArrayOutputStream
import java.math.BigDecimal as JBigDecimal
import java.math.BigInteger
import java.nio.charset.StandardCharsets
import scala.util.control.NonFatal

/** A result column: its name and its Wvlet type name, e.g. `decimal(15,2)` */
case class ResultColumn(name: String, typeName: String)

/** Rows decoded from an Arrow IPC stream, with the runner's external values */
case class DecodedRows(columns: IndexedSeq[ResultColumn], rows: IndexedSeq[IndexedSeq[Any]])

/**
  * Query results as Apache Arrow IPC streams, the batch format of the native query protocol
  * ([[StatementProtocol]]).
  *
  * | Engine type          | Arrow type                                       |
  * |:---------------------|:-------------------------------------------------|
  * | boolean              | bool                                             |
  * | int                  | int32                                            |
  * | long                 | int64                                            |
  * | double               | float64                                          |
  * | decimal(p,s)         | decimal128(p,s)                                  |
  * | string, null         | utf8                                             |
  * | date                 | date32                                           |
  * | timestamp            | timestamp(us)                                    |
  * | timestamptz          | timestamp(us, UTC)                               |
  * | time, interval       | utf8, as text                                    |
  * | lists, maps, structs | utf8, as JSON text (field metadata `wvlet.json`) |
  *
  * JSON has no NaN and infinity: in JSON text they are the strings `NaN`, `Infinity`, and
  * `-Infinity`. [[ResultArrow.decode]] reads them back in arrays of doubles; in maps and structs
  * they stay strings.
  *
  * Every field carries its Wvlet type name in the metadata key
  * [[StatementProtocol.WvletTypeMetadataKey]].
  */
object ResultArrow:
  /** The field metadata key marking a utf8 column that holds JSON text */
  val JsonMetadataKey: String = "wvlet.json"

  private val anyWeaver: Weaver[Any] = summon[Weaver[Any]]

  /** The Arrow schema of a result with these columns */
  def schemaOf(names: IndexedSeq[String], types: IndexedSeq[PType]): ArrowSchema = ArrowSchema(
    names.indices.map(i => fieldOf(names(i), types(i))).toIndexedSeq
  )

  private def fieldOf(name: String, ptype: PType): ArrowField =
    val typeName = ptype.toDataType.typeDescription
    val meta     = Map(StatementProtocol.WvletTypeMetadataKey -> typeName)
    def field(t: ArrowType, extra: Map[String, String] = Map.empty) = ArrowField(
      name,
      t,
      nullable = true,
      metadata = meta ++ extra
    )
    ptype match
      case PType.Bool =>
        field(ArrowType.Bool)
      case PType.Int32 =>
        field(ArrowType.Int(32, isSigned = true))
      case PType.Int64 =>
        field(ArrowType.Int(64, isSigned = true))
      case PType.Float64 =>
        field(ArrowType.FloatingPoint(64))
      case PType.Decimal(p, s) =>
        field(ArrowType.Decimal(p, s, 128))
      case PType.Str | PType.Null =>
        field(ArrowType.Utf8)
      case PType.Date =>
        field(ArrowType.Date32)
      case PType.Timestamp =>
        field(ArrowType.Timestamp(ArrowTimeUnit.MICROSECOND, None))
      case PType.TimestampTz =>
        field(ArrowType.Timestamp(ArrowTimeUnit.MICROSECOND, Some("UTC")))
      case PType.IntervalT | PType.BinaryT | PType.TimeT =>
        field(ArrowType.Utf8)
      case _ =>
        field(ArrowType.Utf8, Map(JsonMetadataKey -> "true"))

  end fieldOf

  /**
    * Writes engine batches of one schema as Arrow IPC streams of about `targetBytes` each: every
    * stream holds the schema, the record batches of one or more engine batches, and the end-of-
    * stream marker, so each decodes on its own. Not thread-safe
    *
    * @param emit
    *   receives each finished stream and its row count
    */
  class StreamEncoder(
      names: IndexedSeq[String],
      types: IndexedSeq[PType],
      targetBytes: Long,
      emit: (Array[Byte], Long) => Unit
  ):
    private val arrowSchema = schemaOf(names, types)
    private val fields      = arrowSchema.toParquet.columns

    private var out: ByteArrayOutputStream = null
    private var writer: ArrowWriter        = null
    private var rows                       = 0L
    private var emitted                    = 0
    // Rows written at a time: about the target size at the last write's bytes per row, so an
    // engine batch larger than the target is cut
    private var sliceRows = 8192

    /** Add an engine batch; a stream is emitted each time one reaches the target size */
    def add(batch: Batch): Unit =
      var from = 0
      while from < batch.size do
        val n    = math.min(batch.size - from, sliceRows)
        val part =
          if from == 0 && n == batch.size then
            batch
          else
            batch.slice(from, from + n)
        write(columnBatchOf(part), n)
        from += n

    /** Add rows of external values (the runner's [[TableRows]]), in column order */
    def addRows(values: IndexedSeq[IndexedSeq[Any]]): Unit =
      if values.nonEmpty then
        write(columnBatchOfRows(values), values.size)

    private def write(b: ColumnBatch, n: Int): Unit =
      if writer == null then
        start()
      val before = out.size()
      writer.write(b)
      rows += n
      val perRow = math.max(1L, (out.size() - before) / n)
      sliceRows = math.max(1L, math.min(Int.MaxValue.toLong, targetBytes / perRow)).toInt
      if out.size() >= targetBytes then
        flush()

    /**
      * Emit the stream being written. With no stream emitted yet, an empty one is emitted, so a
      * result with no rows still has its schema
      */
    def finish(): Unit =
      if writer == null && emitted == 0 then
        start()
      flush()

    private def start(): Unit =
      out = ByteArrayOutputStream()
      writer = Arrow.newStreamWriter(out, arrowSchema)
      rows = 0L

    private def flush(): Unit =
      if writer != null then
        writer.close()
        emit(out.toByteArray, rows)
        emitted += 1
        writer = null
        out = null
        rows = 0L

    private def columnBatchOf(b: Batch): ColumnBatch =
      val n = b.size
      ColumnBatch(n, types.indices.map(i => columnOf(fields(i), types(i), b.column(i), n)))

    private def columnBatchOfRows(values: IndexedSeq[IndexedSeq[Any]]): ColumnBatch =
      val n = values.size
      ColumnBatch(
        n,
        types
          .indices
          .map { c =>
            val vec = Vec.fromValues(types(c), values.map(row => engineValueOf(row(c), types(c))))
            columnOf(fields(c), types(c), vec, n)
          }
      )

  end StreamEncoder

  // Rows converted to a record batch at a time
  private val RowChunk = 8192

  /** Write the rows of `t` as Arrow IPC streams of about `targetBytes` ([[StreamEncoder]]) */
  def encodeRows(t: TableRows, targetBytes: Long, emit: (Array[Byte], Long) => Unit): Unit =
    val fields  = t.schema.fields
    val encoder = StreamEncoder(
      fields.map(_.name.name).toIndexedSeq,
      fields.map(f => PType.fromDataType(f.dataType)).toIndexedSeq,
      targetBytes,
      emit
    )
    t.valueRows.grouped(RowChunk).foreach(chunk => encoder.addRows(chunk.toIndexedSeq))
    encoder.finish()

  /** Write `batches` as Arrow IPC streams of about `targetBytes` ([[StreamEncoder]]) */
  def encodeBatches(
      schema: Schema,
      batches: Iterator[Batch],
      targetBytes: Long,
      emit: (Array[Byte], Long) => Unit
  ): Unit =
    val encoder = StreamEncoder(schema.names, schema.types, targetBytes, emit)
    batches.foreach(encoder.add)
    encoder.finish()

  // An external value (TableRows) as the engine value of `ptype`
  private def engineValueOf(v: Any, ptype: PType): Any =
    if v == null then
      null
    else
      ptype match
        case PType.Bool =>
          ValueOps.toBoolean(v)
        case PType.Int32 =>
          ValueOps.toLong(v).toInt
        case PType.Int64 =>
          ValueOps.toLong(v)
        case PType.Float64 =>
          ValueOps.toDouble(v)
        case _: PType.Decimal =>
          ValueOps.toBigDecimal(v)
        case PType.Str | PType.Null | PType.IntervalT | PType.BinaryT =>
          v.toString
        case PType.Date | PType.Timestamp | PType.TimestampTz | PType.TimeT =>
          v match
            case s: String =>
              ValueOps.cast(s, PType.Str, ptype)
            case _ =>
              v
        case _ =>
          v

  private def nullsOf(v: Vec, n: Int): Array[Boolean] =
    if !v.hasNulls then
      null
    else if v.nulls.length == n then
      v.nulls
    else
      java.util.Arrays.copyOf(v.nulls, n)

  // An engine vector as the uni column vector of its Arrow field
  private def columnOf(field: ParquetField, ptype: PType, v: Vec, n: Int): ColumnVector =
    val nulls          = nullsOf(v, n)
    def isNull(i: Int) = nulls != null && nulls(i)
    (ptype, v) match
      case (PType.Bool, b: BoolVec) =>
        ColumnVector.BooleanColumn(field, java.util.Arrays.copyOf(b.values, n), nulls)
      case (PType.Int32 | PType.Date, i: IntVec) =>
        ColumnVector.IntColumn(field, java.util.Arrays.copyOf(i.values, n), nulls)
      case (PType.Int64 | PType.Timestamp | PType.TimestampTz, l: LongVec) =>
        ColumnVector.LongColumn(field, java.util.Arrays.copyOf(l.values, n), nulls)
      case (PType.Float64, d: DoubleVec) =>
        ColumnVector.DoubleColumn(field, java.util.Arrays.copyOf(d.values, n), nulls)
      case (d: PType.Decimal, _) =>
        decimalColumn(field, d, v, n, nulls)
      case (PType.Bool, _) =>
        ColumnVector.BooleanColumn(
          field,
          Array.tabulate(n)(i => !isNull(i) && ValueOps.toBoolean(v.get(i))),
          nulls
        )
      case (PType.Int32 | PType.Date, _) =>
        ColumnVector.IntColumn(
          field,
          Array.tabulate(n)(i =>
            if isNull(i) then
              0
            else
              ValueOps.toLong(v.get(i)).toInt
          ),
          nulls
        )
      case (PType.Int64 | PType.Timestamp | PType.TimestampTz, _) =>
        ColumnVector.LongColumn(
          field,
          Array.tabulate(n)(i =>
            if isNull(i) then
              0L
            else
              ValueOps.toLong(v.get(i))
          ),
          nulls
        )
      case (PType.Float64, _) =>
        ColumnVector.DoubleColumn(
          field,
          Array.tabulate(n)(i =>
            if isNull(i) then
              0.0
            else
              ValueOps.toDouble(v.get(i))
          ),
          nulls
        )
      case (PType.Str, s: StrVec) =>
        val values = s.values
        textColumn(field, n, nulls, i => values(i))
      case (PType.Str | PType.Null | PType.IntervalT | PType.BinaryT, _) =>
        textColumn(field, n, nulls, i => String.valueOf(v.get(i)))
      case (PType.TimeT, _) =>
        textColumn(field, n, nulls, i => String.valueOf(ValueOps.toExternal(v.get(i), ptype)))
      case _ =>
        val hasDoubles = mayHaveDoubles(ptype)
        textColumn(
          field,
          n,
          nulls,
          i =>
            val value = ValueOps.toExternal(v.get(i), ptype)
            jsonOf(
              if hasDoubles then
                withTextOfNonFinite(value)
              else
                value
            )
        )
    end match

  end columnOf

  private def jsonOf(v: Any): String = anyWeaver.toJson(v)

  private def mayHaveDoubles(t: PType): Boolean =
    t match
      case PType.Float64 | PType.AnyT =>
        true
      case PType.ListT(e) =>
        mayHaveDoubles(e)
      case PType.MapT(k, v) =>
        mayHaveDoubles(k) || mayHaveDoubles(v)
      case PType.StructT(fields) =>
        fields.exists((_, f) => mayHaveDoubles(f))
      case _ =>
        false

  private def withTextOfNonFinite(v: Any): Any =
    v match
      case d: Double if d.isNaN || d.isInfinite =>
        d.toString
      case f: Float if f.isNaN || f.isInfinite =>
        f.toString
      case xs: Seq[?] =>
        xs.map(withTextOfNonFinite)
      case m: Map[?, ?] =>
        m.map((k, x) => withTextOfNonFinite(k) -> withTextOfNonFinite(x))
      case _ =>
        v

  /** The numbers of an array of doubles, or of arrays of them, whose NaN and infinities are text */
  private def withDoubles(v: Any): Any =
    v match
      case s: String =>
        s.toDouble
      case xs: Seq[?] =>
        xs.map(withDoubles)
      case _ =>
        v

  private def isArrayOfDoubles(typeName: String): Boolean =
    def ofDoubles(t: DataType): Boolean =
      t match
        case DataType.ArrayType(e) =>
          e == DataType.DoubleType || ofDoubles(e)
        case _ =>
          false
    try
      ofDoubles(DataType.parse(typeName))
    catch
      // Of a server with other types
      case NonFatal(_) =>
        false

  private def textColumn(
      field: ParquetField,
      n: Int,
      nulls: Array[Boolean],
      text: Int => String
  ): ColumnVector =
    val bytes = new Array[Array[Byte]](n)
    var total = 0
    var i     = 0
    while i < n do
      if nulls == null || !nulls(i) then
        val s = text(i)
        if s != null then
          val b = s.getBytes(StandardCharsets.UTF_8)
          bytes(i) = b
          total += b.length
      i += 1
    binaryColumn(field, bytes, total, nulls)

  private def binaryColumn(
      field: ParquetField,
      bytes: Array[Array[Byte]],
      total: Int,
      nulls: Array[Boolean]
  ): ColumnVector =
    val n       = bytes.length
    val offsets = new Array[Int](n + 1)
    val data    = new Array[Byte](total)
    var pos     = 0
    var i       = 0
    while i < n do
      offsets(i) = pos
      val b = bytes(i)
      if b != null then
        System.arraycopy(b, 0, data, pos, b.length)
        pos += b.length
      i += 1
    offsets(n) = pos
    // A null String in a non-null row (a NULL the vector didn't flag) is a NULL too
    val allNulls =
      if bytes.indices.exists(i => bytes(i) == null && (nulls == null || !nulls(i))) then
        Array.tabulate(n)(i => bytes(i) == null)
      else
        nulls
    ColumnVector.BinaryColumn(field, offsets, data, allNulls, binaryAsString = true)

  private def decimalColumn(
      field: ParquetField,
      d: PType.Decimal,
      v: Vec,
      n: Int,
      nulls: Array[Boolean]
  ): ColumnVector =
    def isNull(i: Int)               = nulls != null && nulls(i)
    def unscaled(i: Int): BigInteger =
      v match
        case l: LongVec if l.ptype == d =>
          BigInteger.valueOf(l.values(i))
        case _ =>
          ValueOps.rescale(ValueOps.toBigDecimal(v.get(i)), d.scale).unscaledValue()
    if d.precision <= 18 then
      val values =
        v match
          case l: LongVec if l.ptype == d =>
            java.util.Arrays.copyOf(l.values, n)
          case _ =>
            Array.tabulate(n)(i =>
              if isNull(i) then
                0L
              else
                unscaled(i).longValueExact()
            )
      ColumnVector.LongColumn(field, values, nulls)
    else
      val bytes =
        Array.tabulate[Array[Byte]](n)(i =>
          if isNull(i) then
            null
          else
            unscaled(i).toByteArray
        )
      binaryColumn(field, bytes, bytes.iterator.filter(_ != null).map(_.length).sum, nulls)

  end decimalColumn

  /**
    * Decode an Arrow IPC stream of a result into rows of the runner's external values: integers as
    * `Long`, decimals, dates, and timestamps as text, JSON columns as `Seq`s and `Map`s
    */
  def decode(bytes: Array[Byte]): DecodedRows = decodeSlice(bytes, 0, Int.MaxValue)._1

  /** At most `maxRows` rows of a result batch after its first `from`, and how many it has */
  def decodeSlice(bytes: Array[Byte], from: Int, maxRows: Int): (DecodedRows, Int) =
    try
      decodeStream(bytes, from, maxRows)
    catch
      case e: WvletLangException =>
        throw e
      case NonFatal(e) =>
        throw StatusCode
          .CORRUPTED_RESULT_BATCH
          .newException(s"The result batch can't be read: ${e.getMessage}", e)

  private def decodeStream(bytes: Array[Byte], from: Int, maxRows: Int): (DecodedRows, Int) =
    val reader = Arrow.openStream(ByteArrayInputStream(bytes))
    try
      val fields = reader.schema.fields
      fields
        .find(f => !isResultType(f.tpe))
        .foreach { f =>
          throw StatusCode
            .CORRUPTED_RESULT_BATCH
            .newException(s"The result batch has a column '${f.name}' of type ${f.tpe}")
        }
      val columns = fields.map(f =>
        ResultColumn(
          f.name,
          f.metadata.getOrElse(StatementProtocol.WvletTypeMetadataKey, f.tpe.toString)
        )
      )
      val rows  = IndexedSeq.newBuilder[IndexedSeq[Any]]
      val until = from.toLong + maxRows
      var size  = 0
      reader
        .readBatches()
        .foreach { b =>
          if fields.isEmpty && b.numRows > 0 then
            throw StatusCode
              .CORRUPTED_RESULT_BATCH
              .newException(s"The result batch has ${b.numRows} rows without columns")
          val readers = fields.indices.map(c => valueReader(fields(c), b.columns(c)))
          var i       = (from - size).max(0)
          val end     = (until - size).min(b.numRows)
          while i < end do
            val r = i
            rows += readers.map(_(r))
            i += 1
          size += b.numRows
        }
      if !reader.sawEndOfStream then
        throw StatusCode.CORRUPTED_RESULT_BATCH.newException("The result batch ended early")
      (DecodedRows(columns, rows.result()), size)
    finally
      reader.close()
    end try

  end decodeStream

  // The types that fieldOf writes. Rows of others, such as Null, take no bytes in a batch, so a
  // few bytes could claim millions of them
  private def isResultType(t: ArrowType): Boolean =
    t match
      case ArrowType.Bool | ArrowType.Utf8 | ArrowType.Date32 =>
        true
      case ArrowType.Int(32 | 64, true) | ArrowType.FloatingPoint(64) =>
        true
      case ArrowType.Decimal(_, _, 128) | ArrowType.Timestamp(ArrowTimeUnit.MICROSECOND, _) =>
        true
      case _ =>
        false

  private def valueReader(field: ArrowField, col: ColumnVector): Int => Any =
    val json = field.metadata.get(JsonMetadataKey).contains("true")
    (field.tpe, col) match
      case (ArrowType.Int(32, _), c: ColumnVector.IntColumn) =>
        i =>
          if c.isNull(i) then
            null
          else
            c.values(i).toLong
      case (ArrowType.Date32, c: ColumnVector.IntColumn) =>
        i =>
          if c.isNull(i) then
            null
          else
            ValueOps.formatDate(c.values(i))
      case (ArrowType.Timestamp(_, tz), c: ColumnVector.LongColumn) =>
        i =>
          if c.isNull(i) then
            null
          else if tz.isDefined then
            ValueOps.formatTimestampTz(c.values(i))
          else
            ValueOps.formatTimestamp(c.values(i))
      case (ArrowType.Decimal(_, s, _), c: ColumnVector.LongColumn) =>
        i =>
          if c.isNull(i) then
            null
          else
            JBigDecimal.valueOf(c.values(i), s).toPlainString
      case (ArrowType.Decimal(_, s, _), c: ColumnVector.BinaryColumn) =>
        i =>
          if c.isNull(i) then
            null
          else
            JBigDecimal(BigInteger(c.getBytes(i)), s).toPlainString
      case (ArrowType.Utf8, c: ColumnVector.BinaryColumn) if json =>
        val hasDoubles = field
          .metadata
          .get(StatementProtocol.WvletTypeMetadataKey)
          .exists(isArrayOfDoubles)
        i =>
          if c.isNull(i) then
            null
          else
            val value = anyWeaver.fromJson(c.getString(i))
            if hasDoubles then
              withDoubles(value)
            else
              value
      case (ArrowType.Utf8, c: ColumnVector.BinaryColumn) =>
        i =>
          if c.isNull(i) then
            null
          else
            c.getString(i)
      case _ =>
        i => col.getValue(i)
    end match

  end valueReader

end ResultArrow
