/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
package wvlet.lang.engine
package bench

import wvlet.lang.api.StatusCode
import wvlet.uni.cloud.parquet.*
import wvlet.uni.cloud.parquet.ColumnVector.*
import wvlet.uni.cloud.parquet.format.LogicalType
import wvlet.uni.msgpack.spi.Value
import wvlet.uni.msgpack.spi.Value.*

import java.io.ByteArrayOutputStream
import java.util.SplittableRandom

/**
  * The rows of `engine-bench formats`: TPC-H lineitem, or data made from it. All of it is
  * deterministic, so that runs compare. Lists and structs have no nulls, only the columns do.
  */
private[bench] object FormatBenchData:
  val Key = "l_orderkey"

  private val Nulls = "nulls-([1-9][0-9]?)".r
  private val Wide  = "wide-([1-9][0-9]{0,3})".r
  private val Seed  = 20261224L

  /** What `--data` names: makes the rows from those of lineitem */
  def shapeOf(name: String): ColumnBatch => ColumnBatch =
    name match
      case "lineitem" =>
        identity
      case "unsorted" =>
        shuffled
      case "nested" =>
        orders
      case Nulls(percent) =>
        withNulls(_, percent.toInt)
      case Wide(columns) =>
        wide(_, columns.toInt)
      case _ =>
        throw StatusCode
          .INVALID_ARGUMENT
          .newException(
            s"Unknown data ${name}: lineitem, unsorted, nested, nulls-<percent>, or wide-<columns>"
          )

  private def shuffled(b: ColumnBatch): ColumnBatch =
    val random = SplittableRandom(Seed)
    val rows   = Array.range(0, b.numRows)
    (rows.length - 1 to 1 by -1).foreach { i =>
      val j = random.nextInt(i + 1)
      val r = rows(i)
      rows(i) = rows(j)
      rows(j) = r
    }
    pick(b, rows)

  /** Nulls in every column but the key, independent of each other */
  private def withNulls(b: ColumnBatch, percent: Int): ColumnBatch =
    val random = SplittableRandom(Seed)
    b.copy(columns =
      b.columns
        .map { c =>
          if c.name == Key then
            c
          else
            val nulls = Array.fill(b.numRows)(random.nextInt(100) < percent)
            c match
              case x: LongColumn =>
                LongColumn(
                  x.field,
                  x.values
                    .zip(nulls)
                    .map((v, n) =>
                      if n then
                        0L
                      else
                        v
                    ),
                  nulls
                )
              case x: DoubleColumn =>
                DoubleColumn(
                  x.field,
                  x.values
                    .zip(nulls)
                    .map((v, n) =>
                      if n then
                        0.0
                      else
                        v
                    ),
                  nulls
                )
              case x: BinaryColumn =>
                val kept = pick(x, nulls.indices.filterNot(nulls(_)).toArray).asInstanceOf[
                  BinaryColumn
                ]
                var k       = 0
                val offsets = new Array[Int](nulls.length + 1)
                nulls
                  .indices
                  .foreach { i =>
                    if !nulls(i) then
                      k += 1
                    offsets(i + 1) = kept.offsets(k)
                  }
                BinaryColumn(x.field, offsets, kept.data, nulls)
              case other =>
                throw unexpected(other)
            end match
        }
    )

  end withNulls

  /** The columns of lineitem over and over, up to `n` of them */
  private def wide(b: ColumnBatch, n: Int): ColumnBatch =
    val width = b.columns.size
    val names = (0 until n).map { i =>
      val name = b.columns(i % width).name
      if i < width then
        name
      else
        s"${name}_${i / width}"
    }
    val schema = names
      .zipWithIndex
      .foldLeft(ParquetSchema.builder("lineitem")) { case (s, (name, i)) =>
        s.optional(name, typeOf(b.columns(i % width)))
      }
      .build()
    ColumnBatch(
      b.numRows,
      schema
        .fields
        .zipWithIndex
        .map { (f, i) =>
          b.columns(i % width) match
            case x: LongColumn =>
              LongColumn(f, x.values, null)
            case x: DoubleColumn =>
              DoubleColumn(f, x.values, null)
            case x: BinaryColumn =>
              BinaryColumn(f, x.offsets, x.data, null)
            case other =>
              throw unexpected(other)
        }
    )

  end wide

  /** A row per order: its key, a list of its part keys, and a list of structs of its items */
  private def orders(b: ColumnBatch): ColumnBatch =
    import ParquetType.*
    val keys   = b.column(Key).asInstanceOf[LongColumn].values
    val starts = keys.indices.filter(i => i == 0 || keys(i) != keys(i - 1)).toArray
    val inItem = Seq("l_quantity", "l_extendedprice", "l_shipdate", "l_shipmode", "l_comment")
    val schema = ParquetSchema
      .builder("orders")
      .optional(Key, INT64)
      .optional("partkeys", list(INT64))
      .optional(
        "items",
        list(struct(inItem.map(n => ParquetColumn.optional(n, typeOf(b.column(n))))*))
      )
      .build()
    val offsets                                      = starts :+ keys.length
    def elementOf(field: ParquetField): ParquetField =
      field match
        case ParquetField.Group(children = Seq(repeated: ParquetField.Group)) =>
          repeated.children.head
        case other =>
          throw IllegalStateException(s"Not a list: ${other}")
    val Seq(key, partkeys, items) = schema.fields: @unchecked
    val item                      = elementOf(items).asInstanceOf[ParquetField.Group]
    ColumnBatch(
      starts.length,
      IndexedSeq(
        LongColumn(key, starts.map(keys(_)), null),
        ListColumn(
          partkeys,
          offsets,
          LongColumn(
            elementOf(partkeys),
            b.column("l_partkey").asInstanceOf[LongColumn].values,
            null
          ),
          null
        ),
        ListColumn(
          items,
          offsets,
          StructColumn(
            item,
            keys.length,
            item
              .children
              .map(f =>
                b.column(f.name) match
                  case x: LongColumn =>
                    LongColumn(f, x.values, null)
                  case x: DoubleColumn =>
                    DoubleColumn(f, x.values, null)
                  case x: BinaryColumn =>
                    BinaryColumn(f, x.offsets, x.data, null)
                  case other =>
                    throw unexpected(other)
              ),
            null
          ),
          null
        )
      )
    )

  end orders

  private def unexpected(c: ColumnVector): BenchFailed = BenchFailed(
    s"Unexpected column: ${c.name} (${c.getClass.getSimpleName})"
  )

  private def requireNoNulls(c: ColumnVector): Unit =
    if c.hasNulls then
      throw BenchFailed(s"${c.name}: nulls in lists and structs aren't supported here")

  /** The rows from `from` until `until` */
  def slice(b: ColumnBatch, from: Int, until: Int): ColumnBatch = pick(b, Array.range(from, until))

  private def pick(b: ColumnBatch, rows: Array[Int]): ColumnBatch = ColumnBatch(
    rows.length,
    b.columns.map(pick(_, rows))
  )

  /** The given rows of a column, in order */
  private def pick(c: ColumnVector, rows: Array[Int]): ColumnVector =
    def nulls: Array[Boolean] =
      if c.nullFlags == null then
        null
      else
        rows.map(c.nullFlags(_))
    def picked(offsets: Array[Int]): Array[Int] =
      rows.scanLeft(0)((s, r) => s + offsets(r + 1) - offsets(r))
    c match
      case x: LongColumn =>
        LongColumn(x.field, rows.map(x.values(_)), nulls)
      case x: DoubleColumn =>
        DoubleColumn(x.field, rows.map(x.values(_)), nulls)
      case x: BinaryColumn =>
        val offsets = picked(x.offsets)
        val data    = new Array[Byte](offsets.last)
        rows
          .indices
          .foreach(i =>
            System.arraycopy(x.data, x.offsets(rows(i)), data, offsets(i), x.length(rows(i)))
          )
        BinaryColumn(x.field, offsets, data, nulls)
      case x: ListColumn =>
        val elements = rows.flatMap(r => Iterator.range(x.offsets(r), x.offsets(r + 1)))
        ListColumn(x.field, picked(x.offsets), pick(x.elements, elements), nulls)
      case x: StructColumn =>
        StructColumn(x.field, rows.length, x.children.map(pick(_, rows)), nulls)
      case other =>
        throw unexpected(other)

  def schemaOf(b: ColumnBatch): ParquetSchema = b
    .columns
    .foldLeft(ParquetSchema.builder("rows"))((s, c) => s.optional(c.name, typeOf(c)))
    .build()

  private def typeOf(c: ColumnVector): ParquetType =
    c match
      case _: LongColumn =>
        ParquetType.INT64
      case _: DoubleColumn =>
        ParquetType.DOUBLE
      case _: BinaryColumn =>
        ParquetType.STRING
      case x: ListColumn =>
        ParquetType.list(typeOf(x.elements))
      case x: StructColumn =>
        ParquetType.struct(x.children.map(f => ParquetColumn.optional(f.name, typeOf(f)))*)
      case other =>
        throw unexpected(other)

  /** A row's value as an MPC1 file stores it */
  def msgpackValue(c: ColumnVector, i: Int): Value =
    if c.isNull(i) then
      NilValue
    else
      c match
        case x: LongColumn =>
          LongValue(x.values(i))
        case x: DoubleColumn =>
          DoubleValue(x.values(i))
        case x: BinaryColumn =>
          StringValue(x.getString(i))
        case x: ListColumn =>
          ArrayValue((x.offsets(i) until x.offsets(i + 1)).map(msgpackValue(x.elements, _)))
        case x: StructColumn =>
          MapValue(x.children.map(f => (StringValue(f.name): Value) -> msgpackValue(f, i)).toMap)
        case other =>
          throw unexpected(other)

  /** A row's value as Parquet's record writer takes it */
  def recordValue(c: ColumnVector, i: Int): Any =
    c match
      case x: BinaryColumn =>
        x.getString(i)
      case _ =>
        c.getValue(i)

  /** A checksum that depends on every row, and adds up over batches and files. A null counts 1 */
  def sum(v: ColumnVector): Long =
    var s     = 0L
    var i     = 0
    val nulls = v.nullFlags
    v match
      case x: LongColumn =>
        val a = x.values
        if nulls == null then
          while i < a.length do
            s += a(i)
            i += 1
        else
          while i < a.length do
            s += (
              if nulls(i) then
                1L
              else
                a(i)
            )
            i += 1
      case x: DoubleColumn =>
        val a = x.values
        if nulls == null then
          while i < a.length do
            s += java.lang.Double.doubleToRawLongBits(a(i))
            i += 1
        else
          while i < a.length do
            s += (
              if nulls(i) then
                1L
              else
                java.lang.Double.doubleToRawLongBits(a(i))
            )
            i += 1
      case x: BinaryColumn =>
        val n = x.size
        while i < n do
          val from = x.offsets(i)
          val to   = x.offsets(i + 1)
          if to > from then
            s += (to - from) * 31L + x.data(from) * 7L + x.data(to - 1)
          i += 1
        if nulls != null then
          s += nulls.count(identity)
      case x: ListColumn =>
        requireNoNulls(x)
        s += (x.offsets.last - x.offsets.head) * 31L + sum(x.elements)
      case x: StructColumn =>
        requireNoNulls(x)
        x.children.foreach(f => s += sum(f))
      case other =>
        throw unexpected(other)
    end match
    s

  end sum

  /** [[sum]] of the same rows as MessagePack values */
  def sum(values: Iterator[Value]): Long =
    def of(v: Value): Long =
      v match
        case LongValue(x) =>
          x
        case DoubleValue(x) =>
          java.lang.Double.doubleToRawLongBits(x)
        case StringValue(x) =>
          // lineitem's strings are ASCII
          if x.isEmpty then
            0L
          else
            x.length * 31L + x.charAt(0) * 7L + x.charAt(x.length - 1)
        case ArrayValue(xs) =>
          var s = xs.size * 31L
          xs.foreach(x => s += of(x))
          s
        case MapValue(fields) =>
          var s = 0L
          fields.foreach((_, x) => s += of(x))
          s
        case NilValue =>
          1L
        case other =>
          throw BenchFailed(s"Unexpected value: ${other}")
    var s = 0L
    values.foreach(v => s += of(v))
    s

  /** [[sum]] over the rows whose key is in the range */
  def sumInRange(keys: LongColumn, values: Seq[ColumnVector], lo: Long, hi: Long): Long =
    val k = keys.values
    var s = 0L
    values.foreach { v =>
      var i     = 0
      val nulls = v.nullFlags
      v match
        case x: LongColumn =>
          while i < k.length do
            if k(i) >= lo && k(i) <= hi then
              s += (
                if nulls != null && nulls(i) then
                  1L
                else
                  x.values(i)
              )
            i += 1
        case x: DoubleColumn =>
          while i < k.length do
            if k(i) >= lo && k(i) <= hi then
              s += (
                if nulls != null && nulls(i) then
                  1L
                else
                  java.lang.Double.doubleToRawLongBits(x.values(i))
              )
            i += 1
        case other =>
          throw unexpected(other)
    }
    s

  end sumInRange

  /** Whether `read` holds the rows of `source` from `from` on */
  def sameRows(read: ColumnVector, source: ColumnVector, from: Int): Boolean =
    from + read.size <= source.size &&
      (0 until read.size).forall(i => same(read, i, source, from + i))

  private def same(a: ColumnVector, i: Int, b: ColumnVector, j: Int): Boolean =
    a.isNull(i) == b.isNull(j) && (
      a.isNull(i) || (
        (a, b) match
          case (a: LongColumn, b: LongColumn) =>
            a.values(i) == b.values(j)
          case (a: DoubleColumn, b: DoubleColumn) =>
            a.values(i).equals(b.values(j))
          case (a: BinaryColumn, b: BinaryColumn) =>
            java
              .util
              .Arrays
              .equals(
                a.data,
                a.offsets(i),
                a.offsets(i + 1),
                b.data,
                b.offsets(j),
                b.offsets(j + 1)
              )
          case (a: ListColumn, b: ListColumn) =>
            val n = a.offsets(i + 1) - a.offsets(i)
            n == b.offsets(j + 1) - b.offsets(j) &&
            (0 until n).forall(k =>
              same(a.elements, a.offsets(i) + k, b.elements, b.offsets(j) + k)
            )
          case (a: StructColumn, b: StructColumn) =>
            a.children.map(_.name) == b.children.map(_.name) &&
            a.children.zip(b.children).forall((x, y) => same(x, i, y, j))
          case _ =>
            false
      )
    )

  /** Reads up to `limit` rows of a lineitem file into columns of the types both formats have */
  def load(path: String, limit: Int): ColumnBatch =
    val in = Parquet.open(path)
    try
      val n      = math.min(limit.toLong, in.numRows).toInt
      val fields = in.schema.fields
      val schema = fields
        .foldLeft(ParquetSchema.builder("lineitem")) { (b, f) =>
          val tpe =
            f match
              case p: ParquetField.Primitive if isDecimal(p) =>
                ParquetType.DOUBLE
              case p: ParquetField.Primitive if p.physicalType.toString.startsWith("INT") =>
                ParquetType.INT64
              case _ =>
                ParquetType.STRING
          b.optional(f.name, tpe)
        }
        .build()
      val longs   = fields.map(_ => new Array[Long](0)).toArray
      val doubles = fields.map(_ => new Array[Double](0)).toArray
      val offsets = fields.map(_ => new Array[Int](0)).toArray
      val bytes   = fields.map(_ => ByteArrayOutputStream()).toArray
      var row     = 0
      val batches = in.readBatches()
      while row < n && batches.hasNext do
        val b    = batches.next()
        val take = math.min(b.numRows, n - row)
        b.columns
          .zipWithIndex
          .foreach { (v, c) =>
            if v.hasNulls then
              throw BenchFailed(s"${path}: ${v.name} has nulls, which this benchmark doesn't use")
            def longValues(get: Int => Long): Unit =
              if isDecimal(v.field) then
                if doubles(c).isEmpty then
                  doubles(c) = new Array[Double](n)
                val scale = math.pow(10, decimalScale(v.field))
                (0 until take).foreach(i => doubles(c)(row + i) = get(i) / scale)
              else
                if longs(c).isEmpty then
                  longs(c) = new Array[Long](n)
                (0 until take).foreach(i => longs(c)(row + i) = get(i))
            v match
              case x: LongColumn =>
                longValues(i => x.values(i))
              case x: IntColumn =>
                longValues(i => x.values(i).toLong)
              case x: BinaryColumn =>
                if offsets(c).isEmpty then
                  offsets(c) = new Array[Int](n + 1)
                (0 until take).foreach { i =>
                  bytes(c).write(x.data, x.offsets(i), x.length(i))
                  offsets(c)(row + i + 1) = bytes(c).size()
                }
              case other =>
                throw BenchFailed(s"${path}: ${v.name} has an unexpected type: ${other.getClass}")
          }
        row += take
      end while
      ColumnBatch(
        n,
        schema
          .fields
          .zipWithIndex
          .map { (f, c) =>
            if longs(c).nonEmpty then
              LongColumn(f, longs(c), null)
            else if doubles(c).nonEmpty then
              DoubleColumn(f, doubles(c), null)
            else
              BinaryColumn(f, offsets(c), bytes(c).toByteArray, null)
          }
      )
    finally
      in.close()

    end try

  end load

  private def isDecimal(f: ParquetField): Boolean = f
    .logicalType
    .exists {
      case _: LogicalType.Decimal =>
        true
      case _ =>
        false
    }

  private def decimalScale(f: ParquetField): Int = f
    .logicalType
    .collect { case d: LogicalType.Decimal =>
      d.scale
    }
    .getOrElse(0)

end FormatBenchData
