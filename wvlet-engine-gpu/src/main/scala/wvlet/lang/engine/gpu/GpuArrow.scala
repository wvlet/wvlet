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
package wvlet.lang.engine.gpu

import ai.rapids.cudf.ArrowIPCOptions
import ai.rapids.cudf.ColumnVector
import ai.rapids.cudf.DType
import ai.rapids.cudf.HostBufferProvider
import ai.rapids.cudf.HostMemoryBuffer
import ai.rapids.cudf.Table
import wvlet.uni.cloud.arrow.Arrow
import wvlet.uni.cloud.arrow.ArrowField
import wvlet.uni.cloud.arrow.ArrowSchema
import wvlet.uni.cloud.arrow.ArrowType
import wvlet.uni.cloud.arrow.ArrowWriteOptions
import wvlet.uni.cloud.parquet.Parquet
import wvlet.uni.cloud.parquet.ParquetField
import wvlet.uni.cloud.parquet.ParquetFile
import wvlet.uni.cloud.parquet.ParquetReadOptions
import wvlet.uni.cloud.parquet.format.LogicalType
import wvlet.uni.cloud.parquet.format.PhysicalType

import java.io.InputStream
import java.io.OutputStream
import scala.collection.mutable.ArrayBuffer

/**
  * Reads a Parquet column into device memory as an Arrow IPC stream ([[GpuScanFormat.Arrow]]): Uni
  * decodes the row groups on the host and writes each as an Arrow record batch, which cudf loads
  * with its Arrow reader, instead of cudf decoding the Parquet pages on the device
  */
object GpuArrow:

  /** cudf requires 64-byte aligned buffers in the streams it reads */
  private val writeOptions = ArrowWriteOptions.default.withAlignment(64)

  /**
    * The Arrow field cudf loads for a Parquet column of `pf`, or None when the column needs cudf's
    * Parquet reader (nested or unsupported types). Strings without a logical type are utf8, as
    * cudf's Parquet reader reads them.
    */
  def arrowField(pf: ParquetFile, name: String): Option[ArrowField] =
    pf.schema.field(name) match
      case Some(p: ParquetField.Primitive) if !p.isRepeated && !binaryDecimal(p) =>
        try
          ArrowSchema
            .fromParquet(pf.schema, binaryAsString = true)
            .field(name)
            .filter(a => supported(a.tpe))
            .map(a =>
              // Decimals keep their stored width (decimal32/64), as cudf's Parquet reader does,
              // rather than widening to decimal128 and casting back on the device
              (a.tpe, p.physicalType) match
                case (ArrowType.Decimal(precision, scale, _), PhysicalType.INT32) =>
                  a.copy(tpe = ArrowType.Decimal(precision, scale, 32))
                case (ArrowType.Decimal(precision, scale, _), PhysicalType.INT64) =>
                  a.copy(tpe = ArrowType.Decimal(precision, scale, 64))
                case _ =>
                  a
            )
        catch
          case _: Exception =>
            None
      case _ =>
        None

  // Decimals stored as bytes: cudf's Parquet reader picks their device width itself
  private def binaryDecimal(p: ParquetField.Primitive): Boolean =
    p.logicalType.exists(_.isInstanceOf[LogicalType.Decimal]) &&
      p.physicalType != PhysicalType.INT32 && p.physicalType != PhysicalType.INT64

  private def supported(t: ArrowType): Boolean =
    t match
      case ArrowType.Bool | ArrowType.Utf8 | ArrowType.Date32 | ArrowType.FloatingPoint(_) =>
        true
      case ArrowType.Int(_, _) | ArrowType.Timestamp(_, _) =>
        true
      case ArrowType.Decimal(p, _, _) =>
        p <= 38
      case _ =>
        false

  /**
    * The device type cudf's Parquet reader gives a decimal column: DECIMAL32 or DECIMAL64 for
    * values stored as INT32 or INT64, DECIMAL128 otherwise. The Arrow path casts to it, so cached
    * columns have the same types with either format.
    */
  private def parquetDecimalType(pf: ParquetFile, name: String): Option[DType] =
    pf.schema.field(name) match
      case Some(p: ParquetField.Primitive) =>
        p.logicalType match
          case Some(LogicalType.Decimal(scale, _)) =>
            val id =
              p.physicalType match
                case PhysicalType.INT32 =>
                  DType.DTypeEnum.DECIMAL32
                case PhysicalType.INT64 =>
                  DType.DTypeEnum.DECIMAL64
                case _ =>
                  DType.DTypeEnum.DECIMAL128
            Some(DType.create(id, -scale))
          case _ =>
            None
      case _ =>
        None

  /**
    * The column `name` of the open file `pf`, from the row groups `groups`, as one device column
    * (concatenated when cudf returns several tables). The caller closes it.
    */
  def readColumn(
      pf: ParquetFile,
      path: String,
      name: String,
      groups: IndexedSeq[Int]
  ): ColumnVector =
    // Uni decodes on the host, so contiguous slices of the row groups stream to cudf in parallel,
    // each slice from its own file handle and thread
    val k      = math.min(parallelism, groups.size)
    val slices = (0 until k).map(i => groups.slice(i * groups.size / k, (i + 1) * groups.size / k))
    val tables =
      if k <= 1 then
        readTables(pf, name, groups)
      else
        val futures = slices.map { slice =>
          pool.submit(() =>
            val f = Parquet.open(path)
            try readTables(f, name, slice)
            finally f.close()
          )
        }
        val done = ArrayBuffer.empty[Table]
        var err  = Option.empty[Throwable]
        // Wait for every slice, even after a failure or an interrupt, so that none keeps decoding
        // and every table it read is closed
        futures.foreach { fu =>
          var waiting = true
          while waiting do
            try
              done ++= fu.get()
              waiting = false
            catch
              case e: java.util.concurrent.ExecutionException =>
                err = err.orElse(Some(e.getCause))
                waiting = false
              case e: InterruptedException =>
                err = err.orElse(Some(e))
        }
        if err.exists(_.isInstanceOf[InterruptedException]) then
          Thread.currentThread().interrupt()
        err.foreach { e =>
          done.foreach(_.close())
          throw e
        }
        done.toSeq
    try
      val cv =
        tables.size match
          case 0 =>
            throw IllegalStateException(s"No rows read from column ${name}")
          case 1 =>
            tables.head.getColumn(0).incRefCount()
          case _ =>
            ColumnVector.concatenate(tables.map(_.getColumn(0))*)
      parquetDecimalType(pf, name) match
        case Some(d) if cv.getType != d =>
          try cv.castTo(d)
          finally cv.close()
        case _ =>
          cv
    finally
      tables.foreach(_.close())

  end readColumn

  /** The tables cudf reads from the Arrow stream of `groups`, which the caller closes */
  private def readTables(pf: ParquetFile, name: String, groups: IndexedSeq[Int]): Seq[Table] =
    val tables = ArrayBuffer.empty[Table]
    val source = StreamProvider(stream(pf, name, groups))
    try
      val reader = Table.readArrowIPCChunked(ArrowIPCOptions.DEFAULT, source)
      try
        var t = reader.getNextIfAvailable()
        while t != null do
          tables += t
          t = reader.getNextIfAvailable()
      finally
        reader.close()
      tables.toSeq
    catch
      case e: Throwable =>
        tables.foreach(_.close())
        throw e
    finally
      source.close()

  private val parallelism = Runtime.getRuntime.availableProcessors()

  private lazy val pool = java
    .util
    .concurrent
    .Executors
    .newFixedThreadPool(
      parallelism,
      r =>
        val t = Thread(r, "gpu-arrow-scan")
        t.setDaemon(true)
        t
    )

  /**
    * The Arrow stream of column `name` of `pf` over the row groups `groups`: the schema, then one
    * record batch per row group, decoded and encoded only when the previous one has been read
    */
  def stream(pf: ParquetFile, name: String, groups: IndexedSeq[Int]): RowGroupStream =
    val arrow = arrowField(pf, name).getOrElse(
      throw IllegalArgumentException(s"Column ${name} is not readable as an Arrow stream")
    )
    RowGroupStream(
      pf,
      ArrowSchema(IndexedSeq(arrow)),
      ParquetReadOptions.default.withColumns(name).withBinaryAsString(true),
      groups
    )

  /** The encoded stream, buffered one row group at a time in one reused array */
  class RowGroupStream private[GpuArrow] (
      pf: ParquetFile,
      schema: ArrowSchema,
      options: ParquetReadOptions,
      groups: IndexedSeq[Int]
  ) extends InputStream:
    private var buf  = new Array[Byte](1 << 16)
    private var rpos = 0
    private var wpos = 0
    private val sink =
      new OutputStream:
        override def write(b: Int): Unit                             = write(Array(b.toByte), 0, 1)
        override def write(b: Array[Byte], off: Int, len: Int): Unit =
          if wpos + len > buf.length then
            buf = java.util.Arrays.copyOf(buf, math.max(wpos + len, 2 * buf.length))
          System.arraycopy(b, off, buf, wpos, len)
          wpos += len

    // Writes the schema message
    private val writer = Arrow.newStreamWriter(sink, schema, writeOptions)
    private var next   = 0
    private var done   = false

    /** Encode the next row group, or the end of the stream after the last one */
    private def fill(): Unit =
      rpos = 0
      wpos = 0
      if next < groups.size then
        val b = pf.readRowGroup(groups(next), options)
        next += 1
        writer.write(b)
      else
        done = true
        writer.close()

    /**
      * Pass up to `max` buffered bytes to `to(bytes, offset, length)`, encoding the next row group
      * first when none are buffered; -1 at the end of the stream
      */
    def drain(max: Long, to: (Array[Byte], Int, Int) => Unit): Int =
      while rpos == wpos && !done do
        fill()
      if rpos == wpos then
        -1
      else
        val n = math.min((wpos - rpos).toLong, max).toInt
        to(buf, rpos, n)
        rpos += n
        n

    override def read(): Int =
      val one = new Array[Byte](1)
      if read(one, 0, 1) < 0 then
        -1
      else
        one(0) & 0xff

    override def read(dst: Array[Byte], off: Int, len: Int): Int = drain(
      len,
      (b, from, n) => System.arraycopy(b, from, dst, off, n)
    )

    override def close(): Unit =
      if !done then
        done = true
        writer.abort()

  end RowGroupStream

  /** Hands the stream to cudf's Arrow reader, copying straight into cudf's host buffers */
  private class StreamProvider(in: RowGroupStream) extends HostBufferProvider:
    override def readInto(buffer: HostMemoryBuffer, len: Long): Long =
      var copied = 0L
      var eof    = false
      while copied < len && !eof do
        val at = copied
        val n  = in.drain(len - copied, (b, from, k) => buffer.setBytes(at, b, from, k))
        if n < 0 then
          eof = true
        else
          copied += n
      copied

    override def close(): Unit = in.close()

end GpuArrow
