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
      case Some(p: ParquetField.Primitive) if !p.isRepeated =>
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
        futures.foreach { fu =>
          try
            done ++= fu.get()
          catch
            case e: java.util.concurrent.ExecutionException =>
              err = err.orElse(Some(e.getCause))
        }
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
  def stream(pf: ParquetFile, name: String, groups: IndexedSeq[Int]): InputStream =
    val arrow = arrowField(pf, name).getOrElse(
      throw IllegalArgumentException(s"Column ${name} is not readable as an Arrow stream")
    )
    RowGroupStream(
      pf,
      ArrowSchema(IndexedSeq(arrow)),
      ParquetReadOptions.default.withColumns(name).withBinaryAsString(true),
      groups
    )

  private class RowGroupStream(
      pf: ParquetFile,
      schema: ArrowSchema,
      options: ParquetReadOptions,
      groups: IndexedSeq[Int]
  ) extends InputStream:
    private val queue    = scala.collection.mutable.Queue.empty[Array[Byte]]
    private var head     = 0
    private var buffered = 0L
    private val sink     =
      new OutputStream:
        override def write(b: Int): Unit                             = write(Array(b.toByte), 0, 1)
        override def write(b: Array[Byte], off: Int, len: Int): Unit =
          if len > 0 then
            queue.enqueue(java.util.Arrays.copyOfRange(b, off, off + len))
            buffered += len

    // Writes the schema message
    private val writer = Arrow.newStreamWriter(sink, schema, writeOptions)
    private var next   = 0
    private var done   = false

    /** Encode the next row group, or the end of the stream after the last one */
    private def fill(): Unit =
      if next < groups.size then
        val b = pf.readRowGroup(groups(next), options)
        next += 1
        writer.write(b)
      else
        done = true
        writer.close()

    override def read(): Int =
      val one = new Array[Byte](1)
      if read(one, 0, 1) < 0 then
        -1
      else
        one(0) & 0xff

    override def read(dst: Array[Byte], off: Int, len: Int): Int =
      while buffered == 0 && !done do
        fill()
      if buffered == 0 then
        -1
      else
        var copied = 0
        while copied < len && queue.nonEmpty do
          val a = queue.head
          val n = math.min(a.length - head, len - copied)
          System.arraycopy(a, head, dst, off + copied, n)
          copied += n
          head += n
          if head == a.length then
            queue.dequeue()
            head = 0
        buffered -= copied
        copied

    override def close(): Unit =
      if !done then
        done = true
        writer.abort()

  end RowGroupStream

  /** Hands an input stream to cudf's Arrow reader */
  private class StreamProvider(in: InputStream) extends HostBufferProvider:
    private val scratch = new Array[Byte](1 << 20)

    override def readInto(buffer: HostMemoryBuffer, len: Long): Long =
      var copied = 0L
      var eof    = false
      while copied < len && !eof do
        val n = in.read(scratch, 0, math.min(scratch.length.toLong, len - copied).toInt)
        if n < 0 then
          eof = true
        else
          buffer.setBytes(copied, scratch, 0, n)
          copied += n
      copied

    override def close(): Unit = in.close()

end GpuArrow
