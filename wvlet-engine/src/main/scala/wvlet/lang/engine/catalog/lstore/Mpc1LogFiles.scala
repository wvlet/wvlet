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
package wvlet.lang.engine.catalog.lstore

import wvlet.lang.api.StatusCode
import wvlet.lang.engine.catalog.ParquetSource
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.expr.Kernels
import wvlet.lang.engine.vector.*
import wvlet.lang.lstore.LogValue
import wvlet.uni.cloud.parquet.ColumnVector
import wvlet.uni.cloud.plazma.MPC1
import wvlet.uni.cloud.plazma.MPC1ColumnType
import wvlet.uni.cloud.plazma.MPC1Decoder
import wvlet.uni.cloud.plazma.MPC1Exception
import wvlet.uni.cloud.plazma.MPC1File

/**
  * MPC1 data files, which tables read where they are ([[ExternalFiles]]) and never write. An MPC1
  * file has only column names, so a column is found by its name at the schema version the file was
  * added at, and its values are read as the type it had then. The reader gives NULL for a value of
  * another type, so [[scan]] refuses such files before they are added
  */
object Mpc1LogFiles:
  /** What the catalog records of a file, and the ids of the columns with a NULL in some row */
  case class Scanned(
      rows: Long,
      bytes: Long,
      checksum: Long,
      stats: Seq[ColumnStats],
      withNulls: Set[Int]
  )

  /** Whether a column of type `t` can be read from an MPC1 file */
  def isReadable(t: PType): Boolean =
    t match
      case PType.Int32 | PType.Int64 | PType.Float64 | PType.Bool | PType.Str | PType.BinaryT =>
        true
      case _ =>
        false

  private def decode(name: String, t: PType, block: Array[Byte]): ColumnVector =
    t match
      case PType.Int32 | PType.Int64 =>
        MPC1Decoder.decodeLongs(name, block)
      case PType.Float64 =>
        MPC1Decoder.decodeDoubles(name, block)
      case PType.Bool =>
        MPC1Decoder.decodeBooleans(name, block)
      case PType.Str =>
        MPC1Decoder.decodeStrings(name, block)
      case PType.BinaryT =>
        MPC1Decoder.decodeBinaries(name, block)
      case other =>
        throw StatusCode
          .NOT_IMPLEMENTED
          .newException(s"A column of type ${other.name} can't be read from an MPC1 file")

  // The values of a block in type `t`
  private[lstore] def read(name: String, t: PType, block: Array[Byte], plain: Boolean): Vec =
    val c = decode(name, t, block)
    if t == PType.Int32 then
      Kernels.castTo(ParquetSource.toVec(c, PType.Int64), PType.Int32)
    else
      ParquetSource.toVec(c, t, plainBytes = plain)

  /** Runs `body`, giving an MPC1 file that can't be read as a corrupted data file */
  private[lstore] def reading[A](path: String)(body: => A): A =
    try
      body
    catch
      case e: MPC1Exception =>
        throw StatusCode
          .CORRUPTED_DATA_FILE
          .newException(s"Can't read MPC1 file ${path}: ${e.getMessage}", e)

  /**
    * Reads the file at `path` once for its catalog entry in a table of `columns`. Fails when a
    * value doesn't fit its column's type, and, unless `ignoreExtra`, when the file has a column
    * that the table lacks
    */
  def scan(path: String, location: String, columns: Seq[LogColumn], ignoreExtra: Boolean): Scanned =
    reading(path) {
      val source = ExternalFiles.open(path, location)
      val bytes  =
        try
          if source.size > Int.MaxValue - 16 then
            throw StatusCode
              .NOT_IMPLEMENTED
              .newException(s"${path} has ${source.size} bytes, over the limit of 2 GiB")
          val all = new Array[Byte](source.size.toInt)
          ExternalFiles
            .chunks(source)
            .foldLeft(0) { (at, c) =>
              System.arraycopy(c, 0, all, at, c.length)
              at + c.length
            }
          all
        finally
          source.close()
      val file = MPC1.open(bytes)
      try
        def invalid(why: String): Nothing =
          throw StatusCode.INVALID_ARGUMENT.newException(s"Can't add ${path}: ${why}")
        val names = file.columnNames
        if names.isEmpty then
          invalid("it has no columns")
        if names.distinct.size != names.size then
          invalid(s"it has two columns named ${names.diff(names.distinct).head}")
        val extra = names.filterNot(n => columns.exists(_.name == n))
        if extra.nonEmpty && !ignoreExtra then
          invalid(
            s"the table has no column ${extra.mkString(", ")}: add it to the table, or leave its " +
              "values out with ignore_extra_columns: true"
          )
        val present = columns.filter(c => file.column(c.name).isDefined)
        if present.isEmpty then
          invalid(s"it has none of the table's columns, but ${names.mkString(", ")}")
        var rows      = Option.empty[Long]
        val withNulls = Set.newBuilder[Int]
        val stats     = present.flatMap { c =>
          if !isReadable(c.ptype) then
            invalid(
              s"column ${c.name} has the type ${c.dataType}, which an MPC1 file can't hold: use " +
                "int, long, double, boolean, string, or binary"
            )
          val block = file.readColumnBlock(file.column(c.name).get)
          val v     = checked(c, block, invalid)
          if rows.exists(_ != v.size) then
            invalid(s"its columns have different numbers of rows (${rows.get} and ${v.size})")
          rows = Some(v.size.toLong)
          if v.nulls != null && (0 until v.size).exists(v.isNull) then
            withNulls += c.id
          ColumnStatistics.of(
            Schema(IndexedSeq(Field(c.name, c.ptype))),
            IndexedSeq(Some(c.id)),
            Seq(Batch(Array(v), v.size))
          )
        }
        // A column the file lacks is NULL in every row
        val missing = columns
          .diff(present)
          .map(c => ColumnStats(c.id, LogValue.NullValue, LogValue.NullValue, rows.get))
        if rows.get > 0 then
          withNulls ++= missing.map(_.columnId)
        Scanned(
          rows.get,
          bytes.length.toLong,
          LogFiles.checksum(bytes),
          stats ++ missing,
          withNulls.result()
        )
      finally
        file.close()
      end try
    }

  // The values of column `c`, all of which fit its type
  private def checked(c: LogColumn, block: Array[Byte], invalid: String => Nothing): Vec =
    import MPC1ColumnType.*
    val inFile = MPC1Decoder.columnType(block)
    val fits   =
      (inFile, c.ptype) match
        case (NIL, _) | (LONG, PType.Int32 | PType.Int64 | PType.Float64) |
            (DOUBLE, PType.Float64) | (BOOLEAN, PType.Bool) | (STRING, PType.Str | PType.BinaryT) |
            (BINARY, PType.BinaryT) =>
          true
        case _ =>
          false
    if !fits then
      invalid(s"column ${c.name} is ${c.dataType}, but the file has values of ${nameOf(inFile)}")
    def tooLarge() = invalid(s"column ${c.name} has a value out of the range of ${c.dataType}")
    c.ptype match
      case PType.Int32 | PType.Int64 =>
        val longs = MPC1Decoder.decodeLongs(c.name, block)
        // An unsigned value over Long.MaxValue is NULL as a long, but not as a double
        if block.contains(0xcf.toByte) &&
          nullsOf(longs) != nullsOf(MPC1Decoder.decodeDoubles(c.name, block))
        then
          tooLarge()
        if c.ptype == PType.Int32 && longs.values.exists(x => x != x.toInt) then
          tooLarge()
        read(c.name, c.ptype, block, plain = false)
      case t =>
        read(c.name, t, block, plain = false)

  private def nullsOf(c: ColumnVector): Int =
    val flags = c.nullFlags
    if flags == null then
      0
    else
      flags.count(identity)

  private def nameOf(t: MPC1ColumnType): String =
    t match
      case MPC1ColumnType.ANY =>
        "several types, or lists or maps"
      case other =>
        s"type ${other.toString.toLowerCase}"

end Mpc1LogFiles

/**
  * An MPC1 file (at its absolute path) of a table with `columns`, whose columns were `written` when
  * it was added. It is one batch, since the format has no parts to read on their own
  */
private class Mpc1LogPart(
    val name: String,
    location: String,
    val file: DataFile,
    columns: Seq[LogColumn],
    override val written: Seq[LogColumn]
) extends LogPart:
  override def schema: Schema   = LogTableFiles.schemaOf(columns)
  override def isOlder: Boolean = false

  override def fileParts(spec: ScanSpec): Option[IndexedSeq[LogFilePart]] = None

  /** An estimate of the bytes that the columns of `spec` take once read */
  def decodedBytes(spec: ScanSpec): Long =
    val width = wanted(spec).map(c => Mpc1LogPart.valueBytes(c.ptype)).sum
    width * file.rows

  private def wanted(spec: ScanSpec): Seq[LogColumn] =
    spec.columns match
      case None =>
        columns
      case Some(names) =>
        names.map(n =>
          columns
            .find(_.name == n)
            .orElse(columns.find(_.name.equalsIgnoreCase(n)))
            .getOrElse(throw StatusCode.COLUMN_NOT_FOUND.newException(s"No column ${n} in ${name}"))
        )

  override def scan(spec: ScanSpec): Iterator[Batch] =
    val read = wanted(spec)
    // The bytes are read when the caller asks for the batch
    Iterator.single(()).map(_ => readColumns(read, spec))

  private def readColumns(read: Seq[LogColumn], spec: ScanSpec): Batch =
    Mpc1LogFiles.reading(file.path) {
      ExternalFiles.reading(file, location) { source =>
        val rows                  = file.rows.toInt
        lazy val opened: MPC1File = MPC1File.open(source)
        val vecs                  = read.map { c =>
          written.find(_.id == c.id).flatMap(w => opened.column(w.name).map(w -> _)) match
            case None =>
              Vec.nullVec(c.ptype, rows)
            case Some((w, column)) =>
              val v = Mpc1LogFiles.read(
                w.name,
                w.ptype,
                opened.readColumnBlock(column),
                spec.plainStringBytes
              )
              if v.size != rows then
                throw StatusCode
                  .CORRUPTED_DATA_FILE
                  .newException(
                    s"Column ${w.name} of ${file.path} has ${v.size} rows, but its catalog entry " +
                      s"records ${rows}: it was replaced after it was added"
                  )
              if w.ptype == c.ptype then
                v
              else
                Kernels.castTo(v, c.ptype)
        }
        Batch(vecs.toArray, rows)
      }
    }

end Mpc1LogPart

private object Mpc1LogPart:
  private def valueBytes(t: PType): Long =
    t match
      case PType.Bool =>
        1L
      case PType.Int32 =>
        4L
      case PType.Str | PType.BinaryT =>
        32L
      case _ =>
        8L
