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

import wvlet.lang.BuildInfo
import wvlet.lang.api.StatusCode
import wvlet.lang.engine.catalog.DataFileWriter
import wvlet.uni.cli.launcher.option
import wvlet.uni.cloud.parquet.*
import wvlet.uni.cloud.parquet.ColumnVector.*
import wvlet.uni.cloud.parquet.format.CompressionCodec
import wvlet.uni.cloud.parquet.format.LogicalType
import wvlet.uni.cloud.plazma.MPC1
import wvlet.uni.cloud.plazma.MPC1Compression
import wvlet.uni.cloud.plazma.MPC1File
import wvlet.uni.cloud.plazma.MPC1WriteOptions
import wvlet.uni.cloud.storage.ObjectStore
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.cloud.storage.S3Config
import wvlet.uni.log.LogSupport
import wvlet.uni.msgpack.spi.Value
import wvlet.uni.msgpack.spi.Value.DoubleValue
import wvlet.uni.msgpack.spi.Value.LongValue
import wvlet.uni.msgpack.spi.Value.StringValue

import java.io.ByteArrayOutputStream
import java.io.File
import java.io.OutputStream
import java.lang.management.ManagementFactory
import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.CancellationException
import java.util.concurrent.ExecutionException
import java.util.concurrent.Executors

/** The options of `engine-bench formats` */
case class FormatBenchOption(
    @option(prefix = "--sf", description = "TPC-H scale factor of the source rows (default 1)")
    sf: Double = 1.0,
    @option(prefix = "--rows", description = "Rows of lineitem to use (default 1000000)")
    rows: Int = 1000000,
    @option(
      prefix = "--rows-per-file",
      description = "Comma-separated rows per file (default 10000,100000,1000000)"
    )
    rowsPerFile: String = "10000,100000,1000000",
    @option(
      prefix = "--data",
      description =
        "The rows: lineitem, unsorted, nested (a row per order with lists of its items), " +
          "nulls-<n> (n percent of the values), or wide-<n> (n columns) (default lineitem)"
    )
    data: String = "lineitem",
    @option(
      prefix = "--formats",
      description =
        "Comma-separated formats: mpc1-gzip, mpc1-none, parquet-gzip, parquet-snappy, " +
          "parquet-none, and a Parquet one with -<n>mb for row groups of n MB of encoded data, " +
          "such as parquet-snappy-16mb (default: those five and parquet-snappy-4mb)"
    )
    formats: String = FormatBench.defaultFormats.mkString(","),
    @option(
      prefix = "--ops",
      description =
        "Comma-separated names of operations, or words in them, such as 'read all,range': " +
          "time only these (default all)"
    )
    ops: String = "",
    @option(
      prefix = "--threads",
      description =
        "Comma-separated numbers of threads that the reads use (default 1). Writes use one"
    )
    threads: String = "1",
    @option(
      prefix = "--select",
      description = "Fraction of the rows in the range read on the sorted key (default 0.01)"
    )
    select: Double = 0.01,
    @option(prefix = "--runs", description = "Timed rounds (default 5)")
    runs: Int = 5,
    @option(prefix = "--warmup", description = "Untimed rounds before them (default 5)")
    warmup: Int = 5,
    @option(
      prefix = "--data-dir",
      description = "A folder with lineitem.parquet to read instead of generating the data"
    )
    dataDir: String = "",
    @option(
      prefix = "--s3-path",
      description =
        "Read the files from this folder, such as s3://bucket/bench, instead of the local disk"
    )
    s3Path: Option[String] = None,
    @option(prefix = "--s3-endpoint", description = "The endpoint of the S3 server of --s3-path")
    s3Endpoint: Option[String] = None,
    @option(
      prefix = "--out-dir",
      description = "Folder of the reports (default target/engine-bench)"
    )
    outDir: String = "target/engine-bench"
):
  import FormatBench.*

  def fileSizes: Seq[Int] = numbers(rowsPerFile, "rows")

  def threadCounts: Seq[Int] = numbers(threads, "threads").distinct

  private def numbers(values: String, what: String): Seq[Int] = EngineBenchMain
    .list(values)
    .map(s =>
      s.toIntOption
        .getOrElse(throw StatusCode.INVALID_ARGUMENT.newException(s"Not a number of ${what}: ${s}"))
    )

  /** The operations of `names` that `--ops` selects: a whole name selects only that one */
  private[bench] def selected(names: Seq[String]): Set[String] =
    val words = EngineBenchMain.list(ops)
    if words.isEmpty then
      names.toSet
    else
      words
        .flatMap { w =>
          if names.contains(w) then
            Seq(w)
          else
            names.filter(_.contains(w))
        }
        .toSet

  private[bench] def fileFormats: Seq[FileFormat] = EngineBenchMain.list(formats).map(formatOf)

  def validate(): Unit =
    def check(ok: Boolean, msg: String): Unit =
      if !ok then
        throw StatusCode.INVALID_ARGUMENT.newException(msg)
    check(rows >= 1 && fileSizes.nonEmpty && fileSizes.forall(_ >= 1), "Rows must be positive")
    check(runs >= 1 && warmup >= 0, "--runs must be at least 1, and --warmup at least 0")
    check(select > 0 && select <= 1, s"--select must be in (0, 1]: ${select}")
    check(fileFormats.nonEmpty, "--formats is empty")
    FormatBenchData.shapeOf(data)
    check(threadCounts.nonEmpty && threadCounts.forall(_ >= 1), "--threads must be positive")
    check(s3Path.forall(_.startsWith("s3://")), s"--s3-path must start with s3://: ${s3Path}")
    check(s3Endpoint.isEmpty || s3Path.nonEmpty, "--s3-endpoint needs --s3-path")

end FormatBenchOption

/**
  * Parquet against MPC1 through uni's readers and writers (`engine-bench formats`): the same rows
  * of TPC-H lineitem in both formats. MPC1 has no decimal or date type, so both formats store
  * decimals as doubles and dates as 64-bit days.
  *
  * Reads take files from the local disk (the OS page cache is warm) or an S3 server; writes go to a
  * stream that only counts bytes, on one thread. With several threads, a read's tasks are the row
  * groups of a Parquet file and the columns of an MPC1 file, which has no smaller parts. Before
  * anything is timed, every format's files must return the source's values; each timed read also
  * returns a checksum that must match.
  */
object FormatBench extends LogSupport:
  private[bench] enum FileFormat(val name: String):
    case Mpc1File(n: String, options: MPC1WriteOptions)         extends FileFormat(n)
    case ParquetFormat(n: String, options: ParquetWriteOptions) extends FileFormat(n)

  import FileFormat.*
  import FormatBenchData.*

  val defaultFormats: Seq[String] = Seq(
    "mpc1-gzip",
    "mpc1-none",
    "parquet-gzip",
    "parquet-snappy",
    "parquet-none",
    "parquet-snappy-4mb"
  )

  private val RowGroupSuffix = "(parquet-(?:gzip|snappy|none))-([1-9][0-9]{0,3})mb".r

  private[bench] def formatOf(name: String): FileFormat =
    // MPC1's writer has one thread
    val parquet = ParquetWriteOptions
      .default
      .withParallelism(1)
      .withRowGroupSize(DataFileWriter.MaxRowGroupBytes)
    def options(n: String): ParquetWriteOptions =
      n match
        case RowGroupSuffix(base, mb) =>
          options(base).withRowGroupSize(mb.toLong * 1024 * 1024)
        case "parquet-gzip" =>
          parquet.withCompression(CompressionCodec.GZIP)
        case "parquet-snappy" =>
          parquet.withCompression(CompressionCodec.SNAPPY)
        case "parquet-none" =>
          parquet.noCompression()
        case _ =>
          throw StatusCode
            .INVALID_ARGUMENT
            .newException(
              s"Unknown format ${name}: ${defaultFormats.mkString(
                  ", "
                )}, or a Parquet one with another number of MB"
            )
    name match
      case "mpc1-gzip" =>
        Mpc1File(name, MPC1WriteOptions.default.withCompression(MPC1Compression.GZIP))
      case "mpc1-none" =>
        Mpc1File(name, MPC1WriteOptions.default.noCompression())
      case _ =>
        ParquetFormat(name, options(name))

  end formatOf

  private val WriteRows     = "write from rows"
  private val ReadAll       = "read all"
  private val SelectColumns = Seq("l_extendedprice", "l_shipdate")

  /** The columns of the column reads, by what they stand for */
  private val columnReads: Seq[(String, Seq[String])] = Seq(
    "read sorted long (l_orderkey)"         -> Seq("l_orderkey"),
    "read random long (l_partkey)"          -> Seq("l_partkey"),
    "read double (l_extendedprice)"         -> Seq("l_extendedprice"),
    "read date (l_shipdate)"                -> Seq("l_shipdate"),
    "read string of 7 values (l_shipmode)"  -> Seq("l_shipmode"),
    "read mostly unique string (l_comment)" -> Seq("l_comment"),
    "read 4 columns"        -> Seq("l_quantity", "l_extendedprice", "l_discount", "l_shipdate"),
    "read lists of longs"   -> Seq("partkeys"),
    "read lists of structs" -> Seq("items")
  )

  private def readMpc1(f: MPC1File, source: ColumnVector): ColumnVector =
    source match
      case _: LongColumn =>
        f.readLongs(source.name)
      case _: DoubleColumn =>
        f.readDoubles(source.name)
      case _: BinaryColumn =>
        f.readStrings(source.name)
      case other =>
        throw BenchFailed(s"MPC1 has no typed reader for ${other.name}")

  // uni reads nested MPC1 columns only as MessagePack values
  private def sumMpc1(f: MPC1File, source: ColumnVector): Long =
    source match
      case _: ListColumn | _: StructColumn =>
        sum(f.readColumn(source.name))
      case _ =>
        sum(readMpc1(f, source))

  /** Fail unless a file of `format` holds exactly the rows of `source` */
  private[bench] def verify(format: FileFormat, file: Array[Byte], source: ColumnBatch): Unit =
    def requireSame(name: String, same: Boolean): Unit =
      if !same then
        throw BenchFailed(s"${format.name}: ${name} doesn't read back as the source's values")
    def requireRows(name: String, n: Int): Unit =
      if n != source.numRows then
        throw BenchFailed(s"${format.name}: ${name} has ${n} rows, not ${source.numRows}")
    format match
      case _: Mpc1File =>
        val f = MPC1.open(file)
        source
          .columns
          .foreach {
            case c @ (_: ListColumn | _: StructColumn) =>
              val read = f.readColumn(c.name)
              requireSame(
                c.name,
                (0 until c.size).forall(i => read.hasNext && read.next() == msgpackValue(c, i)) &&
                  !read.hasNext
              )
            case c =>
              val v = readMpc1(f, c)
              requireRows(c.name, v.size)
              requireSame(c.name, sameRows(v, c, 0))
          }
      case _: ParquetFormat =>
        var row = 0
        Parquet
          .open(file)
          .readBatches()
          .foreach { b =>
            source.columns.foreach(c => requireSame(c.name, sameRows(b.column(c.name), c, row)))
            row += b.numRows
          }
        requireRows("the file", row)

  end verify

  /** Counts the bytes written, so that a timed write has no disk in it */
  private class CountingStream extends OutputStream:
    var count: Long                                              = 0
    override def write(b: Int): Unit                             = count += 1
    override def write(b: Array[Byte], off: Int, len: Int): Unit = count += len

  // Rows leave out their nulls, as schemaless rows do. The first has them, so that a file also
  // names the columns that are null in all of its rows
  private def mpc1Rows(b: ColumnBatch): Array[Seq[(Value, Value)]] =
    val names = b.columns.map(c => StringValue(c.name): Value)
    Array.tabulate(b.numRows)(i =>
      b.columns
        .indices
        .collect {
          case c if i == 0 || !b.columns(c).isNull(i) =>
            names(c) -> msgpackValue(b.columns(c), i)
        }
    )

  private def parquetRows(b: ColumnBatch): Array[Map[String, Any]] =
    Array.tabulate(b.numRows)(i =>
      b.columns.filterNot(_.isNull(i)).map(c => c.name -> recordValue(c, i)).toMap
    )

  /** Writes rows built outside the timer, the only input MPC1's writer takes */
  private[bench] def writeRows(
      format: FileFormat,
      b: ColumnBatch,
      out: OutputStream,
      timer: Timer
  ): Unit =
    format match
      case Mpc1File(_, options) =>
        val rows = mpc1Rows(b)
        timer.time {
          val w = MPC1.newWriter(options)
          rows.foreach(w.add)
          w.writeTo(out)
        }
      case ParquetFormat(_, options) =>
        val rows   = parquetRows(b)
        val schema = schemaOf(b)
        timer.time {
          val w = Parquet.newRecordWriter(out, schema, options)
          try rows.foreach(w.write)
          finally w.close()
        }

  private def writeColumns(b: ColumnBatch, options: ParquetWriteOptions, out: OutputStream): Unit =
    val w = Parquet.newBatchWriter(out, schemaOf(b), options)
    try w.write(b)
    finally w.close()

  /** Adds up the wall time, CPU time, and allocated bytes of the timed parts of one run */
  private[bench] class Timer:
    private val mx = ManagementFactory.getThreadMXBean.asInstanceOf[com.sun.management.ThreadMXBean]

    var wall: Long      = 0
    var cpu: Long       = 0
    var allocated: Long = 0

    def time[A](body: => A): A =
      val t0 = System.nanoTime()
      val r  = countWork(body)
      wall += System.nanoTime() - t0
      r

    /** Adds what `body` uses on this thread, which may be a worker of the timed one */
    def countWork[A](body: => A): A =
      val a0 = mx.getCurrentThreadAllocatedBytes
      val c0 = mx.getCurrentThreadCpuTime
      val r  = body
      val c  = mx.getCurrentThreadCpuTime - c0
      val a  = mx.getCurrentThreadAllocatedBytes - a0
      synchronized {
        cpu += c
        allocated += a
      }
      r

  end Timer

  /** Runs the tasks of a read: on the calling thread, or on `threads` others that stay alive */
  private class Workers(val threads: Int) extends AutoCloseable:
    private val pool = Option.when(threads > 1)(Executors.newFixedThreadPool(threads))

    def map[A, B](items: Seq[A], timer: Timer)(f: A => B): Seq[B] =
      pool match
        case None =>
          items.map(f)
        case Some(p) =>
          val running = items.map(x => p.submit(() => timer.countWork(f(x))))
          try
            running.map(_.get())
          catch
            case e: ExecutionException =>
              // The other tasks must not read files that the caller is about to close
              running.foreach { r =>
                r.cancel(false)
                try
                  r.get()
                catch
                  case _: ExecutionException | _: CancellationException =>
              }
              throw e.getCause

    override def close(): Unit = pool.foreach(_.close())

  /** Where the files of a run are: a local folder, or one on an S3 server */
  private class Storage(o: FormatBenchOption, out: Path) extends AutoCloseable:
    private val local = Files.createTempDirectory(out, "formats-")
    private val s3    = o
      .s3Path
      .map { p =>
        val c     = S3Config.default
        val store = ObjectStore.s3(o.s3Endpoint.fold(c)(e => c.withEndpoint(e).withPathStyle(true)))
        store -> ObjectUri.parse(s"${p.stripSuffix("/")}/${local.getFileName}")
      }

    def put(name: String, bytes: Array[Byte]): StoredFile =
      s3 match
        case Some((store, folder)) =>
          val uri = folder.resolve(name)
          store.put(uri, bytes)
          StoredFile(bytes.length, () => ByteSource.ofObject(store, uri))
        case None =>
          val path = Files.write(local.resolve(name), bytes).toString
          StoredFile(bytes.length, () => ByteSource.ofFile(path))

    override def close(): Unit =
      try
        s3.foreach { (store, folder) =>
          try store.list(folder).foreach(f => store.delete(f.uri))
          finally store.close()
        }
      finally
        Option(local.toFile.listFiles()).foreach(_.foreach(_.delete()))
        Files.delete(local)

  end Storage

  private case class StoredFile(size: Long, open: () => ByteSource)

  /** One format's files of the source rows: `chunks(i)` is the source of `files(i)` */
  private case class Dataset(format: FileFormat, files: Seq[StoredFile], chunks: Seq[ColumnBatch])

  /** Something to time: `run` returns its checksum, or None when the format can't do it */
  private case class Op(
      name: String,
      expected: Option[Long],
      run: PartialFunction[Dataset, (Timer, Workers) => Long]
  ):
    def isRead: Boolean = expected.isDefined

  private def ops(source: ColumnBatch, select: Double): Seq[Op] =
    val keys   = source.column(Key).asInstanceOf[LongColumn].values.sorted
    val count  = math.max(1, (keys.length * select).toInt)
    val from   = (keys.length - count) / 2
    val lo     = keys(from)
    val hi     = keys(from + count - 1)
    val filter = ParquetFilter.col(Key) >= lo && ParquetFilter.col(Key) <= hi

    // Opens every file, runs the tasks that `tasks` splits a file into, and adds up their sums
    def eachTask[F <: AutoCloseable](d: Dataset, open: ByteSource => F)(
        tasks: F => Seq[() => Long]
    ): (Timer, Workers) => Long =
      (timer, workers) =>
        timer.time {
          val files = workers.map(d.files, timer)(f => open(f.open()))
          try workers.map(files.flatMap(tasks), timer)(_()).sum
          finally files.foreach(_.close())
        }
    def eachRowGroup(d: Dataset, options: ParquetReadOptions)(
        f: ColumnBatch => Long
    ): (Timer, Workers) => Long =
      eachTask(d, Parquet.open(_: ByteSource))(file =>
        file.selectRowGroups(options).map(g => () => f(file.readRowGroup(g, options)))
      )

    def read(name: String, columns: Seq[String]): Op =
      val cols = columns.map(source.column)
      Op(
        name,
        Some(cols.map(sum).sum),
        d =>
          d.format match
            case _: Mpc1File =>
              eachTask(d, MPC1.open(_: ByteSource))(f => cols.map(c => () => sumMpc1(f, c)))
            case _: ParquetFormat =>
              eachRowGroup(d, ParquetReadOptions.default.withColumns(columns*))(
                _.columns.map(sum).sum
              )
      )

    // Another way to split a Parquet file, which also helps when it is a single row group
    def readByColumn(name: String, columns: Seq[String]): Op = Op(
      name,
      Some(columns.map(c => sum(source.column(c))).sum),
      { case d @ Dataset(_: ParquetFormat, _, _) =>
        eachTask(d, Parquet.open(_: ByteSource))(file =>
          for
            g <- 0 until file.numRowGroups
            c <- columns
          yield () =>
            file.readRowGroup(g, ParquetReadOptions.default.withColumns(c)).columns.map(sum).sum
        )
      }
    )

    def ranges: Seq[Op] =
      val selected = SelectColumns.map(source.column)
      val inRange  = sumInRange(source.column(Key).asInstanceOf[LongColumn], selected, lo, hi)
      val withKey  = ParquetReadOptions.default.withColumns((Key +: SelectColumns)*)
      def matching(b: ColumnBatch): Long = sumInRange(
        b.column(Key).asInstanceOf[LongColumn],
        SelectColumns.map(b.column),
        lo,
        hi
      )
      Seq(
        Op(
          "range without statistics",
          Some(inRange),
          d =>
            d.format match
              case _: Mpc1File =>
                // The values need the keys, so the columns are one task
                eachTask(d, MPC1.open(_: ByteSource))(f =>
                  Seq(() => sumInRange(f.readLongs(Key), selected.map(c => readMpc1(f, c)), lo, hi))
                )
              case _: ParquetFormat =>
                eachRowGroup(d, withKey)(matching)
        ),
        Op(
          "range with skipped row groups",
          Some(inRange),
          { case d @ Dataset(_: ParquetFormat, _, _) =>
            eachRowGroup(d, withKey.withRowGroupFilter(filter))(matching)
          }
        ),
        Op(
          "range with a filter in the reader",
          Some(inRange),
          { case d @ Dataset(_: ParquetFormat, _, _) =>
            val options = ParquetReadOptions.default.withColumns(SelectColumns*).withFilter(filter)
            eachRowGroup(d, options)(b => SelectColumns.map(c => sum(b.column(c))).sum)
          }
        )
      )
    end ranges

    val width                            = source.columns.size
    def has(names: Seq[String]): Boolean = names.forall(source.columnNames.contains)
    val rangeReads                       = Option.when(has(SelectColumns))(ranges).toSeq.flatten

    Seq(
      Op(
        WriteRows,
        None,
        d =>
          (timer, _) =>
            val out = CountingStream()
            d.chunks.foreach(b => writeRows(d.format, b, out, timer))
            out.count
      ),
      Op(
        "write from columns",
        None,
        { case Dataset(ParquetFormat(_, options), _, chunks) =>
          (timer, _) =>
            val out = CountingStream()
            timer.time(chunks.foreach(b => writeColumns(b, options, out)))
            out.count
        }
      ),
      read(s"${ReadAll} ${width} columns", source.columnNames),
      readByColumn(s"${ReadAll} ${width} columns with a task per column", source.columnNames)
    ) ++ columnReads.filter((_, names) => has(names)).map(read(_, _)) ++ rangeReads

  end ops

  /**
    * Writes each chunk as a file, checking the values it returns. Rows take far more memory than
    * columns, so Parquet files are only written from them too if `fromRows`
    */
  private def prepare(
      format: FileFormat,
      chunks: Seq[ColumnBatch],
      storage: Storage,
      fromRows: Boolean
  ): Dataset =
    val files = chunks
      .zipWithIndex
      .map { (b, i) =>
        def checked(write: OutputStream => Unit): Array[Byte] =
          val out = ByteArrayOutputStream()
          write(out)
          val bytes = out.toByteArray
          verify(format, bytes, b)
          bytes
        val bytes =
          format match
            case _: Mpc1File =>
              checked(writeRows(format, b, _, Timer()))
            case ParquetFormat(_, options) =>
              if fromRows then
                checked(writeRows(format, b, _, Timer()))
              checked(writeColumns(b, options, _))
        storage.put(s"${format.name}-${i}", bytes)
      }
    Dataset(format, files, chunks)

  /** What a format's files hold: `bytes` per column and as `total` */
  private case class Stored(bytes: Map[String, Long], rowGroups: Int)

  private def stored(d: Dataset): Stored =
    // An MPC1 file has no parts, so it counts as one row group
    val files: Seq[(Int, Seq[(String, Long)])] = d
      .files
      .map { p =>
        d.format match
          case _: Mpc1File =>
            val f = MPC1.open(p.open())
            try (1, f.columns.map(c => c.name -> c.size))
            finally f.close()
          case _: ParquetFormat =>
            val f = Parquet.open(p.open())
            try (
              f.numRowGroups,
              f.rowGroups.flatMap(_.columns.map(c => c.path.head -> c.totalCompressedSize))
            )
            finally f.close()
      }
    Stored(
      files.flatMap(_._2).groupMapReduce(_._1)(_._2)(_ + _) + ("total" -> d.files.map(_.size).sum),
      files.map(_._1).sum
    )

  private def uniVersion: String = File(
    classOf[MPC1File].getProtectionDomain.getCodeSource.getLocation.toURI
  ).getName.stripSuffix(".jar")

  private case class Run(op: String, format: String, threads: Int, round: Int, timer: Timer)

  /** Run the benchmark; `environment` holds the command lines for the env file */
  def run(o: FormatBenchOption, environment: Seq[String]): Unit =
    val dataDir = Option(o.dataDir).filter(_.nonEmpty).getOrElse(EngineBench.prepareData(o.sf))
    // Only the made rows stay in memory
    val (source, loaded) =
      val rows = load(s"${dataDir}/lineitem.parquet", o.rows)
      (shapeOf(o.data)(rows), rows.numRows)
    if loaded < o.rows then
      warn(s"lineitem has only ${loaded} rows, fewer than --rows ${o.rows}")
    val out = File(o.outDir)
    out.mkdirs()
    val summary = Seq.newBuilder[String]
    val runs    = Seq.newBuilder[String]
    val sizes   = Seq.newBuilder[String]
    summary +=
      "rows_per_file\top\tformat\tthreads\truns\tmin_ms\tq1_ms\tmedian_ms\tq3_ms\tmax_ms\tcpu_median_ms\talloc_median_mb"
    runs += "rows_per_file\top\tformat\tthreads\tround\twall_ms\tcpu_ms\talloc_mb"
    sizes += "rows_per_file\tcolumn\tformat\tfiles\trow_groups\tbytes"

    def write(suffix: String, lines: Seq[String]): Unit =
      val f = File(out, s"formats${suffix}")
      Files.writeString(f.toPath, lines.mkString("", "\n", "\n"))
      info(s"Wrote ${f}")
    write(
      ".env.txt",
      environment ++ EngineBench.machineLines ++
        Seq(
          s"versions: ${uniVersion}, wvlet ${BuildInfo.version}",
          s"data: ${o.data}, ${source.numRows} rows of ${source
              .columns
              .size} columns from ${loaded} rows of ${dataDir}/lineitem.parquet; " +
            "decimals as doubles, dates as 64-bit days",
          s"rounds: ${o.warmup} untimed, ${o.runs} timed; range of ${o
              .select} of the rows; reads on ${o
              .threadCounts
              .mkString(", ")} threads, writes on one",
          s"files: ${o
              .s3Path
              .fold("local disk")(p => s"${p} at ${o.s3Endpoint.getOrElse("AWS")}")}",
          s"parquet: ${o
              .fileFormats
              .collect { case p: ParquetFormat =>
                s"${p.name}: ${p.options}"
              }
              .mkString("; ")}"
        )
    )

    val allOps   = ops(source, o.select)
    val selected = o.selected(allOps.map(_.name))
    val timedOps = allOps.filter(op => selected.contains(op.name))
    if !timedOps.exists(op => o.fileFormats.exists(f => op.run.isDefinedAt(Dataset(f, Nil, Nil))))
    then
      throw StatusCode
        .INVALID_ARGUMENT
        .newException(
          s"--ops ${o.ops} selects no operation of these formats: ${allOps
              .map(_.name)
              .mkString(", ")}"
        )

    // A size over the number of rows would time the same single file again
    o.fileSizes
      .map(math.min(_, source.numRows))
      .distinct
      .foreach { perFile =>
        val storage = Storage(o, out.toPath)
        val workers = o.threadCounts.map(Workers(_))
        try
          val chunks = (0 until source.numRows by perFile).map(i =>
            slice(source, i, math.min(i + perFile, source.numRows))
          )
          val fromRows = timedOps.exists(_.name == WriteRows)
          val datasets = o.fileFormats.map(prepare(_, chunks, storage, fromRows))
          info(s"${perFile} rows per file: every format returns the source's values")
          val inFiles = datasets.map(d => d.format.name -> stored(d)).toMap
          (source.columnNames :+ "total").foreach { c =>
            datasets.foreach { d =>
              val n = d.format.name
              val f = inFiles(n)
              sizes += s"${perFile}\t${c}\t${n}\t${d.files.size}\t${f.rowGroups}\t${f.bytes(c)}"
            }
          }
          val timed   = time(timedOps, datasets, workers, o)
          val names   = datasets.map(_.format.name)
          val opRuns  = timed.map(r => (r.op, r.threads)).distinct
          val medians = scala.collection.mutable.Map.empty[(String, Int, String), Double]
          for
            (op, threads) <- opRuns
            name          <- names
            rs = timed.filter(r => r.op == op && r.threads == threads && r.format == name)
            if rs.nonEmpty
          do
            def ms(q: Double, f: Timer => Long): Double = BenchJvms.quantile(
              rs.map(r => f(r.timer) / 1e6).sorted,
              q
            )
            medians((op, threads, name)) = ms(0.5, _.wall)
            val wall = Seq(0.0, 0.25, 0.5, 0.75, 1.0).map(q => f"${ms(q, _.wall)}%.3f")
            summary +=
              s"${perFile}\t${op}\t${name}\t${threads}\t${rs.size}\t${wall.mkString("\t")}" +
                f"\t${ms(0.5, _.cpu)}%.3f\t${ms(0.5, _.allocated)}%.1f"
            rs.foreach(r =>
              runs +=
                f"${perFile}\t${op}\t${name}\t${threads}\t${r.round}\t${r.timer.wall / 1e6}%.3f\t${r
                    .timer
                    .cpu / 1e6}%.3f\t${r.timer.allocated / 1e6}%.1f"
            )
          end for
          def row(cells: Seq[String]): String = cells.mkString("| ", " | ", " |")
          val table                           =
            Seq(row("" +: names), row(names.map(_ => "---:").prepended("---"))) ++
              Seq(
                row("size (MB)" +: names.map(n => f"${inFiles(n).bytes("total") / 1e6}%.1f")),
                row("row groups" +: names.map(n => inFiles(n).rowGroups.toString))
              ) ++
              opRuns.map((op, threads) =>
                val on =
                  if threads == 1 then
                    ""
                  else
                    s", ${threads} threads"
                row(
                  s"${op}${on} (ms)" +:
                    names.map(n =>
                      medians.get((op, threads, n)).map(m => f"${m}%.1f").getOrElse("-")
                    )
                )
              )
          info(
            s"${o.data}, ${source.numRows} rows, ${perFile} per file, medians of ${o
                .runs} rounds:\n${table.mkString("\n")}"
          )
        finally
          workers.foreach(_.close())
          storage.close()
        end try
        // After each size, so that a failure at a later one keeps these
        write(".tsv", summary.result())
        write(".runs.tsv", runs.result())
        write(".sizes.tsv", sizes.result())
      }

  end run

  private def time(
      ops: Seq[Op],
      datasets: Seq[Dataset],
      workers: Seq[Workers],
      o: FormatBenchOption
  ): Seq[Run] =
    val result  = Seq.newBuilder[Run]
    val caller  = Workers(1)
    val targets = ops.flatMap { op =>
      if op.isRead then
        workers.map(op -> _)
      else
        Seq(op -> caller)
    }
    (1 to o.warmup + o.runs).foreach { r =>
      targets.foreach { (op, w) =>
        // The formats take turns going first
        val (tail, head) = datasets.splitAt(r % datasets.size)
        (head ++ tail)
          .filter(op.run.isDefinedAt)
          .foreach { d =>
            val timer = Timer()
            val got   = op.run(d)(timer, w)
            if op.expected.exists(_ != got) || (op.expected.isEmpty && got <= 0) then
              throw BenchFailed(s"${d.format.name}: ${op.name} returned a wrong checksum")
            if r > o.warmup then
              result += Run(op.name, d.format.name, w.threads, r - o.warmup, timer)
          }
      }
    }
    result.result()

  end time

end FormatBench
