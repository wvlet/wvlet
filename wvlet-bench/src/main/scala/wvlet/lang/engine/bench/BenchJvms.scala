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
package wvlet.lang.engine
package bench

import wvlet.uni.log.LogSupport

import java.io.File
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files
import java.nio.file.Paths
import java.util.Base64
import scala.jdk.CollectionConverters.*

/**
  * Runs a command's measurements in fresh JVMs, one after another, and merges their reports. Each
  * JVM runs `engine-bench` with the same command line, the same class path, and the JVM flags of
  * this one (plus `--heap` and `--jvm-opt`). With one JVM, it writes the reports to `--out-dir`;
  * with N, each writes to `<out>/jvm<i>/`, and this JVM writes the merged reports to `<out>/`:
  *   - `<label>-sf<sf>.tsv` (and `-ab.tsv`, `-cluster.tsv`): per query, the median across JVMs of
  *     each number; row counts and every text column (the contents check) must agree across JVMs
  *   - `.spread.tsv`: per query and for the suite total, the min, quartiles, median, and max across
  *     JVMs of each JVM's median (or fastest, in an A/B) time
  *   - `.runs.tsv`, `.passes.tsv`: every JVM's, with a `jvm` column first; `.env.txt`: the command
  *     line and the first JVM's environment
  */
object BenchJvms extends LogSupport:
  /** The command line as typed, for the JVMs' env files */
  val CommandProperty = "wvlet.engine.bench.command"

  /** Set in a started JVM: `<i>/<n>` */
  val JvmProperty = "wvlet.engine.bench.jvm"

  /** Set in a started JVM: the folder of its reports */
  val OutDirProperty = "wvlet.engine.bench.outDir"

  /** The reports a suite writes, to merge across JVMs */
  case class Reports(outDir: String, label: String, sf: Double):
    def file(dir: String, suffix: String): File = File(
      dir,
      s"${label}-sf${BenchmarkQueries.sfLabel(sf)}${suffix}"
    )

  /** In a started JVM, which one: `<i>/<n>` */
  def jvmLabel: Option[String] = sys.props.get(JvmProperty)

  /** In a started JVM of several, the folder of its reports */
  def childOutDir: Option[String] = sys.props.get(OutDirProperty)

  /** The command line a started JVM was given, or None outside one */
  def decodeCommand(value: String): Seq[String] =
    String(Base64.getDecoder.decode(value), UTF_8).split("\n", -1).toSeq

  private def encodeCommand(args: Seq[String]): String = Base64
    .getEncoder
    .encodeToString(args.mkString("\n").getBytes(UTF_8))

  /**
    * Run `body` in this JVM when it is a started one or `--in-process` is given; otherwise start
    * `--jvms` JVMs that run the same command, and merge their `reports`
    */
  def runOrLaunch(jvm: JvmOption, reports: Option[Reports])(body: => Unit): Unit =
    require(jvm.jvms >= 1, s"--jvms must be at least 1, but got ${jvm.jvms}")
    if jvmLabel.isDefined then
      body
    else if jvm.inProcess then
      require(
        jvm.jvms == 1 && jvm.heap.isEmpty && jvm.jvmOpts.isEmpty,
        "--in-process runs in this JVM: leave out --jvms, --heap, and --jvm-opt"
      )
      body
    else
      launch(jvm, reports)

  /** The java command of a started JVM, before its arguments */
  def javaCommand(jvm: JvmOption): Seq[String] =
    val javaBin = Paths.get(sys.props("java.home"), "bin", "java").toString
    val flags   = java
      .lang
      .management
      .ManagementFactory
      .getRuntimeMXBean
      .getInputArguments
      .asScala
      .toSeq
      .filterNot(f =>
        f.startsWith("-Dwvlet.engine.bench.") || f.startsWith("-agentlib:jdwp") ||
          (jvm.heap.nonEmpty && f.startsWith("-Xmx"))
      )
    val classPath = sys.props("java.class.path")
    val location  = File(
      classOf[EngineBenchMain].getProtectionDomain.getCodeSource.getLocation.toURI
    )
    val onPath = classPath
      .split(File.pathSeparator)
      .exists(p => File(p).getAbsoluteFile == location.getAbsoluteFile)
    if !onPath then
      throw IllegalArgumentException(
        "This JVM's class path does not hold engine-bench, so it can't start JVMs: use the " +
          "packed command (./sbt bench/pack) or --in-process"
      )
    Seq(javaBin) ++ flags ++ Option(jvm.heap).filter(_.nonEmpty).map(h => s"-Xmx${h}") ++
      jvm.jvmOpts ++ Seq("-cp", classPath)

  private def launch(jvm: JvmOption, reports: Option[Reports]): Unit =
    val n       = jvm.jvms
    val command = EngineBenchMain.commandLine
    val java    = javaCommand(jvm)
    val failed  = Seq.newBuilder[String]
    val dirs    = (1 to n).map(i => reports.map(r => s"${r.outDir}/jvm${i}"))
    if n > 1 then
      dirs.flatten.foreach(d => deleteRecursively(File(d)))
      // Not the reports of an earlier run beside those of this one
      reports.foreach(r =>
        (MergedReports ++ JoinedReports :+ ".spread.tsv" :+ ".env.txt").foreach(s =>
          Files.deleteIfExists(r.file(r.outDir, s).toPath)
        )
      )
    (0 until n).foreach { i =>
      val props =
        Seq(s"-D${CommandProperty}=${encodeCommand(command)}", s"-D${JvmProperty}=${i + 1}/${n}") ++
          dirs(i).filter(_ => n > 1).map(d => s"-D${OutDirProperty}=${d}")
      val cmd =
        java ++ props ++ Seq(classOf[EngineBenchMain].getName) ++ EngineBenchMain.expandedLine
      info(
        s"JVM ${i + 1}/${n}: ${cmd
            .map(a =>
              if a == sys.props("java.class.path") then
                "<class path>"
              else
                a
            )
            .mkString(" ")}"
      )
      val code = ProcessBuilder(cmd*).inheritIO().start().waitFor()
      if code != 0 then
        failed += s"JVM ${i + 1}/${n} exited with code ${code}"
    }
    if n > 1 then
      try
        reports.foreach(r => merge(r, dirs.flatten))
      catch
        case e: BenchFailed =>
          failed += e.getMessage
    failed.result() match
      case Seq() =>
        ()
      case fs =>
        throw BenchFailed(fs.mkString("; "))

  end launch

  private def deleteRecursively(f: File): Unit =
    Option(f.listFiles()).foreach(_.foreach(deleteRecursively))
    f.delete()

  /**
    * Each table's rows keyed by their first column (the query) and its occurrence, so a query one
    * JVM left out doesn't shift the others
    */
  private def keyed(t: Table): Seq[((String, Int), Seq[String])] =
    val seen = scala.collection.mutable.Map.empty[String, Int].withDefaultValue(0)
    t.rows
      .map { row =>
        val q = row.headOption.getOrElse("")
        seen(q) += 1
        ((q, seen(q)), row)
      }

  /** The keys present in every table, in the first table's order, with each table's row */
  private def aligned(tables: Seq[Table]): (Seq[Seq[Seq[String]]], Seq[String]) =
    val maps    = tables.map(t => keyed(t).toMap)
    val keys    = keyed(tables.head).map(_._1)
    val all     = tables.flatMap(keyed(_).map(_._1)).distinct
    val missing = all.filterNot(k => maps.forall(_.contains(k))).map(_._1)
    (keys.filter(k => maps.forall(_.contains(k))).map(k => maps.map(_(k))), missing.distinct)

  // The reports of queries, merged row by row, and those of single runs, one after the other
  private val MergedReports = Seq(".tsv", "-ab.tsv", "-cluster.tsv")
  private val JoinedReports = Seq(".runs.tsv", "-ab.runs.tsv", ".passes.tsv")

  // Not `page_rows` and `result_rows` of a cluster: a retry sends rows again
  private val RowCounts = Set("rows", "duckdb_rows", "engine_rows")

  /** Merge the reports the JVMs wrote to `dirs` into `r.outDir` */
  def merge(r: Reports, dirs: Seq[String]): Unit =
    Files.createDirectories(Paths.get(r.outDir))
    val mismatches = Seq.newBuilder[String]
    MergedReports.foreach { suffix =>
      val files = dirs.map(r.file(_, suffix))
      if files.exists(_.exists()) then
        files
          .filterNot(_.exists())
          .foreach(f => mismatches += s"no ${f.getPath}, so there is no merged report")
      if files.nonEmpty && files.forall(_.exists()) then
        val tables = files.map(readTsv)
        val merged = mergeTables(tables)
        mismatches ++= merged.mismatches.map(m => s"${r.file(r.outDir, suffix).getName}: ${m}")
        writeTsv(r.file(r.outDir, suffix), merged.header, merged.rows)
        info(s"Wrote ${r.file(r.outDir, suffix).getPath}")
        val spreadColumns = merged
          .header
          .filter(c => c.endsWith("_median_ms") || c.endsWith("_min_ms"))
        if suffix != "-cluster.tsv" && spreadColumns.nonEmpty then
          val spread = spreadOf(tables, spreadColumns)
          writeTsv(r.file(r.outDir, ".spread.tsv"), SpreadHeader, spread)
          info(
            (
              s"Spread across ${tables.size} JVMs (ms)" +: SpreadHeader.mkString("\t") +:
                spread.map(_.mkString("\t"))
            ).mkString("\n")
          )
    }
    JoinedReports.foreach { suffix =>
      val files = dirs.map(r.file(_, suffix)).zipWithIndex.filter(_._1.exists())
      if files.nonEmpty then
        val tables = files.map((f, i) => (readTsv(f), i + 1))
        val header = "jvm" +: tables.head._1.header
        writeTsv(
          r.file(r.outDir, suffix),
          header,
          tables.flatMap((t, i) => t.rows.map(i.toString +: _))
        )
    }
    dirs
      .headOption
      .map(r.file(_, ".env.txt"))
      .filter(_.exists())
      .foreach { env =>
        val lines =
          Seq(s"jvms: ${dirs.size} (each JVM's reports and env file are in jvm<i>/)") ++
            Files.readAllLines(env.toPath).asScala
        Files.writeString(r.file(r.outDir, ".env.txt").toPath, lines.mkString("", "\n", "\n"))
      }
    mismatches.result() match
      case Seq() =>
        ()
      case ms =>
        throw BenchFailed(s"The JVMs' results differ:\n  ${ms.mkString("\n  ")}")

  end merge

  case class Table(header: Seq[String], rows: Seq[Seq[String]])

  case class Merged(header: Seq[String], rows: Seq[Seq[String]], mismatches: Seq[String])

  def readTsv(f: File): Table =
    val lines = Files.readAllLines(f.toPath).asScala.toSeq.filter(_.nonEmpty)
    Table(lines.head.split("\t", -1).toSeq, lines.tail.map(_.split("\t", -1).toSeq))

  private def writeTsv(f: File, header: Seq[String], rows: Seq[Seq[String]]): Unit = Files
    .writeString(f.toPath, (header +: rows).map(_.mkString("\t")).mkString("", "\n", "\n"))

  private def number(s: String): Option[Double] = s.toDoubleOption

  /**
    * The JVMs' tables merged row by row: numbers by their median, except [[RowCounts]], which must
    * agree, as must every other column. A ratio of two merged times is recomputed
    */
  def mergeTables(tables: Seq[Table]): Merged =
    val header     = tables.head.header
    val mismatches = Seq.newBuilder[String]
    require(tables.forall(_.header == header), "the JVMs' reports have different columns")
    val (matched, missing) = aligned(tables)
    if missing.nonEmpty then
      mismatches += s"not in every JVM's report: ${missing.mkString(", ")}"
    val rows = matched.map { cells =>
      val key = cells.head.headOption.getOrElse("")
      val row = header
        .indices
        .map { c =>
          val values = cells.map(_.lift(c).getOrElse(""))
          val nums   = values.map(number)
          if RowCounts(header(c)) || !nums.forall(_.isDefined) || values.forall(_.isEmpty) then
            if values.distinct.size == 1 then
              values.head
            else
              mismatches += s"${key} ${header(c)}: ${values.mkString(", ")}"
              values.mkString("|")
          else
            val m = EngineBench.median(nums.flatten.sorted)
            if values.head.contains('.') then
              s"%.${values.head.length - values.head.indexOf('.') - 1}f".format(m)
            else
              f"${m}%.0f"
        }
      recomputeRatio(header, row)
    }
    Merged(header, rows, mismatches.result())

  end mergeTables

  private def recomputeRatio(header: Seq[String], row: IndexedSeq[String]): Seq[String] =
    def col(name: String): Option[Int] = Option(header.indexOf(name)).filter(_ >= 0)
    val pair                           =
      (col("engine_median_ms"), col("duckdb_median_ms")) match
        case (Some(a), Some(b)) =>
          Some((a, b, "%.2f"))
        case _ =>
          (col("on_min_ms"), col("off_min_ms")) match
            case (Some(a), Some(b)) =>
              Some((a, b, "%.3f"))
            case _ =>
              None
    (pair, col("ratio")) match
      case (Some((a, b, fmt)), Some(r)) =>
        (number(row(a)), number(row(b))) match
          case (Some(x), Some(y)) =>
            row.updated(r, fmt.format(x / math.max(y, 0.001)))
          case _ =>
            row
      case _ =>
        row

  val SpreadHeader: Seq[String] = Seq("query", "metric", "jvms", "min", "q1", "median", "q3", "max")

  /** A quantile of sorted values, interpolated between the closest two */
  def quantile(sorted: Seq[Double], q: Double): Double =
    if sorted.isEmpty then
      0.0
    else
      val pos  = q * (sorted.size - 1)
      val low  = pos.floor.toInt
      val high = math.min(low + 1, sorted.size - 1)
      sorted(low) + (sorted(high) - sorted(low)) * (pos - low)

  /**
    * Per query and for the total, the spread across JVMs of the given time columns. Queries with an
    * error in any JVM are left out of the total
    */
  def spreadOf(tables: Seq[Table], columns: Seq[String]): Seq[Seq[String]] =
    val header                        = tables.head.header
    val errorCol                      = Option(header.indexOf("error")).filter(_ >= 0)
    def ok(row: Seq[String]): Boolean = errorCol.forall(c => row.lift(c).forall(_.isEmpty))
    val good                          = aligned(tables)._1.filter(_.forall(ok))
    def stats(name: String, metric: String, xs: Seq[Double]): Seq[String] =
      val s = xs.sorted
      Seq(name, metric, s.size.toString) ++
        Seq(0.0, 0.25, 0.5, 0.75, 1.0).map(q => f"${quantile(s, q)}%.1f")
    columns.flatMap { c =>
      val idx = header.indexOf(c)
      good.map(cells => stats(cells.head.head, c, cells.flatMap(r => number(r(idx))))) :+
        stats("total", c, tables.indices.map(j => good.flatMap(cells => number(cells(j)(idx))).sum))
    }

end BenchJvms
