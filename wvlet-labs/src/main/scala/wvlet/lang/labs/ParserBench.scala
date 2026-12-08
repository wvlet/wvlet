package wvlet.lang.labs

import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.SourceFile
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.parser.ParserPhase
import wvlet.uni.cli.launcher.*
import wvlet.uni.control.Control
import wvlet.uni.log.LogLevel
import wvlet.uni.log.Logger

import java.lang.management.ManagementFactory
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.Paths
import java.time.LocalDateTime
import java.time.format.DateTimeFormatter
import java.util.concurrent.BrokenBarrierException
import java.util.concurrent.CyclicBarrier
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.atomic.AtomicReference
import scala.collection.mutable.ArrayBuffer
import scala.jdk.CollectionConverters.*
import scala.util.Using

/**
  * A query text to parse, with a stable name for per-query reports
  */
case class BenchQuery(name: String, text: String):
  val bytes: Int = text.getBytes(StandardCharsets.UTF_8).length
  // A fixed file name keeps ULID generation (fromSqlString) out of the timed parse
  def unit(ext: String): CompilationUnit = CompilationUnit(
    SourceFile.fromString(s"${name}${ext}", text)
  )

/**
  * A parser under measurement. `parse` throws on a syntax error. `forThread` returns an instance
  * that one thread may use alone, for parsers that keep state between calls.
  */
trait BenchParser:
  def name: String
  def parse(q: BenchQuery): Unit
  def forThread(): BenchParser = this

object WvletSqlParser extends BenchParser:
  val name                       = "wvlet-sql"
  def parse(q: BenchQuery): Unit = ParserPhase.parseOnly(q.unit(".sql"))

object WvletWvParser extends BenchParser:
  val name                       = "wvlet-wv"
  def parse(q: BenchQuery): Unit = ParserPhase.parseOnly(q.unit(".wv"))

object TrinoAntlrParser extends BenchParser:
  val name = "trino"
  // Trino's SqlParser builds a new lexer and parser per call and shares only the ANTLR DFA cache,
  // so one instance serves all threads
  private val parser             = io.trino.sql.parser.SqlParser()
  def parse(q: BenchQuery): Unit = parser.createStatement(q.text)

/**
  * Wvlet's front end through the Typer (the compiler's analysis phases), without a table catalog.
  * Each thread gets its own Compiler, which keeps the standard library loaded between queries.
  */
class WvletTypedParser(isSql: Boolean, emptyDir: String) extends BenchParser:
  val name =
    if isSql then
      "wvlet-sql+type"
    else
      "wvlet-wv+type"

  private lazy val compiler = Compiler(
    CompilerOptions(
      sourceFolders = List(emptyDir),
      workEnv = WorkEnv(emptyDir, logLevel = LogLevel.ERROR)
    ),
    phases = List(Compiler.analysisPhases)
  )

  def parse(q: BenchQuery): Unit =
    val unit =
      if isSql then
        q.unit(".sql")
      else
        q.unit(".wv")
    try
      val result = compiler.compileSingleUnit(unit)
      if result.hasFailures then
        throw result.failureException
    finally
      compiler.releaseUnit(unit)

  override def forThread(): BenchParser = WvletTypedParser(isSql, emptyDir)

end WvletTypedParser

/**
  * A set of queries in one language, and the parsers compared on them. Throughput is compared only
  * on the queries every parse-only parser accepts.
  */
case class Suite(
    name: String,
    queries: IndexedSeq[BenchQuery],
    parsers: Seq[BenchParser],
    typed: Option[BenchParser]
)

/**
  * Single-thread samples: every parse's nanoseconds over all rounds, and each query's median
  */
case class SingleResult(samplesNanos: Array[Long], rounds: Int, perQueryMedianNanos: Array[Long]):
  def totalNanos: Long              = samplesNanos.sum
  def percentile(p: Double): Double =
    val sorted = samplesNanos.sorted
    sorted(math.min(sorted.length - 1, (p * sorted.length).toInt)).toDouble

  def queriesPerSec: Double = samplesNanos.length / (totalNanos / 1e9)
  // bytes per microsecond is MB/s
  def run(roundBytes: Long): Run = Run(queriesPerSec, roundBytes * rounds / (totalNanos / 1e3))

/**
  * Throughput of one measurement
  */
case class Run(queriesPerSec: Double, mbPerSec: Double)

object ParserBench:
  def main(args: Array[String]): Unit =
    // Keep compiler warnings (e.g., unknown tables in parse+type) out of the report
    Logger.setDefaultLogLevel(LogLevel.ERROR)
    ParserBench.commandLine = args
      .map(a =>
        if a.exists(_.isWhitespace) then
          s"'${a}'"
        else
          a
      )
      .mkString(" ")
    Launcher.of[ParserBench].execute(args)

  private var commandLine: String = ""

/**
  * Compare Wvlet's hand-written parsers with Trino's ANTLR4 parser on the same query text (paper
  * experiment X15). Run with `./sbt "labs/runMain wvlet.lang.labs.ParserBench bench"`.
  */
class ParserBench():

  @command(isDefault = true, description = "Show usage")
  def help(): Unit = println("Use the 'bench' subcommand")

  @command(description = "Measure parser coverage, throughput, and latency")
  def bench(
      @option(prefix = "--repo", description = "wvlet repository root (default: found from cwd)")
      repoDir: String = "",
      @option(prefix = "--suites", description = "comma-separated: tpch,tpcds (default: both)")
      suites: String = "tpch,tpcds",
      @option(prefix = "--query-log", description = "local Parquet file of queries to add")
      queryLog: String = "",
      @option(prefix = "--sql-column", description = "query text column in --query-log")
      sqlColumn: String = "sql",
      @option(prefix = "--where", description = "SQL filter for --query-log rows")
      where: String = "",
      @option(prefix = "--limit", description = "max --query-log rows (0: all)")
      limit: Int = 0,
      @option(prefix = "--warmup", description = "warm-up seconds per parser and thread count")
      warmupSec: Int = 10,
      @option(prefix = "--measure", description = "measured seconds per parser and thread count")
      measureSec: Int = 10,
      @option(prefix = "-t,--threads", description = "comma-separated thread counts")
      threads: String = "",
      @option(prefix = "--skip-type", description = "skip the parse+type measurement")
      skipType: Boolean = false,
      @option(
        prefix = "--parsers",
        description = "comma-separated parser names to run (default: all)"
      )
      parsers: String = ""
  ): Unit =
    val repoRoot = findRepoRoot(repoDir)
    val spec     = repoRoot.resolve("spec")
    val outDir   = repoRoot.resolve("target/parser-bench")
    Files.createDirectories(outDir)
    val emptyDir     = Files.createDirectories(outDir.resolve("empty-src")).toString
    val threadCounts =
      if threads.isEmpty then
        Seq(1, Runtime.getRuntime.availableProcessors()).distinct
      else
        threads.split(",").map(_.trim.toInt).toSeq
    val warmupNanos  = TimeUnit.SECONDS.toNanos(warmupSec)
    val measureNanos = TimeUnit.SECONDS.toNanos(measureSec)

    val parserNames = parsers.split(",").map(_.trim).filter(_.nonEmpty).toSet
    def pick(ps: Seq[BenchParser]): Seq[BenchParser] = ps.filter(p =>
      parserNames.isEmpty || parserNames(p.name)
    )

    def typed(isSql: Boolean) =
      if skipType then
        None
      else
        pick(Seq(WvletTypedParser(isSql, emptyDir))).headOption

    val selected  = suites.split(",").map(_.trim).filter(_.nonEmpty).toSet
    val suiteList = ArrayBuffer.empty[Suite]
    if selected("tpch") then
      suiteList +=
        Suite(
          "tpch-sql",
          readQueries(spec.resolve("sql/tpc-h"), ".sql"),
          pick(Seq(WvletSqlParser, TrinoAntlrParser)),
          typed(true)
        )
      suiteList +=
        Suite(
          "tpch-wv",
          readQueries(spec.resolve("tpch"), ".wv"),
          pick(Seq(WvletWvParser)),
          typed(false)
        )
    if selected("tpcds") then
      suiteList +=
        Suite(
          "tpcds-sql",
          readQueries(spec.resolve("sql/tpc-ds"), ".sql"),
          pick(Seq(WvletSqlParser, TrinoAntlrParser)),
          typed(true)
        )
      suiteList +=
        Suite(
          "tpcds-wv",
          readQueries(spec.resolve("tpcds"), ".wv"),
          pick(Seq(WvletWvParser)),
          typed(false)
        )
    if queryLog.nonEmpty then
      suiteList +=
        Suite(
          "query-log",
          readQueryLog(queryLog, sqlColumn, where, limit),
          pick(Seq(WvletSqlParser, TrinoAntlrParser)),
          typed(true)
        )

    val stamp  = LocalDateTime.now().format(DateTimeFormatter.ofPattern("yyyyMMdd-HHmmss"))
    val report = StringBuilder()
    val csv    = StringBuilder("suite,query,bytes,parser,median_ns\n")
    def emit(s: String): Unit =
      println(s)
      report.append(s).append("\n")

    emit(environment(repoRoot, threadCounts, warmupSec, measureSec))

    val coverageRows = ArrayBuffer.empty[String]
    val speedRows    = ArrayBuffer.empty[String]
    for suite <- suiteList do
      val n = suite.queries.size
      // Coverage: one parse of every query per parser
      val accepted = (suite.parsers ++ suite.typed)
        .map { p =>
          val (ok, failures) = coverage(p, suite.queries)
          coverageRows +=
            f"| ${suite.name} | ${p.name} | ${ok.count(identity)}%d / ${n}%d | ${100.0 *
                ok.count(identity) / n}%.1f%% |"
          if failures.nonEmpty then
            val f = outDir.resolve(s"${stamp}-failures-${suite.name}-${p.name}.txt")
            Files.writeString(f, failures.map((q, e) => s"## ${q}\n${e}\n").mkString("\n"))
          p.name -> ok
        }
        .toMap
      val commonIdx = suite
        .queries
        .indices
        .filter(i => suite.parsers.forall(p => accepted(p.name)(i)))
      val common      = commonIdx.map(suite.queries)
      val commonBytes = common.map(_.bytes.toLong).sum
      emit(
        f"\n### ${suite.name}: ${common.size}%d of ${n}%d queries accepted by ${suite
            .parsers
            .map(_.name)
            .mkString(", ")} (${commonBytes / 1024.0}%.1f KiB)\n"
      )

      val baseline = collection.mutable.Map.empty[Int, Double]
      def measure(p: BenchParser, qs: IndexedSeq[BenchQuery], label: String): Unit =
        if qs.nonEmpty then
          val bytes = qs.map(_.bytes.toLong).sum
          for t <- threadCounts do
            val (run, lat) =
              if t == 1 then
                val r = singleThread(p, qs, warmupNanos, measureNanos)
                qs.indices
                  .foreach(i =>
                    csv.append(
                      s"${suite.name},${qs(i).name},${qs(i).bytes},${p.name},${r
                          .perQueryMedianNanos(i)}\n"
                    )
                  )
                (r.run(bytes), Some((r.percentile(0.5), r.percentile(0.99))))
              else
                (parallel(p, qs, t, warmupNanos, measureNanos), None)
            if p == TrinoAntlrParser then
              baseline(t) = run.queriesPerSec
            val vsTrino = baseline
              .get(t)
              .filter(_ => p != TrinoAntlrParser && label == "parse")
              .map(b => f"${run.queriesPerSec / b}%.1fx")
              .getOrElse("")
            val latStr = lat
              .map((p50, p99) => f"${p50 / 1e3}%.1f | ${p99 / 1e3}%.1f")
              .getOrElse(" | ")
            val row =
              f"| ${suite.name} | ${p.name} | ${label} | ${qs.size}%d | ${t}%d | ${run
                  .queriesPerSec}%,.0f | ${run.mbPerSec}%.2f | ${latStr} | ${vsTrino} |"
            speedRows += row
            emit(row)

      // Trino first, so Wvlet rows can show the ratio
      for p <- suite
          .parsers
          .sortBy(p =>
            if p == TrinoAntlrParser then
              0
            else
              1
          )
      do
        measure(p, common, "parse")
      suite
        .typed
        .foreach { tp =>
          val ok = accepted(tp.name)
          measure(tp, commonIdx.filter(ok).map(suite.queries), "parse+type")
        }
    end for

    emit("\n## Coverage\n")
    emit("| input | parser | accepted | share |")
    emit("| --- | --- | ---: | ---: |")
    coverageRows.foreach(emit)
    emit("\n## Throughput and latency\n")
    emit(
      "| input | parser | phase | queries | threads | queries/s | MB/s | p50 (µs) | p99 (µs) | vs Trino |"
    )
    emit("| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
    speedRows.foreach(emit)

    val reportFile = outDir.resolve(s"${stamp}.md")
    Files.writeString(reportFile, report.toString)
    Files.writeString(outDir.resolve(s"${stamp}-per-query.csv"), csv.toString)
    println(s"\nReport: ${reportFile}")

  end bench

  private def findRepoRoot(repoDir: String): Path =
    if repoDir.nonEmpty then
      Paths.get(repoDir).toAbsolutePath
    else
      Iterator
        .iterate(Paths.get("").toAbsolutePath)(_.getParent)
        .takeWhile(_ != null)
        .find(d => Files.isDirectory(d.resolve("spec/sql/tpc-h")))
        .getOrElse(throw IllegalStateException("spec folder not found; pass --repo"))

  private def readQueries(dir: Path, ext: String): IndexedSeq[BenchQuery] = Using
    .resource(Files.list(dir)) { s =>
      s.iterator()
        .asScala
        .filter(f => Files.isRegularFile(f) && f.getFileName.toString.endsWith(ext))
        .toIndexedSeq
    }
    .sortBy { f =>
      val n = f.getFileName.toString.stripSuffix(ext)
      (n.filter(_.isDigit).toIntOption.getOrElse(Int.MaxValue), n)
    }
    .map(f => BenchQuery(f.getFileName.toString, normalize(Files.readString(f))))

  // Trino's createStatement rejects a trailing semicolon, so every parser gets the text without one
  private def normalize(text: String): String = text.trim.stripSuffix(";").trim

  private def readQueryLog(
      file: String,
      column: String,
      where: String,
      limit: Int
  ): IndexedSeq[BenchQuery] =
    Class.forName("org.duckdb.DuckDBDriver")
    val sql =
      s"select ${column} from '${file}' where ${column} is not null" + (
        if where.nonEmpty then
          s" and (${where})"
        else
          ""
      ) + (
        if limit > 0 then
          s" limit ${limit}"
        else
          ""
      )
    Control.withResource(java.sql.DriverManager.getConnection("jdbc:duckdb:")) { conn =>
      Control.withResource(conn.createStatement()) { stmt =>
        Control.withResource(stmt.executeQuery(sql)) { rs =>
          val b = IndexedSeq.newBuilder[BenchQuery]
          var i = 0
          while rs.next() do
            i += 1
            b += BenchQuery(s"log-${i}", normalize(rs.getString(1)))
          b.result()
        }
      }
    }

  end readQueryLog

  private def coverage(
      p: BenchParser,
      queries: IndexedSeq[BenchQuery]
  ): (Array[Boolean], Seq[(String, String)]) =
    val parser   = p.forThread()
    val failures = ArrayBuffer.empty[(String, String)]
    val ok       =
      queries
        .map { q =>
          try
            parser.parse(q)
            true
          catch
            case e: Throwable =>
              failures += q.name -> s"${e.getClass.getSimpleName}: ${e.getMessage}"
              false
        }
        .toArray
    (ok, failures.toSeq)

  /**
    * Warm up for warmupNanos, then parse the whole set in rounds until measureNanos has passed (at
    * least one round). Each parse is timed on its own.
    */
  private def singleThread(
      p: BenchParser,
      qs: IndexedSeq[BenchQuery],
      warmupNanos: Long,
      measureNanos: Long
  ): SingleResult =
    val parser    = p.forThread()
    val warmupEnd = System.nanoTime() + warmupNanos
    while System.nanoTime() < warmupEnd do
      qs.foreach(parser.parse)
    val rounds = ArrayBuffer.empty[Array[Long]]
    val start  = System.nanoTime()
    while rounds.isEmpty || System.nanoTime() - start < measureNanos do
      val times = new Array[Long](qs.size)
      var i     = 0
      while i < qs.size do
        val t0 = System.nanoTime()
        parser.parse(qs(i))
        times(i) = System.nanoTime() - t0
        i += 1
      rounds += times
    val medians = qs.indices.map(i => rounds.map(_(i)).sorted.apply(rounds.size / 2)).toArray
    SingleResult(rounds.flatten.toArray, rounds.size, medians)

  /**
    * Run `threads` workers over the set for measureNanos after a concurrent warm-up, and report
    * aggregate throughput over the wall-clock time.
    */
  private def parallel(
      p: BenchParser,
      qs: IndexedSeq[BenchQuery],
      threads: Int,
      warmupNanos: Long,
      measureNanos: Long
  ): Run =
    val pool    = Executors.newFixedThreadPool(threads)
    val barrier = CyclicBarrier(threads + 1)
    val next    = AtomicLong(0)
    val count   = AtomicLong(0)
    val bytes   = AtomicLong(0)
    val end     = AtomicLong(0)
    val failure = AtomicReference[Throwable](null)
    @volatile
    var deadline = Long.MaxValue
    try
      for _ <- 0 until threads do
        pool.execute { () =>
          try
            val parser    = p.forThread()
            val warmupEnd = System.nanoTime() + warmupNanos
            var j         = 0
            while System.nanoTime() < warmupEnd do
              parser.parse(qs(j % qs.size))
              j += 1
            barrier.await()
            barrier.await()
            var n = 0L
            var b = 0L
            while System.nanoTime() < deadline do
              val q = qs((next.getAndIncrement() % qs.size).toInt)
              parser.parse(q)
              n += 1
              b += q.bytes
            count.addAndGet(n)
            bytes.addAndGet(b)
            end.accumulateAndGet(System.nanoTime(), math.max)
          catch
            case e: Throwable =>
              failure.compareAndSet(null, e)
              // Release the other workers and the caller from the barrier
              barrier.reset()
        }
      val start =
        try
          barrier.await()
          val t = System.nanoTime()
          deadline = t + measureNanos
          barrier.await()
          t
        catch
          case e: BrokenBarrierException =>
            throw Option(failure.get()).getOrElse(e)
      pool.shutdown()
      pool.awaitTermination(Long.MaxValue, TimeUnit.NANOSECONDS)
      Option(failure.get()).foreach(e => throw e)
      val secs = (end.get() - start) / 1e9
      Run(count.get() / secs, bytes.get() / 1e6 / secs)
    finally
      pool.shutdownNow()
    end try

  end parallel

  private def environment(
      repoRoot: Path,
      threadCounts: Seq[Int],
      warmupSec: Int,
      measureSec: Int
  ): String =
    import scala.sys.process.*
    def cmd(c: Seq[String]): String =
      try
        Process(c, repoRoot.toFile).!!.trim
      catch
        case _: Exception =>
          ""
    val commit = cmd(Seq("git", "rev-parse", "--short", "HEAD"))
    val dirty  =
      if cmd(Seq("git", "status", "--porcelain", "--untracked-files=no")).nonEmpty then
        " (modified)"
      else
        ""
    val cpu = Option(cmd(Seq("sysctl", "-n", "machdep.cpu.brand_string")))
      .filter(_.nonEmpty)
      .orElse(
        // lscpu also names ARM cores, which /proc/cpuinfo leaves out; big.LITTLE parts list both
        Option(
          cmd(Seq("sh", "-c", "lscpu | sed -n 's/^Model name: *//p' | sort -u | paste -sd+ -"))
        ).filter(_.nonEmpty)
      )
      .getOrElse(System.getProperty("os.arch"))
    val rt  = ManagementFactory.getRuntimeMXBean
    val gcs = ManagementFactory.getGarbageCollectorMXBeans.asScala.map(_.getName).mkString(", ")
    val trinoVersion = Option(
      classOf[io.trino.sql.parser.SqlParser].getPackage.getImplementationVersion
    ).getOrElse("see TRINO_VERSION in build.sbt")
    s"""# Parser benchmark
       |
       |- Command: `./sbt "labs/runMain wvlet.lang.labs.ParserBench ${ParserBench.commandLine}"`
       |- Commit: ${commit}${dirty}
       |- Machine: ${cpu}, ${Runtime.getRuntime.availableProcessors()} cores, ${System.getProperty(
        "os.name"
      )} ${System.getProperty("os.version")} ${System.getProperty("os.arch")}
       |- JDK: ${System.getProperty("java.vm.vendor")} ${System.getProperty(
        "java.runtime.version"
      )}, GC: ${gcs}
       |- Heap: max ${Runtime.getRuntime.maxMemory() / (1024 * 1024)} MiB, JVM args: ${rt
        .getInputArguments
        .asScala
        .mkString(" ")}
       |- Threads: ${threadCounts.mkString(
        ", "
      )}; warm-up ${warmupSec}s and measure ${measureSec}s per parser and thread count
       |- Trino parser: ${trinoVersion}
       |- Timing: parse-only after warm-up; single-thread latency per query; parallel rows are wall-clock throughput"""
      .stripMargin

  end environment

end ParserBench
