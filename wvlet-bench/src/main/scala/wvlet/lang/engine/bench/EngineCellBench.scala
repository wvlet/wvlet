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

import wvlet.lang.compiler.*
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.engine.catalog.BenchmarkKeys
import wvlet.lang.engine.catalog.EngineCatalog
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.vector.Schema
import wvlet.lang.model.plan.*

import java.io.File
import java.lang.reflect.Modifier
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.StandardCopyOption
import java.nio.file.StandardOpenOption
import java.security.MessageDigest
import java.sql.DriverManager
import java.util.concurrent.atomic.AtomicLong
import java.util.jar.JarFile
import scala.jdk.CollectionConverters.*
import scala.util.Using

/**
  * One JVM of a benchmark cell, started by `bench/run.py` from prebuilt jars, never by a test run.
  * Arguments are `key=value`:
  *   - `mode`: `time` runs the arms, `check` compares their rows with DuckDB's, `selftest` only
  *     checks that the comparison reports a planted difference (the other modes do that first)
  *   - `suite`, `queries` (comma-separated or `all`), `sf`, `data` (the Parquet folder)
  *   - `toggles`: the optimizations the off arms disable
  *   - `jvm` (from 0), `warm` and `runs`: rounds per query, each running every arm once
  *   - `out`: the folder of this JVM's `runs.tsv`, `plans/`, `dumps/` and `contents.tsv`
  *   - `refs`: the folder of DuckDB's cached rows
  */
object EngineCellBench:
  import EngineBench.*

  val arms: IndexedSeq[String] = IndexedSeq("off", "off2", "on", "on2")

  val columns: Seq[String] = Seq(
    "query",
    "jvm",
    "round",
    "pos",
    "arm",
    "wall_ms",
    "cpu_ms",
    "gc_ms",
    "spilled_mb",
    "peak_mb",
    "evicted",
    "rows",
    "load",
    "foreign",
    "counters",
    "hash",
    "error"
  )

  def main(args: Array[String]): Unit =
    val opts =
      args
        .map { a =>
          val kv = a.split("=", 2)
          kv(0) -> kv(1)
        }
        .toMap
    selfTest()
    opts("mode") match
      case "selftest" =>
        println("SELFTEST-OK")
      case "time" =>
        Cell(opts).time()
      case "check" =>
        Cell(opts).check()
      case other =>
        throw IllegalArgumentException(s"unknown mode ${other}")
    println("CELL-DONE")
    System.out.flush()
    // DuckDB and engine threads must not keep the JVM alive
    System.exit(0)

  /** The names in `arms`, starting from the k-th */
  def rotated(k: Int): IndexedSeq[String] =
    val i = k % arms.size
    arms.drop(i) ++ arms.take(i)

  def sha(bytes: Array[Byte]): String =
    MessageDigest.getInstance("SHA-256").digest(bytes).map(b => f"${b}%02x").mkString

  private def shaOf(f: Path): String =
    val md = MessageDigest.getInstance("SHA-256")
    Using.resource(Files.newInputStream(f)) { in =>
      val buf = new Array[Byte](1 << 16)
      var n   = in.read(buf)
      while n >= 0 do
        md.update(buf, 0, n)
        n = in.read(buf)
    }
    md.digest().map(b => f"${b}%02x").mkString

  /**
    * One run as `runs.tsv` has it. `hash` names its dump and is empty when nothing was written
    */
  case class RunRow(query: String, hash: String, error: String)

  /** What the check of one query's runs found. `compared` counts runs, not distinct dumps */
  case class QueryCheck(
      runs: Int,
      written: Int,
      found: Int,
      compared: Int,
      statuses: Map[ContentsStatus, Int],
      detail: String
  ):
    /** Every run was written, found, compared, and has DuckDB's rows */
    def ok: Boolean =
      runs > 0 && written == runs && found == runs && compared == runs &&
        statuses.forall((s, n) => n == 0 || !s.failed)

  /** The file of a run's rows */
  def dumpFile(dir: File, query: String, hash: String): File = File(
    dir,
    s"${query}.${hash.take(32)}.rows"
  )

  /**
    * Compare every run of `query` with the rows in `ref`: one dump per distinct hash, whose file
    * must still have that hash
    */
  def checkQuery(
      query: String,
      runs: Seq[RunRow],
      dumps: File,
      ref: File,
      orderOf: Seq[String] => ResultOrder
  ): QueryCheck =
    lazy val expected = BenchContents.read(ref)
    lazy val order    = orderOf(expected.columns)
    val written       = runs.filter(_.hash.nonEmpty)
    val checks        = written
      .groupBy(_.hash)
      .toSeq
      .map { (hash, rs) =>
        val f     = dumpFile(dumps, query, hash)
        val found = f.exists() && shaOf(f.toPath) == hash
        val check =
          Option.when(found) {
            try
              BenchContents.compare(expected, BenchContents.read(f), order)
            catch
              case e: Throwable =>
                ContentsCheck(ContentsStatus.Error, e.toString)
          }
        (f, rs.size, check)
      }
    // A dump that no run accounts for says that runs.tsv lost a run
    val stray = Option(dumps.listFiles())
      .toSeq
      .flatten
      .filter(f => f.getName.startsWith(s"${query}.") && !checks.exists(_._1 == f))
    val compared = checks.collect {
      case (_, n, Some(c)) if c.status != ContentsStatus.Error =>
        n
    }
    QueryCheck(
      runs.size,
      written.size,
      checks.filter(_._3.isDefined).map(_._2).sum,
      compared.sum,
      checks.flatMap((_, n, c) => c.map(_.status -> n)).groupMapReduce(_._1)(_._2)(_ + _) ++
        Option.when(stray.nonEmpty)(ContentsStatus.Error -> stray.size),
      (
        checks.flatMap((f, _, c) =>
          c.filter(_.detail.nonEmpty).map(x => s"${f.getName}: ${x.detail}")
        ) ++ stray.map(f => s"${f.getName}: no run wrote it")
      ).mkString("; ")
    )

  end checkQuery

  /** Change one cell of one row: the comparison must report the result */
  def plant(rows: BenchContents.Rows): BenchContents.Rows =
    val i    = rows.rows.size / 2
    val row  = rows.rows(i)
    val cell =
      row.last match
        case n if n.startsWith("n") =>
          s"n${BigDecimal(n.drop(1)) + 1}"
        case f
            if f.startsWith("f") && !f.drop(1).toDouble.isNaN && !f.drop(1).toDouble.isInfinite =>
          val x = f.drop(1).toDouble
          // Larger than x for every x
          s"f${x + math.abs(x) + 1}"
        case other =>
          s"${other}planted"
    rows.copy(rows = rows.rows.updated(i, row.updated(row.size - 1, cell)))

  private def writeRows(f: File, rows: BenchContents.Rows): String =
    val text = (rows.columns +: rows.rows).map(_.mkString("", "\t", "\n")).mkString
    Files.writeString(f.toPath, text)
    sha(text.getBytes("UTF-8"))

  /** Fails unless the check accepts equal rows and reports a planted difference and missing rows */
  def selfTest(): Unit =
    val dir                                      = Files.createTempDirectory("cell-selftest").toFile
    def require(what: String, ok: Boolean): Unit =
      if !ok then
        throw IllegalStateException(s"contents self-test failed: ${what}")
    try
      val rows = BenchContents.Rows(
        IndexedSeq("a", "b"),
        (1 to 5).map(i => IndexedSeq(s"sx${i}", s"n${i}.5"))
      )
      val ref   = File(dir, "ref")
      val dumps = File(dir, "dumps")
      dumps.mkdirs()
      writeRows(ref, rows)
      def dump(r: BenchContents.Rows): String =
        val tmp  = File(dir, "tmp")
        val hash = writeRows(tmp, r)
        Files.move(tmp.toPath, dumpFile(dumps, "q1", hash).toPath)
        hash
      def check(hashes: String*): QueryCheck = checkQuery(
        "q1",
        hashes.map(RunRow("q1", _, "")),
        dumps,
        ref,
        _ => ResultOrder(false)
      )
      require("no runs must not pass", !check().ok)
      val same = dump(rows)
      require("equal rows must pass", check(same, same).ok)
      require("a run without a dump must not pass", !check(same, "").ok)
      require("a missing dump must not pass", !check(same, "0" * 64).ok)
      require("equal rows that no run wrote must not pass", !check().ok)
      val bad  = dump(plant(rows))
      val seen = check(same, bad)
      require(
        "a planted difference must be reported",
        !seen.ok && seen.statuses.get(ContentsStatus.Mismatch).contains(1)
      )
    finally
      Option(File(dir, "dumps").listFiles()).toSeq.flatten.foreach(_.delete())
      dir.listFiles().foreach(_.delete())
      dir.delete()
    end try

  end selfTest

  /**
    * The counters of the engine's objects (`JoinSpill.partitionsEvicted`, ...), found by type so
    * that new ones need no registration. Objects without one are not initialized
    */
  lazy val counters: Seq[(String, AtomicLong)] =
    val location = File(classOf[WvletEngine].getProtectionDomain.getCodeSource.getLocation.toURI)
    val names    =
      if location.isDirectory then
        Using.resource(Files.walk(location.toPath)) {
          _.iterator().asScala.map(p => location.toPath.relativize(p).toString).toList
        }
      else
        Using.resource(JarFile(location))(_.entries().asScala.map(_.getName).toList)
    val loader = getClass.getClassLoader
    names
      .filter(n => n.startsWith("wvlet/lang/engine/") && n.endsWith("$.class"))
      .map(n => Class.forName(n.stripSuffix(".class").replace('/', '.'), false, loader))
      .filter(_.getDeclaredFields.exists(_.getName == "MODULE$"))
      .flatMap { c =>
        c.getDeclaredFields
          .filter(_.getType == classOf[AtomicLong])
          .map { f =>
            val module = Class.forName(c.getName, true, loader).getField("MODULE$").get(null)
            f.setAccessible(true)
            val owner =
              if Modifier.isStatic(f.getModifiers) then
                null
              else
                module
            s"${c.getSimpleName.stripSuffix("$")}.${f.getName}" ->
              f.get(owner).asInstanceOf[AtomicLong]
          }
      }
      .filter(_._2 != null)
      .sortBy(_._1)

  end counters

  /** A counter that holds a maximum is reported as it is, the others by their increase */
  private def isMax(name: String): Boolean =
    val n = name.split('.').last.toLowerCase
    n.startsWith("peak") || n.startsWith("max")

  private def counterChanges(before: Seq[Long]): Seq[(String, Long)] = counters
    .zip(before)
    .map { case ((name, c), b) =>
      name -> (
        if isMax(name) then
          c.get()
        else
          c.get() - b
      )
    }

  private def firstLine(f: String): String =
    try
      Files.readString(Path.of(f)).linesIterator.next()
    catch
      case _: Exception =>
        ""

  /** The other JVMs on this machine, whoever runs them */
  private def foreignJvms(): Int =
    val self = ProcessHandle.current().pid().toString
    Option(File("/proc").list())
      .toSeq
      .flatten
      .count(p => p.forall(_.isDigit) && p != self && firstLine(s"/proc/${p}/comm") == "java")

  private def clean(s: String): String = s.replaceAll("[\t\r\n]+", " ").take(300)

  private class Cell(opts: Map[String, String]):
    private val suite    = opts("suite")
    private val sf       = opts("sf").toDouble
    private val data     = File(opts("data"))
    private val out      = File(opts("out"))
    private val dumps    = File(out, "dumps")
    private val specPath = s"spec/${suite}"
    private val tables   =
      val parquet = Option(data.list()).toSeq.flatten.filter(_.endsWith(".parquet")).sorted
      require(parquet.nonEmpty, s"no Parquet files in ${data}")
      parquet.map(_.stripSuffix(".parquet"))

    private val compiler = Compiler(
      CompilerOptions(sourceFolders = List(specPath), workEnv = WorkEnv(specPath))
    )

    private val units: Seq[(String, CompilationUnit)] =
      val wanted = opts("queries").split(",").toSet
      val all    = compiler
        .localCompilationUnits
        .filter(_.sourceFile.fileName.matches("q\\d+\\.wv"))
        .map(u => (u.sourceFile.fileName.stripSuffix(".wv"), u))
        .sortBy((n, _) => queryNumber(n))
      val found = all.filter((n, _) => wanted == Set("all") || wanted(n))
      require(
        found.nonEmpty && (wanted == Set("all") || found.map(_._1).toSet == wanted),
        s"no such query in ${specPath}: ${(wanted -- found.map(_._1)).mkString(", ")}"
      )
      found.map((n, u) => (n, benchUnit(u, specPath, sf)))

    private def eachQuery(f: (String, Relation) => Context ?=> Unit): Unit = units.foreach {
      (name, unit) =>
        val result    = compiler.compileSingleUnit(unit)
        given Context = result.context
        f(name, queryOf(unit).getOrElse(throw IllegalStateException(s"${name} has no query")))
    }

    private def writeLine(f: File, values: Seq[Any]): Unit = Files.writeString(
      f.toPath,
      values.mkString("", "\t", "\n"),
      StandardOpenOption.CREATE,
      StandardOpenOption.APPEND
    )

    /** The four arms' engines over one catalog, in the order this JVM creates them */
    private def newEngines(jvm: Int): Map[String, WvletEngine] =
      val on      = OptimizerOptions.fromSystem()
      val toggles = OptimizerOptions.parse(opts("toggles")).disabled
      require(toggles.nonEmpty, "no toggle to compare")
      require(
        toggles.forall(on.isEnabled),
        "a compared toggle is disabled for the whole JVM: on would equal off"
      )
      val off     = on.withDisabled(toggles.toSeq*)
      val catalog = EngineCatalog()
      tables.foreach(t =>
        catalog.registerParquet(t, s"${data}/${t}.parquet", BenchmarkKeys.of(suite, t))
      )
      val created = rotated(jvm).map { arm =>
        val options =
          if arm.startsWith("off") then
            off
          else
            on
        arm -> WvletEngine(catalog, specPath, options)
      }
      val distinct = java.util.IdentityHashMap[WvletEngine, String]()
      created.foreach((arm, e) => distinct.put(e, arm))
      require(distinct.size == arms.size, "each arm must have its own WvletEngine")
      println(
        s"CREATED ${created.map((a, e) => s"${a}=${System.identityHashCode(e)}").mkString(" ")}"
      )
      created.toMap

    end newEngines

    /** Write the rows of a run, keeping one file per distinct result. Returns their hash */
    private def dump(query: String, schema: Schema, batches: Seq[vector.Batch]): String =
      val tmp = File(dumps, "tmp")
      BenchContents.writeEngine(tmp, schema, batches)
      val hash = shaOf(tmp.toPath)
      Files.move(
        tmp.toPath,
        dumpFile(dumps, query, hash).toPath,
        StandardCopyOption.REPLACE_EXISTING
      )
      hash

    def time(): Unit =
      val jvm     = opts("jvm").toInt
      val warm    = opts("warm").toInt
      val runs    = opts("runs").toInt
      val engines = newEngines(jvm)
      println(
        s"HEAP ${Runtime.getRuntime.maxMemory() >> 20} MB, counters ${counters
            .map(_._1)
            .mkString(" ")}"
      )
      dumps.mkdirs()
      val tsv = File(out, "runs.tsv")
      writeLine(tsv, columns)
      eachQuery { (name, q) =>
        (0 until warm + runs).foreach { round =>
          // Rounds below 0 are warm-ups
          rotated(round + jvm)
            .zipWithIndex
            .foreach((arm, pos) => run(tsv, name, q, engines(arm), jvm, round - warm, pos, arm))
        }
        // After the runs, so that planning doesn't warm anything up for them
        val plans = File(out, "plans")
        plans.mkdirs()
        Seq("on", "off").foreach { arm =>
          val text =
            try
              engines(arm).explain(q)
            catch
              case e: Throwable =>
                s"ERROR ${arm} ${e}"
          Files.writeString(File(plans, s"${name}.${arm}.plan").toPath, text)
        }
      }

    end time

    private def run(
        tsv: File,
        name: String,
        q: Relation,
        engine: WvletEngine,
        jvm: Int,
        round: Int,
        pos: Int,
        arm: String
    )(using Context): Unit =
      val load    = firstLine("/proc/loadavg").takeWhile(_ != ' ')
      val foreign = foreignJvms()
      // A maximum would otherwise be the largest of every earlier run
      counters.filter((n, _) => isMax(n)).foreach(_._2.set(0))
      val before = counters.map(_._2.get())
      val gc0    = gcMillis()
      val cpu0   = processCpuNanos()
      val start  = System.nanoTime()
      var error  = ""
      val done   =
        try
          Some(plannedRun(engine, q, keepResult = true))
        catch
          case e: Throwable =>
            error = clean(e.toString)
            None
      val ms      = done.map(_.ms).getOrElse((System.nanoTime() - start) / 1000000.0)
      val cpuMs   = (processCpuNanos() - cpu0) / 1000000.0
      val gcMs    = gcMillis() - gc0
      val changes = counterChanges(before)
      val hash    =
        try
          done.flatMap(_.result).map(r => dump(name, r.schema, r.batches)).getOrElse("")
        catch
          case e: Throwable =>
            error = clean(s"dump: ${e}")
            ""
      val row = Seq[Any](
        name,
        jvm,
        round,
        pos,
        arm,
        f"${ms}%.1f",
        f"${cpuMs}%.0f",
        gcMs,
        done.map(r => f"${r.spilledMb}%.1f").getOrElse(""),
        done.map(r => f"${r.peakMb}%.0f").getOrElse(""),
        changes.toMap.getOrElse("JoinSpill.partitionsEvicted", ""),
        done.map(_.rows).getOrElse(""),
        load,
        foreign,
        changes.filter(_._2 != 0).map((n, v) => s"${n}=${v}").mkString(" "),
        hash,
        error
      )
      writeLine(tsv, row)
      println(row.mkString(" "))

    end run

    def check(): Unit =
      val lines = Files.readAllLines(File(out, "runs.tsv").toPath).asScala.toSeq
      require(lines.head.split("\t").toSeq == columns, "runs.tsv has other columns")
      val rows = lines
        .tail
        .map { l =>
          val c = l.split("\t", -1)
          require(c.size == columns.size, s"cut line in runs.tsv: ${l}")
          RunRow(c(0), c(columns.indexOf("hash")), c(columns.indexOf("error")))
        }
      Class.forName("org.duckdb.DuckDBDriver")
      val conn = DriverManager.getConnection("jdbc:duckdb:")
      val tsv  = File(out, "contents.tsv")
      tsv.delete()
      writeLine(
        tsv,
        Seq("query", "runs", "written", "found", "compared", "ok", "statuses", "detail")
      )
      try
        tables.foreach(t =>
          execute(conn, s"create view ${t} as select * from '${data}/${t}.parquet'")
        )
        val version =
          val rs = conn.createStatement().executeQuery("select version()")
          rs.next()
          rs.getString(1)
        // Cached rows belong to this data, not to its folder's name
        val files = tables.map { t =>
          val f = File(data, s"${t}.parquet")
          s"${f.getCanonicalPath} ${f.length()} ${f.lastModified()}"
        }
        eachQuery { (name, q) =>
          val sql = GenSQL.generateSQLFromRelation(q, addHeader = false).sql
          val ref = File(
            opts("refs"),
            s"${suite}-sf${sfLabel(sf)}-${name}-${sha(
                (files :+ version :+ sql).mkString("\n").getBytes("UTF-8")
              ).take(32)}.rows"
          )
          if !ref.exists() then
            ref.getParentFile.mkdirs()
            val tmp = File(s"${ref}.${ProcessHandle.current().pid()}.tmp")
            BenchContents.writeDuckDB(tmp, conn, sql)
            Files.move(tmp.toPath, ref.toPath, StandardCopyOption.ATOMIC_MOVE)
          val order = (c: Seq[String]) => BenchContents.orderOf(q, sql, c)
          val c     = checkQuery(name, rows.filter(_.query == name), dumps, ref, order)
          // The real rows too: a comparison that misses a changed value proves nothing
          val expected = BenchContents.read(ref)
          val blind    =
            expected.rows.nonEmpty &&
              BenchContents.compare(expected, plant(expected), order(expected.columns)).status !=
              ContentsStatus.Mismatch
          writeLine(
            tsv,
            Seq(
              name,
              c.runs,
              c.written,
              c.found,
              c.compared,
              c.ok && !blind,
              c.statuses.toSeq.sortBy(_._1.ordinal).map((s, n) => s"${s.label}:${n}").mkString(" "),
              clean(
                if blind then
                  s"a planted difference was not reported; ${c.detail}"
                else
                  c.detail
              )
            )
          )
        }
      finally
        conn.close()
      end try

    end check

  end Cell

end EngineCellBench
