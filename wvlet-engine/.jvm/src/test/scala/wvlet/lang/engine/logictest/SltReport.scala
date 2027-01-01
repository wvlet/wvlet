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
package wvlet.lang.engine.logictest

import java.io.ByteArrayInputStream
import java.nio.file.Files
import java.nio.file.Path
import java.util.zip.GZIPInputStream
import scala.collection.mutable
import scala.jdk.CollectionConverters.*

/** The results of a run: counts per folder of the corpus, and the queries that need a look */
class SltReport:
  // (folder, label, the skip or rejection reason or the accepted difference)
  val counts   = mutable.TreeMap.empty[(String, String, String), Int]
  val failures = mutable.ArrayBuffer.empty[SltResult]

  // Every difference of a corpus whose differences are listed, also the accepted ones
  private val differences = mutable.TreeMap.empty[(String, Int, String, String), (Int, SltResult)]

  // Shares of the corpus without a result: not evidence of anything
  val unfinished = mutable.ArrayBuffer.empty[String]

  // One query per reason, to look at
  private val examples = mutable.TreeMap.empty[(String, String), SltResult]

  def add(r: SltResult): Unit =
    val accepted = SltAccepted.reasonOf(r)
    val reason   = accepted.getOrElse(
      r.outcome match
        case SltOutcome.OnlyFileDiffers(_, rule) =>
          rule.getOrElse("")
        case _: (SltOutcome.Rejected | SltOutcome.Crashed | SltOutcome.Skipped) =>
          r.outcome.detail
        case _ =>
          ""
    )
    val key = (SltReport.folder(r.file), r.outcome.label, reason)
    counts(key) = counts.getOrElse(key, 0) + 1
    if reason.nonEmpty then
      examples.getOrElseUpdate((r.outcome.label, reason), r)
    if accepted.isEmpty && SltReport.fails(r.outcome) then
      failures += r
    if SltReport.fails(r.outcome) && SltKnown.lists(r.file) then
      val k = (r.file, r.line, r.outcome.label, SltKnown.key(r))
      differences(k) = (differences.get(k).map(_._1).getOrElse(0) + 1, r)

  def merge(other: SltReport): Unit =
    other
      .counts
      .foreach { (k, n) =>
        counts(k) = counts.getOrElse(k, 0) + n
      }
    failures ++= other.failures
    unfinished ++= other.unfinished
    other
      .differences
      .foreach { case (k, (n, r)) =>
        differences(k) = (differences.get(k).map(_._1).getOrElse(0) + n, r)
      }
    other.examples.foreach((k, r) => examples.getOrElseUpdate(k, r))

  def count(label: String): Int =
    counts
      .collect { case ((_, `label`, _), n) =>
        n
      }
      .sum

  def total: Int = counts.values.sum

  /** Queries that the engine rejects */
  def rejected: Int = count(SltOutcome.Rejected("").label) + count(SltOutcome.Crashed("").label)

  /** Non-empty comparisons, which are the only evidence, per folder */
  def compared: Map[String, Int] =
    counts
      .collect { case ((f, l, _), n) =>
        (f, l, n)
      }
      .toSeq
      .groupMapReduce(_._1)((_, l, n) =>
        if l == SltOutcome.Compared.label then
          n
        else
          0
      )(_ + _)

  private lazy val accepting = SltAccepted.all.map(_.name).toSet ++ SltKnown.entries.map(_.cause)

  /** How often a difference the maintainer accepted was seen */
  def accepted: Map[String, Int] =
    counts
      .toSeq
      .collect {
        case ((_, _, reason), n) if accepting.contains(reason) =>
          (reason, n)
      }
      .groupMapReduce(_._1)(_._2)(_ + _)

  def summary(replay: SltResult => String): String =
    val sb     = StringBuilder()
    val labels = counts.keys.map(_._2).toSeq.distinct.sorted
    sb ++= s"${total} queries\n"
    if unfinished.nonEmpty then
      sb ++= s"INCOMPLETE, shares without a result:\n${unfinished.map(u => s"  ${u}\n").mkString}"
    labels.foreach(l => sb ++= s"  ${count(l)} ${l}\n")
    counts
      .keys
      .map(_._1)
      .toSeq
      .distinct
      .sorted
      .foreach { f =>
        val byLabel = labels.map { l =>
          val n =
            counts
              .collect { case ((`f`, `l`, _), n) =>
                n
              }
              .sum
          s"${n} ${l}"
        }
        sb ++= s"${f}: ${byLabel.filterNot(_.startsWith("0 ")).mkString("; ")}\n"
      }
    labels.foreach { l =>
      val reasons = counts
        .toSeq
        .collect {
          case ((_, `l`, reason), n) if reason.nonEmpty =>
            (reason, n)
        }
        .groupMapReduce(_._1)(_._2)(_ + _)
        .toSeq
        .sortBy((r, n) => (-n, r))
      if reasons.nonEmpty then
        sb ++= s"\n${l}, by reason\n"
        reasons.foreach { (r, n) =>
          val e = examples((l, r))
          sb ++= s"  ${n} ${r}\n      ${e.file}:${e.line}: ${e.sql.take(160).replace('\n', ' ')}\n"
        }
    }
    sb ++= s"\n${failures.size} failures\n"
    failures
      .sortBy(r => (r.file, r.line))
      .take(200)
      .foreach { r =>
        sb ++= s"${r.file}:${r.line}: ${r.outcome.label}: ${r.outcome.detail}\n  ${r.sql}\n"
        sb ++= s"  ${replay(r)}\n"
      }
    sb.result()

  end summary

  def differenceCounts: Map[(String, Int, String, String), Int] =
    differences.view.mapValues(_._1).toMap

  /** The entries [[SltKnown]] would have, with the cause it has, and the SQL and the detail */
  def writeDifferences(path: Path): Unit =
    def field(s: String) = s.replaceAll("\\s+", " ")
    val lines            = differences
      .toSeq
      .map { case ((f, l, label, key), (n, r)) =>
        val cause = SltKnown.causeOf(r).getOrElse("new")
        Seq(cause, f, l.toString, label, key, n.toString, field(r.outcome.detail), field(r.sql))
          .mkString("\t")
      }
    Files.write(path, lines.asJava)

  /** The report as lines a worker hands to its parent */
  def write(path: Path): Unit =
    def field(s: String) = s.replace("\\", "\\\\").replace("\t", "\\t").replace("\n", "\\n")
    val cs               = counts
      .toSeq
      .map { case ((f, l, r), n) =>
        Seq("count", f, l, r, n.toString)
      }
    val rs =
      (examples.toSeq.map((k, r) => ("example", k._2, r)) ++ failures.map(r => ("failure", "", r)))
        .map { (kind, reason, r) =>
          Seq(kind, reason, r.file, r.line.toString, r.sql, r.outcome.label, r.outcome.detail)
        }
    val ds = differences
      .toSeq
      .map { case ((f, l, label, key), (n, r)) =>
        Seq("difference", key, n.toString, f, l.toString, r.sql, label, r.outcome.detail)
      }
    // The last line shows that the worker got there
    Files.write(path, ((cs ++ rs ++ ds).map(_.map(field).mkString("\t")) :+ "end").asJava)

end SltReport

object SltReport:
  /** The folders below which a corpus's outcomes are counted */
  def folder(file: String): String =
    file.split("/").dropRight(1).take(2).mkString("/") match
      case "" =>
        "."
      case f =>
        f

  def fails(o: SltOutcome): Boolean =
    o match
      case _: (SltOutcome.Differs | SltOutcome.OtherClass | SltOutcome.OnlyFileDiffers) =>
        true
      case SltOutcome.TimedOut | SltOutcome.Accepted(_) | SltOutcome.InternalError(_) =>
        true
      case _ =>
        false

  def read(path: Path): SltReport =
    def unescape(s: String): String =
      val sb = StringBuilder()
      var i  = 0
      while i < s.length do
        if s(i) == '\\' && i + 1 < s.length then
          i += 1
          sb += (
            s(i) match
              case 't' =>
                '\t'
              case 'n' =>
                '\n'
              case c =>
                c
          )
        else
          sb += s(i)
        i += 1
      sb.result()
    val lines = Files.readAllLines(path).asScala
    if !lines.lastOption.contains("end") then
      throw IllegalStateException(s"A worker didn't finish: ${path}")
    val report = SltReport()
    lines
      .dropRight(1)
      .map(_.split("\t", -1).toList.map(unescape))
      .foreach {
        case "count" :: f :: l :: r :: n :: Nil =>
          report.counts((f, l, r)) = n.toInt
        case "example" :: reason :: rest =>
          val r = result(rest)
          report.examples((r.outcome.label, reason)) = r
        case "failure" :: _ :: rest =>
          report.failures += result(rest)
        case "difference" :: key :: n :: rest =>
          val r = result(rest)
          report.differences((r.file, r.line, r.outcome.label, key)) = (n.toInt, r)
        case other =>
          throw IllegalStateException(s"Unknown line: ${other}")
      }
    report

  end read

  private def result(fields: List[String]): SltResult =
    fields match
      case file :: line :: sql :: label :: detail :: Nil =>
        val o =
          label match
            case "rejected" =>
              SltOutcome.Rejected(detail)
            case "exception" =>
              SltOutcome.Crashed(detail)
            case "internal error" =>
              SltOutcome.InternalError(detail)
            case "skipped" =>
              SltOutcome.Skipped(detail)
            case "timed out" =>
              SltOutcome.TimedOut
            case "same values, other class" =>
              SltOutcome.OtherClass(detail)
            case "only the file differs" =>
              SltOutcome.OnlyFileDiffers(detail)
            case l if l == SltOutcome.Accepted("").label =>
              SltOutcome.Accepted(detail)
            case _ =>
              SltOutcome.Differs(detail)
        SltResult(file, line.toInt, sql, o)
      case other =>
        throw IllegalStateException(s"Unknown result: ${other}")

end SltReport

/** The files of a corpus. `names` are relative to `root`; .gz files are read unpacked */
class SltFiles(root: Path, suffixes: Seq[String]):
  val names: Seq[String] =
    val s = Files.walk(root)
    try
      s.iterator()
        .asScala
        .filter(p => Files.isRegularFile(p))
        .map(p => root.relativize(p).toString)
        .filter(n => suffixes.exists(x => n.stripSuffix(".gz").endsWith(x)))
        .toSeq
        .sorted
    finally s.close()

  def text(name: String): String =
    val bytes = Files.readAllBytes(root.resolve(name))
    if name.endsWith(".gz") then
      String(GZIPInputStream(ByteArrayInputStream(bytes)).readAllBytes(), "UTF-8")
    else
      String(bytes, "UTF-8")

  def run(dialect: SltDialect, names: Seq[String] = names): SltReport =
    val report = SltReport()
    val runner = SltRunner(dialect, dialect.timeoutMillis)
    names.foreach(n => runner.run(n.stripSuffix(".gz"), text(n))(report.add))
    report

end SltFiles

/**
  * Runs a share of a corpus in a JVM of its own. Shares don't run on threads of one JVM: compiling
  * on several threads isn't safe (the names of `Name` are unique only by chance then)
  */
object SltWorker:
  def main(args: Array[String]): Unit =
    val Array(root, dialect, out, share, shares) = args: @unchecked
    SltDialect.silence()
    val d     = SltDialect.of(dialect)
    val files = SltFiles(Path.of(root), d.suffixes)
    val mine  = files.names.zipWithIndex.filter((_, i) => i % shares.toInt == share.toInt).map(_._1)
    files.run(d, mine).write(Path.of(out))
    // A query that timed out may still hold a thread
    System.exit(0)

  /** sbt's test JVM has the tests in a class loader of its own, beside the class path */
  private def classPath: String =
    val loaders = Iterator.iterate(getClass.getClassLoader)(_.getParent).takeWhile(_ != null).toSeq
    val urls    = loaders.flatMap {
      case u: java.net.URLClassLoader =>
        u.getURLs.toSeq.map(x => Path.of(x.toURI).toString)
      case _ =>
        Nil
    }
    (urls :+ System.getProperty("java.class.path")).mkString(java.io.File.pathSeparator)

  // Wvlet keeps every name it has seen, about 140 bytes each, in a table that is never emptied: a
  // JVM that runs too many files fills its heap
  private val FilesPerJvm = 16

  /** Run a corpus on `workers` JVMs at a time. A share that fails doesn't take the others along */
  def run(
      root: Path,
      dialect: SltDialect,
      workers: Int,
      dir: Path,
      filesPerJvm: Int = FilesPerJvm,
      jvmOptions: List[String] = Nil
  ): SltReport =
    Files.createDirectories(dir)
    val files  = SltFiles(root, dialect.suffixes).names.size
    val shares = math.max(1, (files + filesPerJvm - 1) / filesPerJvm)
    val report = SltReport()
    val next   = java.util.concurrent.atomic.AtomicInteger(0)
    val done   = mutable.Set.empty[Int]
    val pool   = (0 until workers).map { _ =>
      val t = Thread(() =>
        var i = next.getAndIncrement()
        while i < shares do
          val r = share(root, dialect, dir, i, shares, jvmOptions)
          report.synchronized {
            report.merge(r)
            done += i
          }
          i = next.getAndIncrement()
      )
      t.setDaemon(true)
      t.start()
      t
    }
    try
      pool.foreach(_.join())
    finally
      // Also when the test is cancelled: no further JVMs start, and those running end
      next.set(shares)
      running.forEach(p => p.destroyForcibly())
    // However a share was lost
    (0 until shares)
      .filterNot(done)
      .foreach(i => report.unfinished += s"share ${i} of ${shares}: no result")
    report

  end run

  private val running = java.util.concurrent.ConcurrentHashMap.newKeySet[Process]()

  private def share(
      root: Path,
      dialect: SltDialect,
      dir: Path,
      i: Int,
      shares: Int,
      jvmOptions: List[String]
  ): SltReport =
    val out = dir.resolve(s"share-${i}.tsv")
    val log = dir.resolve(s"share-${i}.log")
    try
      Files.deleteIfExists(out)
      val java    = Path.of(System.getProperty("java.home"), "bin", "java").toString
      val command =
        (java :: "-Xmx2g" :: jvmOptions) ++
          List(
            "-cp",
            classPath,
            "wvlet.lang.engine.logictest.SltWorker",
            root.toString,
            dialect.name,
            out.toString,
            i.toString,
            shares.toString
          )
      val p = ProcessBuilder(command*).redirectErrorStream(true).redirectOutput(log.toFile).start()
      running.add(p)
      val code =
        try
          p.waitFor()
        finally
          p.destroyForcibly()
          running.remove(p)
      if code != 0 then
        throw IllegalStateException(s"exit code ${code}")
      SltReport.read(out)
    catch
      // Errors too: a share without a result must be known
      case e: Throwable =>
        val r = SltReport()
        r.unfinished += s"share ${i} of ${shares}: ${e}, see ${log}"
        r
    end try

  end share

end SltWorker
