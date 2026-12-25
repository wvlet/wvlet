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

import wvlet.lang.api.Span
import wvlet.lang.api.StatusCode
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.SourceFile
import wvlet.lang.compiler.parser.ParserPhase
import wvlet.lang.compiler.parser.ScannerConfig
import wvlet.lang.compiler.parser.SqlScanner
import wvlet.lang.compiler.parser.SqlToken
import wvlet.lang.compiler.parser.TokenData
import wvlet.lang.compiler.parser.WvletScanner
import wvlet.lang.compiler.parser.WvletToken
import wvlet.lang.model.SyntaxTreeNode
import wvlet.uni.cli.launcher.option
import wvlet.uni.log.LogSupport

import java.lang.management.ManagementFactory
import java.nio.file.FileSystems
import java.nio.file.Files
import java.nio.file.Path
import java.nio.file.Paths
import scala.jdk.CollectionConverters.*
import scala.util.Using
import scala.util.control.NonFatal

/** The options of `engine-bench parse` and `parse-dump` */
case class ParseBenchOption(
    @option(prefix = "--spec", description = "The folder with the texts (default spec)")
    spec: String = "spec",
    @option(
      prefix = "--stdlib",
      description = "A folder or a jar with the standard library (default: the one of this build)"
    )
    stdlib: String = "",
    @option(prefix = "--exclude", description = "Comma-separated file names to leave out")
    exclude: String = "",
    @option(prefix = "--warmup", description = "Seconds of untimed passes per row (default 8)")
    warmup: Double = 8,
    @option(prefix = "--measure", description = "Seconds of timed passes per row (default 4)")
    measure: Double = 4,
    @option(
      prefix = "--out-dir",
      description = "Folder of the reports (default target/engine-bench)"
    )
    outDir: String = "target/engine-bench"
)

/**
  * The parsers' time and allocation (`engine-bench parse`), and a dump of their results to compare
  * two builds with `diff` (`engine-bench parse-dump`). Both call only what older builds have too.
  */
object ParseBench extends LogSupport:

  /** A text under a name that is the same in every checkout */
  case class Text(name: String, content: String):
    def isSQL: Boolean        = name.endsWith(".sql")
    def source: SourceFile    = SourceFile.fromString(name, content)
    def unit: CompilationUnit = CompilationUnit(source)

  /** The times of the passes over a corpus, and the bytes allocated by one */
  private case class Row(name: String, texts: Seq[Text], passMillis: Seq[Double], bytes: Long):
    val chars: Long          = texts.map(_.content.length.toLong).sum
    def median: Double       = passMillis.sorted.apply(passMillis.size / 2)
    def bytesPerChar: Double = bytes.toDouble / chars

  private val threads = ManagementFactory
    .getThreadMXBean
    .asInstanceOf[com.sun.management.ThreadMXBean]

  /** Parse `.wv` and SQL texts with comments in them, and write a report for remote-bench */
  def run(o: ParseBenchOption): Unit =
    val stdlib                                             = stdlibTexts(o)
    def spec(folders: Seq[String], ext: String): Seq[Text] = folders.flatMap(f =>
      textsUnder(Paths.get(o.spec, f), s"${f}/", Set(ext), o.exclude)
    )
    val wv  = spec(Seq("basic", "tpch", "tpcds"), ".wv") ++ stdlib
    val sql = spec(Seq("sql/tpc-ds", "sql/tpc-h", "sql/basic"), ".sql")

    // First, while nothing is loaded or compiled
    val first = Seq("wv" -> wv, "sql" -> sql).map { (name, texts) =>
      val t0       = System.nanoTime()
      val rejected = texts.filterNot(parses)
      val millis   = (System.nanoTime() - t0) / 1e6
      if rejected.nonEmpty then
        info(s"Rejected in ${name}: ${rejected.map(_.name).mkString(", ")}")
      Row(s"${name} first pass", texts, Seq(millis), 0) -> texts.filterNot(rejected.contains)
    }
    val Seq(wvTexts, sqlTexts) = first.map(_._2): @unchecked
    val rows                   =
      first.map(_._1) ++
        Seq(
          measure("wv", wvTexts, o)(t => ParserPhase.parseOnly(t.unit)),
          measure("wv stdlib", stdlib, o)(t => ParserPhase.parseOnly(t.unit)),
          measure("wv scan", wvTexts, o)(scan(_)(_ => ())),
          measure("sql", sqlTexts, o)(t => ParserPhase.parseOnly(t.unit)),
          measure("sql scan", sqlTexts, o)(scan(_)(_ => ()))
        )
    report(rows, o)

  end run

  private def parses(t: Text): Boolean =
    try
      ParserPhase.parseOnly(t.unit)
      true
    catch
      case NonFatal(_) =>
        false

  private def measure(name: String, texts: Seq[Text], o: ParseBenchOption)(
      body: Text => Unit
  ): Row =
    val all          = texts.toArray
    def pass(): Unit =
      var i = 0
      while i < all.length do
        body(all(i))
        i += 1
    def repeat(seconds: Double): Seq[Double] =
      val passes = Seq.newBuilder[Double]
      val end    = System.nanoTime() + (seconds * 1e9).toLong
      while
        val t0 = System.nanoTime()
        pass()
        val t1 = System.nanoTime()
        passes += (t1 - t0) / 1e6
        t1 < end
      do
        (
      )
      passes.result()
    repeat(o.warmup)
    val times  = repeat(o.measure)
    val before = threads.getCurrentThreadAllocatedBytes
    pass()
    Row(name, texts, times, threads.getCurrentThreadAllocatedBytes - before)

  private def report(rows: Seq[Row], o: ParseBenchOption): Unit =
    info(
      rows
        .map(r =>
          f"| ${r.name} | ${r.texts.size} | ${r.chars} | ${r.passMillis.size} | ${r
              .median}%.3f | ${r.bytesPerChar}%.1f |"
        )
        .mkString(
          "\n| corpus | texts | chars | passes | median ms | bytes/char |\n|---|---|---|---|---|---|\n",
          "\n",
          ""
        )
    )
    val lines =
      "query\tengine_median_ms\terror\ttexts\tchars\tpasses\tbytes_per_char" +:
        rows.map(r =>
          f"${r.name}\t${r.median}%.4f\t\t${r.texts.size}\t${r.chars}\t${r.passMillis.size}\t${r
              .bytesPerChar}%.2f"
        )
    val file = Files.createDirectories(Paths.get(o.outDir)).resolve("parse.tsv")
    Files.writeString(file, lines.mkString("", "\n", "\n"))

  /** Pass each token of the text to `f`, up to the end of the text */
  private def scan(t: Text)(f: TokenData[?] => Unit): Unit =
    val config = ScannerConfig(skipComments = true)
    if t.isSQL then
      val s = SqlScanner(t.source, config)
      while
        val d = s.nextToken()
        f(d)
        d.token != SqlToken.EOF
      do
        (
      )
    else
      val s = WvletScanner(t.source, config)
      while
        val d = s.nextToken()
        f(d)
        d.token != WvletToken.EOF
      do
        (
      )

  // ---- dump ----

  /** Write the tokens, plans, spans, and comments of all texts to `parse-dump.txt` */
  def dump(o: ParseBenchOption): Unit =
    val texts =
      textsUnder(Paths.get(o.spec), "", Set(".wv", ".sql", ".md"), o.exclude) ++ stdlibTexts(o)
    val file = Files.createDirectories(Paths.get(o.outDir)).resolve("parse-dump.txt")
    Using.resource(Files.newBufferedWriter(file)) { w =>
      texts.foreach { t =>
        w.write(s"==== ${t.name}\n")
        w.write(dumpOf(t))
      }
    }
    info(s"Wrote the plans of ${texts.size} texts to ${file}")

  /** The tokens and the plan of a text, or why it was rejected */
  def dumpOf(t: Text): String =
    val out = StringBuilder()
    // Markdown has a scanner of its own
    if t.isSQL || t.name.endsWith(".wv") then
      orError(out)(scan(t)(d => out ++= s"${tokenText(d)}\n"))
    orError(out)(out ++= planText(ParserPhase.parseOnly(t.unit)))
    out.toString

  private def orError(out: StringBuilder)(body: => Unit): Unit =
    try
      body
    catch
      case NonFatal(e) =>
        // Lines of the parsers' own sources change with every edit
        val message = String.valueOf(e.getMessage).replaceAll("""\.scala:\d+""", ".scala")
        out ++= s"${e.getClass.getSimpleName}: ${message}\n"

  /** Every node with its span, its fields, and its comments, a line each */
  def planText(root: SyntaxTreeNode): String =
    val out                                          = StringBuilder()
    def line(depth: Int, name: String, s: String)    = out ++= s"${"  " * depth}${name}: ${s}\n"
    def loop(x: Any, name: String, depth: Int): Unit =
      x match
        case n: SyntaxTreeNode =>
          val span = n.span
          line(
            depth,
            name,
            s"${n.getClass.getSimpleName} ${span.start}-${span.end} at ${span.point}" + (
              if n.isInSqlText then
                " in sql"
              else
                ""
            )
          )
          n.comments.foreach(c => line(depth + 1, "comment", tokenText(c)))
          n.postComments.foreach(c => line(depth + 1, "post comment", tokenText(c)))
          fields(n, depth + 1)
        case s: SourceFile =>
          line(depth, name, s.fileName)
        case s: Span =>
          line(depth, name, s.toString)
        case xs: Seq[?] =>
          line(depth, name, s"[${xs.size}]")
          xs.foreach(loop(_, "-", depth + 1))
        case Some(v) =>
          loop(v, s"${name}?", depth)
        case p: Product if p.productArity > 0 =>
          line(depth, name, p.productPrefix)
          fields(p, depth + 1)
        case other =>
          line(depth, name, String.valueOf(other))
    def fields(p: Product, depth: Int): Unit = p
      .productIterator
      .zip(p.productElementNames)
      .foreach((v, name) => loop(v, name, depth))
    loop(root, "plan", 0)
    out.toString

  end planText

  private def tokenText(t: TokenData[?]): String = s"${t.token} ${t.offset}+${t.length} ${t.str}"

  // ---- texts ----

  private def stdlibTexts(o: ParseBenchOption): Seq[Text] =
    val path =
      if o.stdlib.isEmpty then
        Paths.get(classOf[Compiler].getProtectionDomain.getCodeSource.getLocation.toURI)
      else
        Paths.get(o.stdlib)
    if Files.isRegularFile(path) then
      Using.resource(FileSystems.newFileSystem(path)) { jar =>
        textsUnder(jar.getPath("/module/standard"), "stdlib/", Set(".wv"), o.exclude)
      }
    else
      val folder = Seq("module/standard", "standard").map(path.resolve).find(Files.isDirectory(_))
      textsUnder(folder.getOrElse(path), "stdlib/", Set(".wv"), o.exclude)

  private def textsUnder(
      folder: Path,
      prefix: String,
      extensions: Set[String],
      exclude: String
  ): Seq[Text] =
    if !Files.isDirectory(folder) then
      throw StatusCode.INVALID_ARGUMENT.newException(s"No folder ${folder} with texts to parse")
    val excluded = EngineBenchMain.list(exclude).toSet
    val files    =
      Using.resource(Files.walk(folder)) { s =>
        s.iterator()
          .asScala
          .filter(f => Files.isRegularFile(f) && extensions.exists(f.getFileName.toString.endsWith))
          .filterNot(f => excluded(f.getFileName.toString))
          .toVector
      }
    val texts = files
      .map(f =>
        Text(s"${prefix}${folder.relativize(f).toString.replace('\\', '/')}", Files.readString(f))
      )
      .sortBy(_.name)
    if texts.isEmpty then
      throw StatusCode.INVALID_ARGUMENT.newException(s"No texts to parse in ${folder}")
    texts

  end textsUnder

end ParseBench
