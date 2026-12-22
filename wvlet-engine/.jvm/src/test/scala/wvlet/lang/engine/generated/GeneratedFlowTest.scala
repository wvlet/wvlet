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
package wvlet.lang.engine.generated

import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path
import scala.collection.mutable

/**
  * Runs generated programs of the forms that only flow has (models, vals, functions, fragments,
  * methods, and operators in any order) on the engine and as generated SQL on DuckDB, and compares
  * the rows with those of [[OracleSql]]. The environment variables are those of
  * [[GeneratedQueryTest]]
  */
class GeneratedFlowTest extends UniTest:
  // The typer's warnings about each query would drown the report
  wvlet.uni.log.Logger("wvlet.lang.compiler").setLogLevel(wvlet.uni.log.LogLevel.ERROR)
  private val QuickSeeds = 100
  private val FullSeeds  = 3000

  private val runner = DifferentialRunner()

  override def afterAll: Unit = runner.close()

  private val full   = sys.env.get("WVLET_DIFF_FULL").contains("1")
  private val replay = sys.env.get("WVLET_DIFF_SEED").map(_.toLong)
  private val cases  = sys.env.get("WVLET_DIFF_CASES").map(_.toInt)
  private val seeds  =
    (replay, cases) match
      case (Some(s), _) =>
        Seq(s)
      case (None, Some(n)) =>
        val base = System.nanoTime()
        (0 until n).map(base + _)
      case _ =>
        val n =
          if full then
            FullSeeds
          else
            QuickSeeds
        (0 until n).map(_.toLong)

  test("return DuckDB's rows for generated programs") {
    println(s"GeneratedFlowTest: ${seeds.size} seeds from ${seeds.headOption.getOrElse("-")}")
    val report = FlowReport(runner)
    seeds.foreach(report.check)
    val text = report.summary
    val path = Path.of(
      s"target/generated-queries/flow-report${
          if replay.isEmpty then
            ""
          else
            "-replay"
        }.txt"
    )
    Files.createDirectories(path.getParent)
    Files.writeString(path, s"seeds from ${seeds.headOption.getOrElse("-")}\n${text}")
    info(text.linesIterator.take(20).mkString("\n"))
    if report.failures.nonEmpty then
      fail(text)
    if replay.isEmpty then
      // Programs whose names clash are skipped, and too many of them would leave little to compare
      (report.fewestCompared >= seeds.size / 2) shouldBe true
    if replay.isEmpty && cases.isEmpty then
      report.count(Outcome.OracleDisagrees) shouldBe 0
    if full && replay.isEmpty && cases.isEmpty then
      // Only go up
      report.belowFloor shouldBe Nil
  }

  // Each fault changes the program Wvlet runs. A suite that can't see one can't see a bug like it
  for (name, fault) <- FlowFaults.all do
    test(s"notice ${name}") {
      val noticed = (0 until 2000)
        .iterator
        .map(s => FlowProgramGenerator.fromSeed(s))
        .filter { p =>
          val x = fault(p)
          x != p && p.isValid && x.isValid
        }
        .find { p =>
          runner
            .compare(p, Route.Flow, Storage.Parquet, Some(fault(p)))
            .isInstanceOf[Outcome.Differs] &&
          // The difference is the fault's: without it, the rows match
          runner.compare(p, Route.Flow, Storage.Parquet) == Outcome.Compared
        }
      noticed.isDefined shouldBe true
    }

end GeneratedFlowTest

/** Counts outcomes per route, storage, and form, and reduces the first failures */
class FlowReport(runner: DifferentialRunner, maxReduced: Int = 20):
  private val outcomes     = mutable.TreeMap.empty[(String, String), Int]
  private val unsupported  = mutable.TreeMap.empty[(String, String), Int]
  private val forms        = mutable.TreeMap.empty[(String, String), Int]
  private val generated    = mutable.TreeSet.empty[String]
  private val reducedKinds = mutable.HashMap.empty[String, Int]
  private val reduced      = mutable.ArrayBuffer.empty[String]
  private var invalid      = 0
  val failures             = mutable.ArrayBuffer.empty[(Long, String, Outcome)]

  private val routes            = Seq(Route.Flow, Route.GenSql)
  private def vias: Seq[String] =
    for
      storage <- Storage.values.toSeq
      route   <- routes
    yield s"${route.label}/${storage.label}"

  private def add[K](counts: mutable.Map[K, Int], key: K): Unit =
    counts(key) = counts.getOrElse(key, 0) + 1

  /** Filters above filters often keep nothing: take the first program that returns rows, if any */
  private def programOf(seed: Long): FlowProgram =
    val tries                                = FlowProgramGenerator.programs(seed).take(4).toList
    def returnsRows(p: FlowProgram): Boolean =
      p.isValid && (
        runner.expected(p.meaning) match
          case Ran.Ok(rows) =>
            rows.rows.exists(_.exists(_ != null))
          case _ =>
            // A failure is for the comparison to report
            true
      )
    tries.find(returnsRows).orElse(tries.find(_.isValid)).getOrElse(tries.head)

  def check(seed: Long): Unit =
    val p = programOf(seed)
    if !p.isValid then
      invalid += 1
    else
      generated ++= p.forms
      for
        storage <- Storage.values
        route   <- routes
      do
        val o   = runner.compare(p, route, storage)
        val via = s"${route.label}/${storage.label}"
        add(outcomes, (via, o.label))
        o match
          case Outcome.Compared =>
            p.forms.foreach(f => add(forms, (f, via)))
          case Outcome.Unsupported(reason) =>
            add(unsupported, (via, reason.takeWhile(_ != ':')))
          case _ =>
        if o.isFailure then
          failures += ((seed, via, o))
          val kind = s"${route.label} ${o.signature}"
          if reduced.size < maxReduced && reducedKinds.getOrElse(kind, 0) < 3 then
            add(reducedKinds, kind)
            reduced += describe(seed, p, route, storage)

  private def describe(seed: Long, p: FlowProgram, route: Route, storage: Storage): String =
    val small =
      runner.compare(p, route, storage) match
        case Outcome.TimedOut(_) =>
          // Each candidate that still hangs would take the whole time limit
          p
        case _ =>
          runner.reduce(p, route, storage)
    s"""seed ${seed}, ${route.label} over ${storage.label}: ${runner.compare(small, route, storage)}
       |  replay: WVLET_DIFF_SEED=${seed} ./sbt "engineJVM/testOnly *GeneratedFlowTest"
       |program:
       |${runner.text(small, storage).getOrElse("")}
       |expected (DuckDB): ${runner.expected(small.meaning)}
       |  ${OracleSql.print(small.meaning)}""".stripMargin

  private def compared(form: String): Int = vias.map(v => forms.getOrElse((form, v), 0)).min

  /** The forms with fewer non-empty comparisons than their floor, and those without one */
  def belowFloor: Seq[String] =
    FlowReport
      .floors
      .toSeq
      .sorted
      .collect {
        case (f, n) if compared(f) < n =>
          s"${f}: ${compared(f)} < ${n}"
      } ++ generated.diff(FlowReport.floors.keySet).toSeq.map(f => s"${f} has no floor")

  def count(o: Outcome): Int =
    outcomes
      .collect { case ((_, o.label), n) =>
        n
      }
      .sum

  /** The non-empty comparisons of the route and storage that has the fewest */
  def fewestCompared: Int = vias.map(v => outcomes.getOrElse((v, Outcome.Compared.label), 0)).min

  def summary: String =
    val counts = outcomes.map { case ((via, o), n) =>
      s"  ${via}: ${n} ${o}"
    }
    val reasons = unsupported.map { case ((via, r), n) =>
      s"  unsupported on ${via}: ${n} ${r}"
    }
    s"""${failures.size} failures, ${invalid} invalid programs
       |${(counts ++ reasons).mkString("\n")}
       |${reduced.mkString("\n\n")}
       |Failing cases: ${failures
        .map((s, via, o) => s"${s} ${via} ${o.signature}")
        .mkString("; ")
        .take(20000)}
       |Non-empty comparisons per form:
       |${generated.toSeq.map(f => s"  \"${f}\" -> ${compared(f)},").mkString("\n")}
       |""".stripMargin

end FlowReport

object FlowReport:
  /** Non-empty comparisons of the full run on the route and storage with the fewest */
  val floors: Map[String, Int] = Map(
    ".is_not_null"               -> 211,
    ".is_null"                   -> 206,
    ".lower"                     -> 134,
    ".or_else"                   -> 701,
    ".replace"                   -> 135,
    ".starts_with"               -> 67,
    ".substring"                 -> 125,
    ".to_string"                 -> 147,
    ".upper"                     -> 325,
    "add"                        -> 1385,
    "agg"                        -> 870,
    "braces"                     -> 74,
    "count line"                 -> 201,
    "count_if"                   -> 252,
    "dedup"                      -> 205,
    "def"                        -> 242,
    "def with a return type"     -> 152,
    "exclude"                    -> 453,
    "flow subquery"              -> 279,
    "fragment"                   -> 1565,
    "interpolated string"        -> 146,
    "join line"                  -> 161,
    "join on a key"              -> 51,
    "limit by a name"            -> 33,
    "method"                     -> 1290,
    "model"                      -> 296,
    "model with arguments"       -> 345,
    "model with named arguments" -> 194,
    "name = value"               -> 1599,
    "order by line"              -> 525,
    "parameter"                  -> 500,
    "pivot"                      -> 183,
    "rename"                     -> 477,
    "select line"                -> 1611,
    "set operation line"         -> 159,
    "shift"                      -> 464,
    "table"                      -> 2567,
    "val"                        -> 1166,
    "where after agg"            -> 326,
    "where after limit"          -> 8,
    "where line"                 -> 1641,
    "with"                       -> 184
  )

end FlowReport
