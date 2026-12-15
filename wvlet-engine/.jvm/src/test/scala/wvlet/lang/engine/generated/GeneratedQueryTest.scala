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
  * Runs generated queries over tables of edge values on the engine and on DuckDB, and compares rows
  * (plans/2026-11-29-differential-conformance.md). PRs run a few seeds; `WVLET_DIFF_FULL=1` runs
  * all fixed seeds and checks the floors, `WVLET_DIFF_CASES=100000` runs longer from a fresh seed;
  * `WVLET_DIFF_SEED=<n>` replays one case
  */
class GeneratedQueryTest extends UniTest:
  // The typer's warnings about each query would drown the report
  wvlet.uni.log.Logger("wvlet.lang.compiler").setLogLevel(wvlet.uni.log.LogLevel.ERROR)
  private val QuickSeeds   = 300
  private val QuickSharing = 40
  private val FullSharing  = 2000
  // Of each family of correlated subqueries
  private val QuickCorrelated = 20
  private val FullCorrelated  = 200

  private val runner = DifferentialRunner()

  // One runner for all faults: opening DuckDB and writing the tables is most of their time
  private var currentFault: Query => Query = identity
  private lazy val faulty                  = DifferentialRunner(fault = q => currentFault(q))

  override def afterAll: Unit =
    runner.close()
    faulty.close()

  /**
    * The full run has a workflow of its own (generated-queries.yml): PRs run the first seeds only
    */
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
        val (base, sharing, correlated) =
          if full then
            (QueryGenerator.BaseSeeds, FullSharing, FullCorrelated)
          else
            (QuickSeeds, QuickSharing, QuickCorrelated)
        (0 until base).map(_.toLong) ++ QueryGenerator.sharingSeeds(sharing) ++
          QueryGenerator.correlatedSeeds(correlated) ++
          QueryGenerator.aggregatedSeeds(correlated) ++ QueryGenerator.nanSeeds(correlated) ++
          QueryGenerator.volatileSeeds(correlated)

  private val damagedSeeds = seeds.filter(QueryGenerator.isBase)

  test("return DuckDB's rows for generated queries") {
    val report = DifferentialReport(runner)
    val start  = System.nanoTime()
    // First, so that a run that doesn't end can be replayed
    println(s"GeneratedQueryTest: ${seeds.size} seeds from ${seeds.headOption.getOrElse("-")}")
    seeds.foreach(report.check)
    val text = report.summary((System.nanoTime() - start) / 1000000)
    val path = Path.of(
      s"target/generated-queries/report${
          if replay.isEmpty then
            ""
          else
            "-replay"
        }.txt"
    )
    Files.createDirectories(path.getParent)
    Files.writeString(path, s"seeds from ${seeds.headOption.getOrElse("-")}\n${text}")
    info(text.linesIterator.take(20).mkString("\n"))
    Files.writeString(path.resolveSibling("floors.txt"), report.floors)
    if report.failures.nonEmpty then
      fail(text)
    if replay.isEmpty && cases.isEmpty && !full then
      // Too few for the floors, but not nothing
      report.count(Outcome.OracleDisagrees) shouldBe 0
      (report.fewestCompared >= 195) shouldBe true
    if full && replay.isEmpty && cases.isEmpty then
      // Only go up
      report.belowFloor shouldBe Nil
      report.notBothFailing shouldBe Nil
      report.count(Outcome.OracleDisagrees) shouldBe 0
      (report.fewestCompared >= 3200) shouldBe true
  }

  test("reject damaged SQL, or return DuckDB's rows") {
    val counts   = mutable.TreeMap.empty[(String, String), Int]
    val failures = mutable.ArrayBuffer.empty[String]
    val reported = mutable.ArrayBuffer.empty[String]
    // The texts are of the queries of QueryGenerator alone
    damagedSeeds.foreach { seed =>
      val sql             = runner.sharedText(QueryGenerator.fromSeed(seed))
      val (damaged, kind) = DamagedSql(sql, seed)
      val o               =
        damagedOutcome(seed, damaged) match
          case DamagedOutcome.OnlyDuckDBRejects(m)
              if kind != DamagedSql.AtTheEnd && DamagedSql.knownShape(sql, damaged, m).isDefined =>
            DamagedOutcome.KnownShape
          case other =>
            other
      counts((kind, o.label)) = counts.getOrElse((kind, o.label), 0) + 1
      // On fresh seeds, a parser that accepts more than DuckDB's is only reported, unless it accepts
      // words at the end: the known shapes were collected on the fixed seeds
      val onlyReported =
        cases.nonEmpty && kind != DamagedSql.AtTheEnd &&
          o.isInstanceOf[DamagedOutcome.OnlyDuckDBRejects]
      if o.isFailure && onlyReported then
        reported += s"seed ${seed}, ${kind}: ${o}\n  ${damaged}\n  from ${sql}"
      else if o.isFailure then
        failures += s"seed ${seed}, ${kind}: ${o}\n  ${damaged}\n  from ${sql}"
    }
    val text = counts
      .map { case ((k, o), n) =>
        s"  ${k}: ${n} ${o}"
      }
      .mkString("\n")
    val path = Path.of("target/generated-queries/damaged.txt")
    Files.writeString(
      path,
      s"${failures.size} failures, ${reported.size} only reported\n${text}\n${(failures ++ reported)
          .mkString("\n")}"
    )
    // Without damaged text that both run, or that both reject, the check sees nothing
    if replay.isEmpty && cases.isEmpty then
      val ran =
        counts
          .collect { case ((_, "same rows"), n) =>
            n
          }
          .sum
      val rejected =
        counts
          .collect { case ((_, "both reject"), n) =>
            n
          }
          .sum
      (ran >= damagedSeeds.size / 60) shouldBe true
      (rejected >= damagedSeeds.size / 2) shouldBe true
    if failures.nonEmpty then
      fail(s"${failures.size} failures, see ${path}\n${text}\n${failures.take(5).mkString("\n")}")
  }

  private def damagedOutcome(seed: Long, sql: String): DamagedOutcome =
    try
      runner.compareDamaged(sql)
    catch
      case e: IllegalStateException =>
        // The thread may spin forever, so the other seeds can't run beside it
        fail(s"seed ${seed}: ${e.getMessage}\n${sql}")

  test("notice a parser that drops the words at the end") {
    // The undamaged text stands for what such a parser runs
    val noticed = damagedSeeds
      .iterator
      .take(300)
      .count { seed =>
        val sql             = runner.sharedText(QueryGenerator.fromSeed(seed))
        val (damaged, kind) = DamagedSql(sql, seed)
        kind == DamagedSql.AtTheEnd && runner.compareDamaged(damaged, run = sql).isFailure
      }
    (replay.nonEmpty || damagedSeeds.size < 300 || noticed > 0) shouldBe true
  }

  // A known difference that changes or disappears takes its rule in the generator with it
  for e <- KnownDifferences.all do
    test(s"known difference: ${e.name}") {
      runner.results(e) shouldBe (e.duckdb, e.engine)
      (e.duckdb == e.engine) shouldBe false
    }

  // Each fault changes the query Wvlet runs. A suite that can't see one can't see a bug like it
  private val faults = List[(String, Query => Query)](
    "a dropped filter"                 -> SeededFaults.dropWhere,
    "a left join as an inner join"     -> SeededFaults.leftToInner,
    "a full join as a left join"       -> SeededFaults.fullToLeft,
    "a dropped DISTINCT"               -> SeededFaults.dropDistinct,
    "a dropped HAVING"                 -> SeededFaults.dropHaving,
    "NULLS FIRST as NULLS LAST"        -> SeededFaults.nullsLast,
    "descending as ascending"          -> SeededFaults.ascending,
    "< as <="                          -> SeededFaults.lessOrEqual,
    "NOT IN as IN"                     -> SeededFaults.notIn,
    "= as <>"                          -> SeededFaults.notEqual,
    "NULL as a value"                  -> SeededFaults.nullConstant,
    "count(x) as count(*)"             -> SeededFaults.countStar,
    "integers as text"                 -> SeededFaults.integersAsText,
    "a smaller LIMIT"                  -> SeededFaults.smallerLimit,
    "a dropped ALL"                    -> SeededFaults.dropAll,
    "regrouped set operations"         -> SeededFaults.regroupSetOps,
    "window NULLS FIRST as LAST"       -> SeededFaults.windowNulls,
    "a dropped PARTITION BY"           -> SeededFaults.windowPartition,
    "a wider window frame"             -> SeededFaults.windowFrame,
    "NOT EXISTS as EXISTS"             -> SeededFaults.notExists,
    "a dropped correlation"            -> SeededFaults.dropCorrelation,
    "a call shared with its near miss" -> SeededFaults.sharedPair
  )

  // In the queries of SharingGenerator
  private val sharingFaults = List[(String, Query => Query)](
    "IS DISTINCT FROM as <>"                 -> SeededFaults.distinctFrom,
    "a dropped ESCAPE"                       -> SeededFaults.likeEscape,
    "a dropped IGNORE NULLS"                 -> SeededFaults.respectNulls,
    "a dropped FILTER"                       -> SeededFaults.dropAggFilter,
    "an aggregate shared with its near miss" -> SeededFaults.sharedAggregate,
    "a FILTER shared with its near miss"     -> SeededFaults.sharedAggFilter,
    "a reader's filter in the body of a CTE" -> SeededFaults.ctePushdown,
    "dropped parts of OR branches"           -> SeededFaults.dropBranches,
    "a dropped NULL of a list"               -> SeededFaults.dropListNulls,
    "a function's option shared"             -> SeededFaults.sharedOption,
    "a pipeline's INTERSECT first"           -> SeededFaults.pipedByPrecedence
  )

  for (name, fault, seeds) <-
      faults.map((n, f) => (n, f, (0 until 2000).map(_.toLong))) ++
        sharingFaults.map((n, f) => (n, f, QueryGenerator.sharingSeeds(2000)))
  do
    test(s"notice ${name}") {
      currentFault = fault
      try
        val noticed = seeds
          .iterator
          .map(QueryGenerator.fromSeed)
          .filter(q => fault(q) != q && fault(q).isValid)
          .find { q =>
            faulty.compare(q, Route.Sql, Storage.Parquet).isInstanceOf[Outcome.Differs] &&
            // The difference is the fault's: without it, the rows match
            !runner.compare(q, Route.Sql, Storage.Parquet).isFailure
          }
        noticed.isDefined shouldBe true
      finally
        currentFault = identity
    }

  test("fail when a query times out, and count it apart from matches") {
    val o = DifferentialRunner.outcome(
      QueryGenerator.fromSeed(1),
      Ran.Ok(Rows(Nil, Nil)),
      Ran.TimedOut
    )
    o shouldBe Outcome.TimedOut("engine")
    o.isFailure shouldBe true
  }

  private def single(v: Any, t: String): Ran = Ran.Ok(
    Rows(Seq(Some(t)), Seq(Seq(DifferentialRunner.canonical(v))))
  )

  private def compareValues(x: Any, xt: String, y: Any, yt: String): Boolean =
    val q = Query(
      Source.Table("one", "r"),
      None,
      Body.Select(List("c" -> new E.Col("r", "d", T.Float64, Use.Any)), distinct = false)
    )
    !DifferentialRunner.outcome(q, single(x, xt), single(y, yt)).isFailure

  test("compare values by class and exactly") {
    compareValues(1L, "integer", 1L, "integer") shouldBe true
    compareValues(1L, "integer", java.math.BigDecimal.ONE, "decimal") shouldBe false
    compareValues(java.math.BigInteger.ONE, "hugeint", java.math.BigDecimal.ONE, "decimal") shouldBe
      true
    compareValues(1L, "integer", 1.0, "double") shouldBe false
    compareValues(null, "integer", null, "string") shouldBe false
    compareValues(0.0, "double", -0.0, "double") shouldBe false
    compareValues(Double.NaN, "double", Double.NaN, "double") shouldBe true
    compareValues(1.0, "double", 1.0000000000000002, "double") shouldBe false
    compareValues(
      java.math.BigDecimal("12345678901234567890.123456789"),
      "decimal",
      java.math.BigDecimal("12345678901234567890.123456788"),
      "decimal"
    ) shouldBe false
    compareValues("a", "string", "a ", "string") shouldBe false
  }

end GeneratedQueryTest

/** Counts outcomes per route, storage, and feature, and reduces the first failures */
class DifferentialReport(runner: DifferentialRunner, maxReduced: Int = 40):
  private val outcomes     = mutable.TreeMap.empty[(String, String), Int]
  private val unsupported  = mutable.TreeMap.empty[(String, String), Int]
  private val failing      = mutable.Set.empty[(String, String)]
  private val generated    = mutable.Set.empty[String]
  private val features     = mutable.TreeMap.empty[(String, String), Int]
  val failures             = mutable.ArrayBuffer.empty[(Long, Route, Storage, Outcome)]
  private val reducedKinds = mutable.HashMap.empty[String, Int]
  private val reduced      = mutable.LinkedHashMap.empty[String, String]

  def check(seed: Long): Unit =
    val q = QueryGenerator.fromSeed(seed)
    generated ++= q.features
    require(q.isValid, s"invalid query of seed ${seed}: ${q}")
    for
      storage <- Storage.values
      route   <- Seq(Route.Flow, Route.GenSql, Route.Sql)
    do
      val o   = runner.compare(q, route, storage)
      val via = s"${route.label}/${storage.label}"
      outcomes((via, o.label)) = outcomes.getOrElse((via, o.label), 0) + 1
      if o == Outcome.Compared then
        q.features.foreach(f => features((f, via)) = features.getOrElse((f, via), 0) + 1)
      o match
        case Outcome.Unsupported(reason) =>
          val key = (via, reason.takeWhile(_ != ':'))
          unsupported(key) = unsupported.getOrElse(key, 0) + 1
        case _ =>
      if o == Outcome.BothFail then
        q.features.foreach(f => failing += ((f, via)))
      if o.isFailure then
        failures += ((seed, route, storage, o))
        val kind = s"${route.label} ${o.signature}"
        val seen = reducedKinds.getOrElse(kind, 0)
        val most =
          if o.isInstanceOf[Outcome.Differs] then
            6
          else
            1
        if reduced.size < maxReduced && seen < most then
          reducedKinds(kind) = seen + 1
          val text =
            o match
              case Outcome.TimedOut(_) =>
                // Each candidate that still hangs would take the whole time limit
                s"seed ${seed}, ${via}: ${o}\n${runner.text(q, route, storage).getOrElse("")}"
              case _ =>
                describe(seed, q, route, storage)
          val key = text.linesIterator.drop(1).mkString("\n")
          if !reduced.valuesIterator.exists(_.linesIterator.drop(1).mkString("\n") == key) then
            reduced(s"${seed} ${via}") = text
    end for

  end check

  private def describe(seed: Long, q: Query, route: Route, storage: Storage): String =
    val (small, rows) = runner.reduce(q, route, storage)
    runner.withTables(rows) {
      val o    = runner.compare(small, route, storage)
      val used = OracleSql.print(small)
      val data = rows
        .toSeq
        .sortBy(_._1)
        .filter((n, _) => used.contains(s"${n} as "))
        .map { (n, rs) =>
          val cols = EdgeTables
            .columns
            .map(_.name)
            .zipWithIndex
            .filter((c, _) => used.matches(s"(?s).*\\.${c}\\b.*"))
          s"  ${n}(${cols.map(_._1).mkString(", ")}): ${rs
              .map(r => cols.map((_, i) => r.values(i).getOrElse("NULL")).mkString("(", ", ", ")"))
              .mkString(" ")}"
        }
        .mkString("\n")
      s"""seed ${seed}, ${route.label} over ${storage.label}: ${o}
         |  replay: WVLET_DIFF_SEED=${seed} ./sbt "engineJVM/testOnly *GeneratedQueryTest"
         |data:
         |${data}
         |expected (DuckDB): ${runner.expected(small)}
         |  ${used}
         |got: ${runner.run(small, route, storage)}
         |  ${runner.text(small, route, storage).getOrElse("")}
         |${runner
          .oracleDisagreesWithItself(small)
          .map(m => s"DuckDB disagrees with itself without its optimizer: ${m}")
          .getOrElse("")}""".stripMargin
    }

  end describe

  // Casts of the edge values that don't fit: every query with one fails, on both engines
  private val alwaysFailing = Set("cast Int64 to Int32", "cast Str to Int32")

  private def vias: Seq[String] =
    for
      storage <- Storage.values.toSeq
      route   <- Route.values
    yield s"${route.label}/${storage.label}"

  /** Flow has none of these */
  private def viasOf(feature: String): Seq[String] =
    val sqlOnly = Set("try_cast", "filter", "is distinct from", "is not distinct from")
    if sqlOnly(feature) || feature.contains("ignore nulls") then
      vias.filter(_.startsWith("sql"))
    else
      vias

  /** The features of [[FeatureFloors]] with fewer non-empty comparisons, and those not listed */
  def belowFloor: Seq[String] =
    val low =
      for
        (f, n) <- FeatureFloors.floors.toSeq.sorted
        via    <- viasOf(f)
        got = features.getOrElse((f, via), 0)
        if got < n
      yield s"${f} on ${via}: ${got} < ${n}"
    val unlisted = generated.toSet -- FeatureFloors.floors.keySet -- alwaysFailing
    low ++ unlisted.toSeq.sorted.map(f => s"${f} has no floor")

  /** These must fail on their values on every route, not be rejected on one */
  def notBothFailing: Seq[String] =
    for
      f   <- alwaysFailing.toSeq.sorted
      via <- vias
      if !failing.contains((f, via))
    yield s"${f} on ${via}"

  def floors: String = generated
    .toSeq
    .sorted
    .filterNot(alwaysFailing.contains)
    .map(f => s"${f}\t${viasOf(f).map(v => features.getOrElse((f, v), 0)).min}")
    .mkString("\n")

  def count(o: Outcome): Int =
    outcomes
      .collect {
        case ((_, l), n) if l == o.label =>
          n
      }
      .sum

  /** The non-empty comparisons of the route and storage that has the fewest */
  def fewestCompared: Int =
    (
      for
        storage <- Storage.values
        route   <- Route.values
      yield outcomes.getOrElse((s"${route.label}/${storage.label}", Outcome.Compared.label), 0)
    ).min

  def summary(millis: Long): String =
    val counts = outcomes
      .map { case ((via, o), n) =>
        s"  ${via}: ${n} ${o}"
      }
      .mkString("\n")
    val fs = features
      .groupBy(_._1._1)
      .toSeq
      .sortBy(_._1)
      .map((f, xs) => s"  ${f}: ${xs.map((k, n) => s"${k._2} ${n}").mkString(", ")}")
      .mkString("\n")
    s"""${failures.size} failures, ${millis} ms
       |${counts}
       |${unsupported
        .map { case ((via, r), n) =>
          s"  unsupported on ${via}: ${n} ${r}"
        }
        .mkString("\n")}
       |${reduced.values.mkString("\n\n")}
       |Failing cases: ${failures
        .map((s, r, st, o) => s"${s} ${r.label}/${st.label} ${o.signature}")
        .mkString("; ")
        .take(20000)}
       |Non-empty comparisons per feature:
       |${fs}
       |""".stripMargin

end DifferentialReport
