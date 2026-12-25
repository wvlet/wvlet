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

import wvlet.lang.compiler.Context
import wvlet.lang.engine.catalog.BenchmarkKeys
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.exec.JoinSteps
import wvlet.lang.engine.vector.Schema
import wvlet.lang.engine.vector.StrVec
import wvlet.lang.model.expr.Attribute
import wvlet.lang.model.expr.FunctionApply
import wvlet.lang.model.expr.NameExpr
import wvlet.lang.model.expr.SingleColumn
import wvlet.lang.model.plan.*
import wvlet.uni.test.UniTest

/**
  * The spec queries return the same rows in every [[VerificationMode]]: the same raw engine values
  * as in the default mode, and DuckDB's rows. See design/testing.md for the modes and the report
  */
class VerificationModesTest extends UniTest:
  import VerificationOutcome.*

  private case class Query(
      name: String,
      relation: Relation,
      ctx: Context,
      default: Either[Throwable, EngineResult]
  )

  private class Suite(
      val name: String,
      open: => EngineConformance,
      knownGaps: Set[String],
      val minCompared: Int,
      val minDecomposed: Int,
      val minSpilled: Int,
      val minSpilledPastSize: Int,
      val minStepped: Int
  ):
    private var opened                      = false
    lazy val conformance: EngineConformance =
      val c = open
      opened = true
      c

    lazy val verifier = ModeVerifier(conformance)
    val report        = VerificationReport(name)

    lazy val (queries: Seq[Query], gaps: Seq[String]) =
      VerificationMode.requireNoneSet()
      val (gap, units) = conformance.units.partition(u => knownGaps(u.sourceFile.fileName))
      (
        units.flatMap { u =>
          conformance.queries(u)((n, q) => Query(n, q, summon[Context], verifier.default(q)))
        },
        gap.map(_.sourceFile.fileName)
      )

    /** Run every query with `run`, which must not change its rows */
    def check(mode: String)(run: (Query, Context) => EngineResult): Unit =
      gaps.foreach(g => report.add(mode, g, Skipped("known gap of EngineBasicSpecTest")))
      queries.foreach { q =>
        val o = verifier.check(q.name, q.relation, q.default, () => run(q, q.ctx))(using q.ctx)
        report.add(mode, q.name, o)
      }
      finish(mode, minCompared)

    /** Each select item alone must give the column it gives together with the others */
    def decompose(): Unit =
      val mode = "decomposition"
      queries.foreach(q =>
        report.add(
          mode,
          q.name,
          Decomposition.check(q.relation, q.default, conformance)(using q.ctx)
        )
      )
      finish(mode, minDecomposed)

    private def finish(mode: String, min: Int): Unit =
      val failures = report.failures(mode)
      if failures.nonEmpty then
        fail(failures.mkString("\n"))
      // Fails when queries silently move to the skipped or empty ones
      if report.compared(mode) < min then
        fail(
          s"Only ${report.compared(mode)} queries compared, expected at least ${min}\n${report
              .summary}"
        )

    def close(): Unit =
      if opened then
        report.write()
        info(report.summary)
        conformance.close()

  end Suite

  private val tables = EngineTPCHBench.tables

  private val basic = Suite(
    "spec basic",
    EngineConformance("spec/basic", Nil, _ => ()),
    EngineBasicSpecTest.knownGaps,
    minCompared = 203,
    minDecomposed = 54,
    minSpilled = 40,
    minSpilledPastSize = 0,
    minStepped = 5
  )

  private val tpch = Suite(
    "TPC-H",
    EngineConformance(
      "spec/tpch",
      tables.map(t => s"create view ${t} as select * from 'spec/tpch/data/${t}.parquet'"),
      e =>
        tables.foreach(t =>
          e.catalog.registerParquet(t, s"spec/tpch/data/${t}.parquet", BenchmarkKeys.tpch(t))
        )
    ),
    Set.empty,
    minCompared = 24,
    minDecomposed = 17,
    minSpilled = 20,
    minSpilledPastSize = 5,
    minStepped = 5
  )

  // DuckDB's dsdgen data, generated once: not for PR runs
  private lazy val tpcds =
    val (dir, ts) = EngineTPCDSTest.prepareData(EngineTPCDSTest.scaleFactor)
    Suite(
      "TPC-DS",
      EngineConformance(
        "spec/tpcds",
        ts.map(t => s"create view ${t} as select * from '${dir}/${t}.parquet'"),
        e =>
          ts.foreach(t =>
            e.catalog.registerParquet(t, s"${dir}/${t}.parquet", BenchmarkKeys.tpcds(t))
          )
      ),
      Set.empty,
      minCompared = 85,
      minDecomposed = 43,
      minSpilled = 1,
      minSpilledPastSize = 1,
      minStepped = 40
    )

  private val suites = Seq(basic, tpch) ++ Option.when(VerificationMode.runAll)(tpcds)

  override def afterAll: Unit = suites.foreach(_.close())

  for
    s <- suites
    m <- VerificationMode.all
    // Spilling TPC-H from its first batch takes most of a minute: PR runs spill it past a size
    if VerificationMode.runAll || s.ne(tpch) || m != VerificationMode.spillFirstBatch
    // Nothing in spec/basic is large enough to spill past a size
    if s.ne(basic) || m != VerificationMode.spill
  do
    test(s"${s.name}: ${m.name}") {
      debug(m.describe)
      var spilled = 0
      var stepped = 0
      s.check(m.describe) { (q, ctx) =>
        given Context   = ctx
        val stepsBefore = JoinSteps.taken
        val result      =
          m.run(s.conformance.engine) { engine =>
            engine.runQuery(q.relation) { (op, memory) =>
              val r = EngineResult(op.schema, memory.drain(op))
              if memory.spilledBytes > 0 then
                spilled += 1
              r
            }
          }
        if JoinSteps.taken > stepsBefore then
          stepped += 1
        result
      }
      // The mode takes effect
      if m.spillThreshold.nonEmpty then
        info(s"${spilled} queries spilled")
        val min =
          if m == VerificationMode.spillFirstBatch then
            s.minSpilled
          else
            s.minSpilledPastSize
        if spilled < min then
          fail(s"Only ${spilled} queries spilled, expected at least ${min}")
      if m == VerificationMode.smallJoinSteps then
        info(s"${stepped} queries joined in several steps")
        if stepped < s.minStepped then
          fail(s"Only ${stepped} queries joined in several steps, expected ${s.minStepped}")
    }

  end for

  private lazy val layouts = VerificationMode.tpchLayouts()

  for i <- 0 until 4 do
    test(s"TPC-H over another layout (${i})") {
      val (name, catalog) = layouts(i)
      val engine          = tpch.conformance.engine.withCatalog(catalog)
      tpch.check(name)((q, ctx) => engine.execute(q.relation)(using ctx))
    }

  for
    m <- VerificationMode.all
    if m.disabled.nonEmpty
  do
    test(s"should change TPC-H plans: ${m.name}") {
      val engine  = tpch.conformance.engine
      val changed = tpch
        .queries
        .count { q =>
          given Context = q.ctx
          m.run(engine)(_.explain(q.relation)) != engine.explain(q.relation)
        }
      debug(s"${m.name} changes ${changed} plans")
      (changed >= 10) shouldBe true
    }

  test("should store TPC-H in the layouts") {
    val byName                = layouts.toMap
    def lineitem(n: String)   = byName(n).get("lineitem")
    def parts(n: String): Int =
      lineitem(n).scanSplits(ScanSpec()) match
        case Some(s) =>
          s.close()
          s.parts.size
        case None =>
          1
    (parts("small row groups") > 10) shouldBe true
    (parts("folder of files") >= 3) shouldBe true
    lineitem("batches of 61 rows").scan(ScanSpec()).forall(_.size <= 61) shouldBe true
    def hasCodes(n: String): Boolean =
      val t = lineitem(n)
      val i = t.schema.names.indexOf("l_shipmode")
      t.scan(ScanSpec(dictionaryCodes = true))
        .exists { b =>
          b.column(i) match
            case s: StrVec =>
              s.hasCodes
            case _ =>
              false
        }
    hasCodes("small row groups") shouldBe true
    hasCodes("plain strings") shouldBe false
  }

  for s <- suites do
    test(s"${s.name}: decomposition") {
      s.decompose()
    }

end VerificationModesTest

/** Compares each select item computed alone with its column of the whole query */
object Decomposition:
  import VerificationOutcome.*

  private def isUnsafe(q: Relation): Option[String] =
    var reason: Option[String] = None
    q.traverse {
      case _: Limit =>
        reason = Some("has a LIMIT")
      case _: Sample =>
        reason = Some("has a sample")
    }
    reason

  /** The query without a LIMIT at its end, whose rows any column alone could choose differently */
  private def withoutLastLimit(q: Relation): Relation =
    q match
      case l: Limit =>
        l.child
      case q: Query =>
        withoutLastLimit(q.body) match
          case c if c eq q.body =>
            q
          case c =>
            q.copy(body = c)
      case _ =>
        q

  /** A query computing some columns of the whole one, at the positions `columns` */
  private case class Part(relation: Relation, columns: Seq[Int])

  /** Whether the item decides how many rows there are, so that no item is right without it */
  private def makesRows(item: Attribute): Boolean =
    var found = false
    item.traverseExpressions { case f: FunctionApply =>
      f.base match
        case n: NameExpr if n.leafName.equalsIgnoreCase("unnest") =>
          found = true
        case _ =>
    }
    found

  private def itemCount(q: Relation): Option[Int] =
    q match
      case s: Selection =>
        Some(s.selectItems.size)
      case s: Sort =>
        itemCount(s.child)
      case q: Query =>
        itemCount(q.child)
      case _ =>
        None

  /** The query with each of its items alone (with the group keys, or the items that make rows) */
  private def parts(q: Relation): Option[Seq[Part]] =
    q match
      case p: Project if p.selectItems.forall(_.isInstanceOf[SingleColumn]) =>
        val items = p.selectItems.toIndexedSeq
        val kept  = items.indices.filter(i => makesRows(items(i)))
        Some(
          items
            .indices
            .map { i =>
              val columns = (kept :+ i).distinct.sorted
              Part(p.copy(selectItems = columns.map(items).toList), columns)
            }
            // Not the whole query, which would be compared with itself
            .filter(_.columns.size < items.size)
        )
      case a: Agg if a.selectItems.forall(_.isInstanceOf[SingleColumn]) =>
        val keys = a.keys.indices
        Some(
          a.aggExprs
            .indices
            .map(i => Part(a.copy(aggExprs = List(a.aggExprs(i))), keys :+ (a.keys.size + i)))
            .filter(_.columns.size < a.selectItems.size)
        )
      case s: Sort =>
        parts(s.child)
      case q: Query =>
        parts(q.child)
      case _ =>
        None

  def check(
      limited: Relation,
      result: Either[Throwable, EngineResult],
      conformance: EngineConformance
  )(using Context): VerificationOutcome =
    val q       = withoutLastLimit(limited)
    val default =
      if (q eq limited) || isUnsafe(q).nonEmpty || result.isLeft then
        result
      else
        ModeVerifier(conformance).default(q)
    default match
      case Left(e) =>
        ModeVerifier(conformance).failedByDefault(q, e)
      case Right(_) if conformance.determinism(q) != conformance.Determinism.Full =>
        Skipped("nondeterministic (samples, or a native function)")
      case Right(all) =>
        (isUnsafe(q), parts(q)) match
          case (Some(r), _) =>
            Skipped(r)
          case (_, None) =>
            Skipped("does not end in a projection or aggregation of single columns")
          case (_, Some(ps)) if ps.isEmpty =>
            Skipped("has no smaller part")
          case (_, Some(_)) if !itemCount(q).contains(all.schema.size) =>
            Skipped("the items are not the output columns")
          case (_, Some(_)) if all.numRows == 0 =>
            Empty
          case (_, Some(ps)) =>
            val failures = ps.flatMap { p =>
              val names = p.columns.map(all.schema(_).name).mkString(", ")
              try
                RawRows
                  .diff(
                    select(all, p.columns),
                    select(conformance.engine.execute(p.relation), p.columns.indices)
                  )
                  .map(d => s"only (${names}): ${d}")
              catch
                case e: Exception =>
                  Some(s"only (${names}): ${e}")
            }
            if failures.isEmpty then
              Compared
            else
              Failed(failures.mkString("\n"))
    end match

  end check

  private def select(r: EngineResult, columns: Seq[Int]): EngineResult = EngineResult(
    Schema(columns.map(r.schema(_)).toIndexedSeq),
    r.batches.map(_.select(columns.toArray))
  )

end Decomposition
