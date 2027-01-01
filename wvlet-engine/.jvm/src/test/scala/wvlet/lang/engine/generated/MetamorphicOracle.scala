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

import wvlet.uni.test.result.ResultCompare
import wvlet.uni.test.result.ResultCompareConfig

/**
  * Oracles that check one engine against itself, so they also work where DuckDB can't be the
  * reference (SQLancer's TLP and NoREC, ported to generated queries):
  *
  *   - TLP (ternary logic partitioning): a query without its filter `p` returns the rows of `where
  *     p`, `where not p`, and `where p is null` together
  *   - NoREC: `count(*)` of `where p` equals the number of rows whose projected `p` is true, which
  *     no optimizer rewrite of a filter can reach
  */
enum MetamorphicOracle(val label: String):
  case Tlp   extends MetamorphicOracle("TLP")
  case NoRec extends MetamorphicOracle("NoREC")

/** What checking one query with a [[MetamorphicOracle]] established */
enum MetamorphicOutcome(val label: String):
  case Holds extends MetamorphicOutcome("holds")

  /** The query has no filter to partition, or a form the oracle doesn't hold for */
  case NotApplicable(reason: String) extends MetamorphicOutcome("not applicable")

  /** A part timed out, has no form on the route, or fails for a reason that `outcome` excuses */
  case PartFails(message: String) extends MetamorphicOutcome("a part fails")

  /** A part fails on the engine, and runs on DuckDB */
  case EngineFails(message: String) extends MetamorphicOutcome("a part fails on the engine only")

  /** DuckDB breaks the relation too: the query is outside what the oracle can judge */
  case OracleUnsound(message: String) extends MetamorphicOutcome("DuckDB breaks it too")
  case Violated(message: String)      extends MetamorphicOutcome("violated")

  def isFailure: Boolean =
    this match
      case _: Violated | _: EngineFails =>
        true
      case _ =>
        false

  /** Reduction keeps to failures of one signature */
  def signature: String =
    this match
      case EngineFails(m) =>
        Outcome.OneSideFails("Wvlet", m).signature
      case o =>
        o.label

end MetamorphicOutcome

object MetamorphicOracle:
  /** The parts of a query whose rows must agree, as (whole, parts) */
  case class Parts(whole: Query, parts: List[Query])

  /**
    * The TLP parts of `q`, partitioned on its filter. Only plain selections: windows, aggregates,
    * and LIMIT see the set of rows, not each row
    */
  def tlp(q: Query): Either[String, Parts] =
    (q.where, q.body) match
      case (None, _) =>
        Left("no filter")
      case (_, _) if q.limit.nonEmpty =>
        Left("limit")
      case (Some(p), b @ Body.Select(items, _)) if items.forall((_, e) => rowWise(e)) =>
        val whole = q.copy(where = None, order = Nil)
        Right(
          Parts(
            whole,
            List(Some(p), Some(E.Not(p)), Some(E.IsNull(p, negate = false))).map(w =>
              whole.copy(where = w)
            )
          )
        )
      case (_, Body.Select(_, _)) =>
        Left("window or aggregate item")
      case _ =>
        Left("not a selection")

  /** The NoREC pair of `q`: the count of its filtered rows, and its filter as a column */
  def noRec(q: Query): Either[String, Parts] =
    q.where match
      case None =>
        Left("no filter")
      case Some(p) =>
        val count = Body.Aggregate(Nil, List("n" -> Agg("count", None, false, T.Int64)), None)
        Right(
          Parts(
            Query(q.from, Some(p), count),
            List(Query(q.from, None, Body.Select(List("p" -> p), distinct = false)))
          )
        )

  /** Whether the expression depends on its row only, not on the set of rows */
  private def rowWise(e: E): Boolean =
    var ok = true
    e.foreach {
      case _: E.Window | _: E.Aggregated =>
        ok = false
      case _ =>
    }
    ok

  // Separate plans may add doubles in another order, as in GeneratedQueryTest
  private val config = ResultCompareConfig().withAbsTolerance(0.0).withRelTolerance(1e-9)

  /** The rows of the parts together, without duplicates if the query is DISTINCT */
  private def union(q: Query, parts: Seq[Seq[Seq[Any]]]): Seq[Seq[Any]] =
    val all = parts.flatten
    q.body match
      case Body.Select(_, true) =>
        // -0.0 and 0.0 are one value to DISTINCT
        all.distinctBy(
          _.map {
            case d: Double if d == 0.0 =>
              0.0
            case v =>
              v
          }
        )
      case _ =>
        all

  /** Whether the results satisfy the oracle's relation, or how they break it */
  def relation(oracle: MetamorphicOracle, q: Query, whole: Rows, parts: Seq[Rows]): Option[String] =
    oracle match
      case Tlp =>
        ResultCompare.diff(union(q, parts.map(_.rows)), whole.rows, config)
      case NoRec =>
        val counted  = whole.rows.headOption.flatMap(_.headOption)
        val trueRows = parts.head.rows.count(_.headOption.contains("boolean true"))
        val expected = ("exact", trueRows.toString, "integer")
        Option.when(counted != Some(expected))(
          s"count(*) where p is ${counted.getOrElse("missing")}, but p is true on ${trueRows} rows"
        )

  /** Check `q` with `oracle` on the engine by `route`, and on DuckDB where it breaks */
  def check(
      runner: DifferentialRunner,
      oracle: MetamorphicOracle,
      q: Query,
      route: Route,
      storage: Storage
  ): MetamorphicOutcome =
    val parts =
      oracle match
        case Tlp =>
          tlp(q)
        case NoRec =>
          noRec(q)
    parts match
      case Left(reason) =>
        MetamorphicOutcome.NotApplicable(reason)
      case Right(Parts(whole, ps)) if !(whole +: ps).forall(_.isValid) =>
        MetamorphicOutcome.NotApplicable("invalid part")
      case Right(Parts(whole, ps)) =>
        def results(run: Query => Ran): Either[Seq[(Query, Ran)], (Rows, Seq[Rows])] =
          val all    = (whole +: ps).map(p => p -> run(p))
          val failed = all.filterNot(_._2.isInstanceOf[Ran.Ok])
          if failed.nonEmpty then
            Left(failed)
          else
            val rows = all.collect { case (_, Ran.Ok(r)) =>
              r
            }
            Right((rows.head, rows.tail))
        def message(failed: Seq[(Query, Ran)]): String =
          failed.head._2 match
            case Ran.Failed(m, _) =>
              m
            case Ran.NotExpressible(r) =>
              s"no form: ${r}"
            case _ =>
              "timed out"
        results(runner.run(_, route, storage)) match
          case Left(failed) =>
            failed
              .iterator
              .collect { case (part, _: Ran.Failed) =>
                runner.compare(part, route, storage)
              }
              .collectFirst { case Outcome.OneSideFails("Wvlet", m) =>
                MetamorphicOutcome.EngineFails(m)
              }
              .getOrElse(MetamorphicOutcome.PartFails(message(failed)))
          case Right((w, rs)) =>
            relation(oracle, q, w, rs) match
              case None =>
                MetamorphicOutcome.Holds
              case Some(diff) =>
                // DuckDB, with the same parts, tells a broken oracle from a broken engine
                results(runner.onDuckDB) match
                  case Right((dw, drs)) if relation(oracle, q, dw, drs).isEmpty =>
                    MetamorphicOutcome.Violated(diff)
                  case Right(_) =>
                    MetamorphicOutcome.OracleUnsound(diff)
                  case Left(failed) =>
                    MetamorphicOutcome.OracleUnsound(s"DuckDB: ${message(failed)}")
    end match

  end check

end MetamorphicOracle
