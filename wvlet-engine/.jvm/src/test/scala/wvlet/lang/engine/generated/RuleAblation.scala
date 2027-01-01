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

import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.uni.test.fuzz.Reduce
import wvlet.uni.test.result.ResultCompare
import wvlet.uni.test.result.ResultCompareConfig

import java.nio.file.Files
import java.nio.file.Path

/** What turning off the rules that fired on a query established */
enum AblationOutcome(val label: String):
  /** The same rows; `rules` fired */
  case Holds(rules: Seq[String])     extends AblationOutcome("holds")
  case NoRuleFired                   extends AblationOutcome("no rule fired")
  case NotApplicable(reason: String) extends AblationOutcome("not applicable")

  /** The query fails with every rule on: `GeneratedQueryTest` judges that */
  case Fails(message: String) extends AblationOutcome("fails with the rules on")

  /** The query runs with the rules on, but not with the fired rules off */
  case ReferenceFails(message: String) extends AblationOutcome("fails with the fired rules off")

  /**
    * Other rows with the fired rules off. `culprit` is the smallest set of rules whose turning off
    * changes the rows, and `wrong` says which side differs from DuckDB
    */
  case Differs(message: String, culprit: Seq[String], wrong: String)
      extends AblationOutcome("rows differ")

  def isFailure: Boolean =
    this match
      case _: Differs | _: ReferenceFails =>
        true
      case _ =>
        false

/**
  * Optimizer-rule ablation: a query must return the same rows with every rule on and with the rules
  * that fired on its plan turned off (two runs per query, not one per rule). A rule that needs a
  * turned-off rule ("Needs `x`" in `OptimizerOptions.scala`) is turned off too
  */
object RuleAblation:

  /** The optimizations each optimization needs, from the Scaladoc of `OptimizerOptions.scala` */
  lazy val needs: Map[String, Set[String]] =
    val path = Path.of("wvlet-engine/src/main/scala/wvlet/lang/engine/plan/OptimizerOptions.scala")
    val caseLine     = """\s*case \w+ extends Optimization\("(\w+)"\)""".r
    val needed       = """(?i)needs ((?:`\w+`(?:,\s*|\s+and\s+|\s+or\s+)?)+)""".r
    val whichItNeeds = """`(\w+)` \(which it needs\)""".r
    val onlyWith     = """(?i)only with `(\w+)`""".r
    var doc          = StringBuilder()
    val out          = Map.newBuilder[String, Set[String]]
    Files
      .readAllLines(path)
      .forEach { line =>
        line match
          case caseLine(name) =>
            val text = doc.toString.replaceAll("\\s+", " ")
            val ns   = (
              needed
                .findAllMatchIn(text)
                .flatMap(m => """`(\w+)`""".r.findAllMatchIn(m.group(1)).map(_.group(1))) ++
                whichItNeeds.findAllMatchIn(text).map(_.group(1)) ++
                onlyWith.findAllMatchIn(text).map(_.group(1))
            ).toSet
            if ns.nonEmpty then
              out += name -> ns
            doc = StringBuilder()
          case l if l.trim.startsWith("/**") =>
            doc = StringBuilder(l)
          case l if l.trim.startsWith("*") =>
            doc.append(" ").append(l.trim.stripPrefix("*"))
          case _ =>
      }
    out.result()

  end needs

  /** `rules` and every rule that needs one of them, at any depth */
  def closure(rules: Set[String]): Set[String] =
    val more =
      needs
        .collect {
          case (r, ns) if !rules(r) && ns.exists(rules) =>
            r
        }
        .toSet
    if more.isEmpty then
      rules
    else
      closure(rules ++ more)

  // Two plans may add doubles in another order
  private val config = ResultCompareConfig()

  /** How the rows of `a` differ from those of `b`, in the order of the query's ORDER BY */
  private def diff(q: Query, a: Rows, b: Rows): Option[String] =
    val order = q.order.map(k => q.outputs.indexWhere(_.name == k.column))
    ResultCompare.diff(
      a.rows,
      b.rows,
      if order.isEmpty then
        config
      else
        config.withOrderedBy[Seq[Any]](DifferentialRunner.orderKey(order))
    )

  /** `reference` changes the query that runs without the rules: a test plants a fault with it */
  def check(
      runner: DifferentialRunner,
      q: Query,
      route: Route,
      storage: Storage,
      reference: Query => Query = identity
  ): AblationOutcome =
    if q.limit.nonEmpty then
      // Without a total order, LIMIT may keep other rows under another plan
      AblationOutcome.NotApplicable("limit")
    else
      runner.firedRules(q, route, storage) match
        case Left(m) =>
          AblationOutcome.Fails(m)
        case Right(fired) if fired.keys.flatMap(Optimization.fromName).isEmpty =>
          AblationOutcome.NoRuleFired
        case Right(fired) =>
          val rules = fired.keys.filter(Optimization.fromName(_).nonEmpty).toIndexedSeq.sorted
          def ran(rs: Iterable[String]): Ran =
            val off = runner
              .defaultOptimizer
              .withDisabled(closure(rs.toSet).toSeq.flatMap(Optimization.fromName)*)
            runner.withOptimizer(off)(runner.run(reference(q), route, storage))
          (runner.run(q, route, storage), ran(rules)) match
            case (Ran.Ok(on), Ran.Ok(off)) =>
              diff(q, off, on) match
                case None =>
                  AblationOutcome.Holds(rules)
                case Some(m) =>
                  val culprit = Reduce.ddmin[String](
                    rules,
                    rs =>
                      ran(rs) match
                        case Ran.Ok(r) =>
                          diff(q, r, on).nonEmpty
                        case _ =>
                          false
                    ,
                    50
                  )
                  def differs(x: Rows, d: Ran): Boolean =
                    DifferentialRunner.outcome(q, d, Ran.Ok(x), Some(route)).isFailure
                  val d     = runner.onDuckDB(q)
                  val wrong =
                    d match
                      case Ran.Ok(_) =>
                        (differs(on, d), differs(off, d)) match
                          case (true, false) =>
                            "with the rules on"
                          case (false, true) =>
                            "with the rules off"
                          case _ =>
                            "both differ from DuckDB"
                      case _ =>
                        "DuckDB fails"
                  AblationOutcome.Differs(m, culprit, wrong)
            case (Ran.Ok(_), Ran.TimedOut) =>
              // Without the rules, a query may only be slower
              AblationOutcome.NotApplicable("timed out with the rules off")
            case (Ran.Ok(_), Ran.Failed(_, _)) if q.mayFail =>
              // The rules may keep a value the query fails on from being read
              AblationOutcome.NotApplicable("may fail on a value")
            case (Ran.Ok(_), Ran.Failed(m, _)) =>
              AblationOutcome.ReferenceFails(m)
            case (Ran.Ok(_), other) =>
              AblationOutcome.ReferenceFails(other.toString)
            case (Ran.Failed(m, _), _) =>
              AblationOutcome.Fails(m)
            case (other, _) =>
              AblationOutcome.Fails(other.toString)
          end match

end RuleAblation
