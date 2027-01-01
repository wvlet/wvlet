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

import wvlet.lang.engine.generated.Ran

import java.nio.file.Files
import java.nio.file.Path
import scala.jdk.CollectionConverters.*

/** One kind of finding of a run, with how many there are and the first of them */
case class SltFinding(kind: String, count: Int, example: String)

/**
  * What a run of a corpus fails on. The test asserts it, and `replay/run.py` reads it from a file,
  * so that a patch is judged by the same findings
  *
  * @param full
  *   whether the whole corpus ran. Then the ceilings are exact, and each folder needs a floor
  * @param maxRejected
  *   the most queries that the engine may reject
  */
class SltVerdict(
    report: SltReport,
    floors: Map[String, Int],
    ceilings: Option[Map[String, Int]],
    known: List[SltKnown.Entry],
    full: Boolean = false,
    maxRejected: Option[Int] = None
):
  val unfinished: List[String] = report.unfinished.toList

  /** Differences nobody accepted */
  val failures: List[SltResult] = report.failures.sortBy(r => (r.file, r.line)).toList
  val below: List[String]       = SltFloors.below(report.compared, floors)

  /** A corpus without ceilings lists its differences one by one */
  val above: List[String] = ceilings.toList.flatMap(c => SltFloors.above(report.accepted, c))

  /** An accepted difference that is gone could come back unseen */
  val belowCeiling: List[String] =
    if full then
      ceilings.toList.flatMap(c => SltFloors.belowCeiling(report.accepted, c))
    else
      Nil

  /** Folders in which all queries could stop working unseen */
  val withoutFloor: List[String] =
    if full then
      report.compared.filter(_._2 > 0).keySet.diff(floors.keySet).toList.sorted
    else
      Nil

  val moreRejected: List[String] =
    maxRejected
      .filter(report.rejected > _)
      .map(n => s"${report.rejected} queries are rejected, more than ${n}")
      .toList

  private val seen         = report.differenceCounts
  val unlike: List[String] = SltKnown.unlike(known, seen)

  /**
    * The kinds are read by `replay/run.py`: "new", "unknown", "more", and "gone", each followed by
    * ": " and the outcome's label, "above the ceiling", "below the ceiling", "below the floor",
    * "without a floor", "more rejected", "nothing compared", and "unfinished"
    */
  def findings: List[SltFinding] =
    def found[A](kind: String, all: Seq[A])(example: A => String): Option[SltFinding] = all
      .headOption
      .map(a => SltFinding(kind, all.size, example(a)))
    def listed(kind: String)(p: SltKnown.Entry => Boolean) = known
      .filter(p)
      .groupBy(_.label)
      .toList
      .sortBy(_._1)
      .flatMap((label, es) => found(s"${kind}: ${label}", es)(e => s"${e.file}:${e.line}"))
    def times(e: SltKnown.Entry) = seen.getOrElse(e.place, 0)

    val fresh = failures
      .groupBy(r =>
        if SltVerdict.undecided(r.outcome) then
          s"unknown: ${r.outcome.label}"
        else
          s"new: ${r.outcome.label}"
      )
      .toList
      .sortBy(_._1)
      .flatMap { (kind, rs) =>
        found(kind, rs)(r => s"${r.file}:${r.line}: ${r.outcome.detail}\n${r.sql}")
      }
    fresh ++ listed("more")(e => times(e) > e.count) ++ listed("gone")(e => times(e) < e.count) ++
      found("above the ceiling", above)(identity) ++
      found("below the ceiling", belowCeiling)(identity) ++
      found("below the floor", below)(identity) ++
      found("without a floor", withoutFloor)(identity) ++
      found("more rejected", moreRejected)(identity) ++
      found("nothing compared", below.filter(_ => report.compared.values.sum == 0).take(1))(
        identity
      ) ++ found("unfinished", unfinished)(identity)

  end findings

  /** Ends with a line "end", so that a file without it is of a run that was cut off */
  def write(path: Path): Unit =
    val lines = findings.map(f =>
      val text = f.example.replaceAll("(?U)[\\s\\p{Cntrl}]+", " ")
      // Not between the halves of a character, which can't be written
      val end = text.offsetByCodePoints(0, math.min(text.codePointCount(0, text.length), 1500))
      s"${f.kind}\t${f.count}\t${text.substring(0, end)}"
    )
    Files.createDirectories(path.getParent)
    Files.write(path, (lines :+ "end").asJava)

end SltVerdict

object SltVerdict:
  /**
    * The engine's result isn't the file's, and DuckDB didn't answer, so that no accepted difference
    * could be recognized
    */
  def undecided(o: SltOutcome): Boolean =
    o match
      case SltOutcome.Differs(m) =>
        m.startsWith("not known: ") || m.endsWith(s"; DuckDB: ${Ran.TimedOut}")
      case SltOutcome.OtherClass(m) =>
        m.endsWith(s". DuckDB: ${Ran.TimedOut}")
      case _ =>
        false
