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

import java.nio.file.Files
import java.nio.file.Path
import scala.jdk.CollectionConverters.*

/** One kind of finding of a run, with how many there are and the first of them */
case class SltFinding(kind: String, count: Int, example: String)

/**
  * What a run of a corpus fails on. The test asserts it, and `replay/run.py` reads it from a file,
  * so that a patch is judged by the same findings
  */
class SltVerdict(
    report: SltReport,
    floors: Map[String, Int],
    ceilings: Option[Map[String, Int]],
    known: List[SltKnown.Entry]
):
  val unfinished: List[String] = report.unfinished.toList

  /** Differences nobody accepted */
  val failures: List[SltResult] = report.failures.sortBy(r => (r.file, r.line)).toList
  val below: List[String]       = SltFloors.below(report.compared, floors)

  /** A corpus without ceilings lists its differences one by one */
  val above: List[String] = ceilings.toList.flatMap(c => SltFloors.above(report.accepted, c))

  private val seen         = report.differenceCounts
  val unlike: List[String] = SltKnown.unlike(known, seen)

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
      .groupBy(_.outcome.label)
      .toList
      .sortBy(_._1)
      .flatMap { (label, rs) =>
        found(s"new: ${label}", rs)(r => s"${r.file}:${r.line}: ${r.outcome.detail}\n${r.sql}")
      }
    fresh ++ listed("more")(e => times(e) > e.count) ++ listed("gone")(e => times(e) < e.count) ++
      found("above the ceiling", above)(identity) ++ found("below the floor", below)(identity) ++
      found("unfinished", unfinished)(identity)

  end findings

  /** Ends with a line "end", so that a file without it is of a run that was cut off */
  def write(path: Path): Unit =
    val lines = findings.map(f =>
      s"${f.kind}\t${f.count}\t${f.example.take(1500).replaceAll("\\s+", " ")}"
    )
    Files.createDirectories(path.getParent)
    Files.write(path, (lines :+ "end").asJava)

end SltVerdict
