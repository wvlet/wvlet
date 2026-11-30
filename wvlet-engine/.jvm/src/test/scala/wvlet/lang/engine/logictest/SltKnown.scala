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

/**
  * The differences of DuckDB's files that don't fail, one line per query and result, with the cause
  * it was sorted by: a difference that changes in any way is a new one. Entries are added only with
  * the maintainer's approval, and go with the fix of their cause: one that isn't seen any more
  * fails
  */
object SltKnown:
  case class Entry(cause: String, file: String, line: Int, label: String, key: String, count: Int):
    def place: (String, Int, String, String) = (file, line, label, key)

  private val path = Path.of("wvlet-engine/.jvm/src/test/resources/logic-tests/duckdb-known.tsv")

  lazy val entries: List[Entry] = read(path)

  private lazy val causes: Map[(String, Int, String, String), String] =
    entries.map(e => e.place -> e.cause).toMap

  def read(path: Path): List[Entry] = Files
    .readAllLines(path)
    .asScala
    .toList
    .filterNot(l => l.isEmpty || l.startsWith("#"))
    .map(_.split("\t").toList)
    .map {
      case cause :: file :: line :: label :: key :: count :: Nil =>
        Entry(cause, file, line.toInt, label, key, count.toInt)
      case other =>
        throw IllegalArgumentException(s"Not an entry: ${other}")
    }

  /** Whether the differences of a file are listed here */
  def lists(file: String): Boolean = file.endsWith(".test")

  /** The query and its result, so that a line in a loop has one entry per result */
  def key(r: SltResult): String = SltRunner.md5(Seq(r.sql, r.outcome.detail)).take(12)

  def causeOf(r: SltResult): Option[String] = causes.get((r.file, r.line, r.outcome.label, key(r)))

  /** What a run saw more or less often than the list says, entry by entry */
  def unlike(entries: List[Entry], seen: Map[(String, Int, String, String), Int]): List[String] =
    val twice = entries.groupBy(_.place).filter(_._2.size > 1).keys.map(p => s"listed twice: ${p}")
    val known = entries.map(e => e.place -> e.count).toMap
    val other = (known.keySet ++ seen.keySet)
      .toList
      .filter(p => known.getOrElse(p, 0) != seen.getOrElse(p, 0))
      .map(p => s"${p}: ${known.getOrElse(p, 0)} listed, ${seen.getOrElse(p, 0)} seen")
    (twice.toList ++ other).sorted

end SltKnown
