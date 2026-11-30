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
  case class Entry(cause: String, file: String, line: Int, label: String, key: String, count: Int)

  private val path = Path.of("wvlet-engine/.jvm/src/test/resources/logic-tests/duckdb-known.tsv")

  lazy val entries: List[Entry] = read(path)

  private lazy val causes: Map[(String, Int, String, String), String] =
    entries.map(e => (e.file, e.line, e.label, e.key) -> e.cause).toMap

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

  /** How often each cause may be seen in the files that ran */
  def ceilings(files: String => Boolean): Map[String, Int] =
    entries.filter(e => files(e.file)).groupMapReduce(_.cause)(_.count)(_ + _)

end SltKnown
