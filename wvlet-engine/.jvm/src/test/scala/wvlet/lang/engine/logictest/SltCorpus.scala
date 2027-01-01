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

/** Where the files come from. Commits are pinned, and git checks what it fetches by its hash */
object SltCorpus:
  private val SqliteRepo   = "https://github.com/apache/datafusion-testing.git"
  private val SqliteCommit = "64e2529880aeefb81844ea0de26548332086379d"

  // The commit of v2.0.1, the version of duckdb_jdbc: the files and the DuckDB they run on agree
  private val DuckDBRepo   = "https://github.com/duckdb/duckdb.git"
  private val DuckDBCommit = "8d78114e90a53823803660bf821f6073ac87da8c"

  private val resources = Path.of("wvlet-engine/.jvm/src/test/resources/logic-tests")

  /** The records that pull requests run, see README.md beside them */
  val sqliteSample: Path = resources.resolve("sqlite")

  /** The whole corpus, fetched once. `WVLET_SLT_SQLITE` names a folder that has it */
  def sqlite(): Path =
    sys.env.get("WVLET_SLT_SQLITE") match
      case Some(dir) =>
        Path.of(dir)
      case None =>
        fetch("sqlite", SqliteRepo, SqliteCommit).resolve("data/sqlite")

  /** Files that pull requests run */
  val duckdbSample: Path = resources.resolve("duckdb")

  /** `WVLET_SLT_DUCKDB` names a folder that has test/sql of the pinned commit */
  def duckdb(): Path =
    sys.env.get("WVLET_SLT_DUCKDB") match
      case Some(dir) =>
        Path.of(dir)
      case None =>
        fetch("duckdb", DuckDBRepo, DuckDBCommit, Some("/test/sql/")).resolve("test/sql")

  /** `only` keeps git from fetching the other files of a large repository */
  private def fetch(name: String, repo: String, commit: String, only: Option[String] = None): Path =
    val dir  = Path.of("target/logic-tests/corpora").resolve(s"${name}-${commit.take(10)}")
    val done = dir.resolve(".fetched")
    if !Files.exists(done) then
      Files.createDirectories(dir)
      git(dir, "init", "-q")
      val filter =
        only match
          case Some(path) =>
            git(dir, "sparse-checkout", "set", "--no-cone", path)
            List("--filter=blob:none")
          case None =>
            Nil
      git(dir, ("fetch" :: "-q" :: "--depth" :: "1" :: filter ::: List(repo, commit))*)
      git(dir, "-c", "advice.detachedHead=false", "checkout", "-q", "--force", commit)
      Files.writeString(done, commit)
    dir

  private def git(dir: Path, args: String*): Unit =
    val command = "git" +: args
    val code    = ProcessBuilder(command*).directory(dir.toFile).inheritIO().start().waitFor()
    if code != 0 then
      throw IllegalStateException(s"${command.mkString(" ")} failed with ${code}")

end SltCorpus

/**
  * The numbers of compared queries per folder of a corpus, and of accepted differences. What
  * DuckDB's files accept is in [[SltKnown]]
  */
object SltFloors:
  // Of the whole corpus, measured by logic-tests.yml
  val sqlite: Map[String, Int] = Map(
    "."                    -> 6157,
    "index/between"        -> 80390,
    "index/commute"        -> 336384,
    "index/in"             -> 79495,
    "index/orderby"        -> 226140,
    "index/orderby_nosort" -> 263970,
    "index/random"         -> 37315,
    "index/view"           -> 25440,
    "random/aggregates"    -> 854692,
    "random/expr"          -> 900139,
    "random/groupby"       -> 109174,
    "random/select"        -> 1034817
  )

  val sqliteAccepted: Map[String, Int] = Map(
    "the file follows another rule"           -> 453897,
    "a cast to integer truncates in the file" -> 1,
    "INT overflow"                            -> 2
  )

  /**
    * Ceilings of the queries that the engine rejects in a whole corpus. Where the engine returns no
    * rows, or only NULLs, no floor counts the query
    */
  val sqliteRejected = 49
  val duckdbRejected = 16471

  val sqliteSample: Map[String, Int] = Map(
    "."                    -> 1266,
    "index/between"        -> 290,
    "index/commute"        -> 280,
    "index/in"             -> 150,
    "index/orderby"        -> 280,
    "index/orderby_nosort" -> 180,
    "index/random"         -> 60,
    "index/view"           -> 200,
    "random/aggregates"    -> 849,
    "random/expr"          -> 959,
    "random/groupby"       -> 577,
    "random/select"        -> 563
  )

  val sqliteSampleAccepted: Map[String, Int] = Map("the file follows another rule" -> 429)

  // Converting to Wvlet loses no query, of the sample or of the whole corpus
  val sqliteFlow: Map[String, Int]               = sqlite
  val sqliteFlowAccepted: Map[String, Int]       = sqliteAccepted
  val sqliteFlowSample: Map[String, Int]         = sqliteSample
  val sqliteFlowSampleAccepted: Map[String, Int] = sqliteSampleAccepted

  // DuckDB's corpus has too many folders for a list here
  private lazy val duckdbFloors: List[List[String]] =
    Files
      .readString(Path.of("wvlet-engine/.jvm/src/test/resources/logic-tests/duckdb-floors.tsv"))
      .linesIterator
      .filterNot(_.startsWith("#"))
      .map(_.split("\t").toList)
      .map {
        case row @ (("full" | "sample") :: _ :: n :: Nil) if n.toIntOption.isDefined =>
          row
        case other =>
          throw IllegalArgumentException(s"Not a floor: ${other}")
      }
      .toList

  private def duckdbFloors(run: String): Map[String, Int] =
    duckdbFloors
      .collect { case `run` :: folder :: n :: Nil =>
        folder -> n.toInt
      }
      .toMap

  def duckdb: Map[String, Int]       = duckdbFloors("full")
  def duckdbSample: Map[String, Int] = duckdbFloors("sample")

  def below(actual: Map[String, Int], floors: Map[String, Int]): List[String] = floors
    .toList
    .sorted
    .collect {
      case (k, n) if actual.getOrElse(k, 0) < n =>
        s"${k}: ${actual.getOrElse(k, 0)} compared, fewer than ${n}"
    }

  def above(actual: Map[String, Int], ceilings: Map[String, Int]): List[String] = actual
    .toList
    .sorted
    .collect {
      case (k, n) if n > ceilings.getOrElse(k, 0) =>
        s"${k}: ${n} accepted differences, more than ${ceilings.getOrElse(k, 0)}"
    }

  def belowCeiling(actual: Map[String, Int], ceilings: Map[String, Int]): List[String] = ceilings
    .toList
    .sorted
    .collect {
      case (k, n) if actual.getOrElse(k, 0) < n =>
        s"${k}: ${actual.getOrElse(k, 0)} accepted differences, fewer than ${n}"
    }

end SltFloors
