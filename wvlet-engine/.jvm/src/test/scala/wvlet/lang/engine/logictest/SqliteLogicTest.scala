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

import wvlet.uni.test.TestTag
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path

/**
  * Runs SQLite's sqllogictest files (design/testing.md). PRs run the records under
  * src/test/resources; `WVLET_SLT_FULL=1` downloads the corpus and runs all of it, and
  * `WVLET_SLT_REPLAY=<file>:<line>` runs one query
  */
class SqliteLogicTest
    extends SqliteLogicSuite(
      SqliteDialect,
      full = (SltFloors.sqlite, SltFloors.sqliteAccepted),
      sample = (SltFloors.sqliteSample, SltFloors.sqliteSampleAccepted)
    )

/** The same files, with each query converted to Wvlet ([[SqliteFlowDialect]]) */
class SqliteFlowLogicTest
    extends SqliteLogicSuite(
      SqliteFlowDialect,
      full = (SltFloors.sqliteFlow, SltFloors.sqliteFlowAccepted),
      sample = (SltFloors.sqliteFlowSample, SltFloors.sqliteFlowSampleAccepted),
      tags = Seq(TestTag.Integration)
    )

/** The floors and the ceilings of the whole corpus and of the sample */
abstract class SqliteLogicSuite(
    dialect: SltDialect,
    full: (Map[String, Int], Map[String, Int]),
    sample: (Map[String, Int], Map[String, Int]),
    tags: Seq[TestTag] = Nil
) extends UniTest:
  SltDialect.silence()

  private val runsFull = sys.env.get("WVLET_SLT_FULL").contains("1")
  private val replay   = sys.env.get("WVLET_SLT_REPLAY")
  private val out      = Path.of("target/logic-tests")

  test("return the rows that SQLite's files expect", tags*) {
    if replay.isDefined then
      skip("replaying one query")
    val report =
      if runsFull then
        SltWorker.run(
          SltCorpus.sqlite(),
          dialect,
          sys.env.get("WVLET_SLT_WORKERS").map(_.toInt).getOrElse(4),
          out.resolve(dialect.name)
        )
      else
        SltFiles(SltCorpus.sqliteSample, dialect.suffixes).run(dialect)
    val text = report.summary(r =>
      val mode =
        if runsFull then
          "WVLET_SLT_FULL=1 "
        else
          ""
      s"""${mode}WVLET_SLT_REPLAY=${r.file}:${r.line} ./sbt "engineJVM/testOnly *.${getClass
          .getSimpleName}""""
    )
    Files.createDirectories(out)
    Files.writeString(out.resolve(s"${dialect.name}.txt"), text)
    info(text.linesIterator.take(30).mkString("\n"))
    val (floors, ceilings) =
      if runsFull then
        full
      else
        sample
    val verdict = SltVerdict(
      report,
      floors,
      Some(ceilings),
      Nil,
      runsFull,
      Option.when(runsFull)(SltFloors.sqliteRejected)
    )
    verdict.write(out.resolve(s"${dialect.name}-verdict.tsv"))
    // Before the floors, which a missing share would fail with a less useful message
    verdict.unfinished shouldBe Nil
    if verdict.failures.nonEmpty then
      fail(text.substring(text.lastIndexOf(s"\n${report.failures.size} failures")))
    // The first only go up, the second only down
    verdict.below shouldBe Nil
    verdict.above shouldBe Nil
    verdict.belowCeiling shouldBe Nil
    verdict.moreRejected shouldBe Nil
  }

  test("replay one query") {
    replay match
      case Some(list) =>
        val root =
          if runsFull then
            SltCorpus.sqlite()
          else
            SltCorpus.sqliteSample
        val files = SltFiles(root, dialect.suffixes)
        // A comma-separated list replays several queries in one run
        for at <- list.split(",").map(_.trim).filter(_.nonEmpty) do
          val (file, line) = (at.substring(0, at.lastIndexOf(':')), at.split(":").last.toInt)
          val name         = files.names.find(_.stripSuffix(".gz") == file).get
          var found        = 0
          SltRunner(dialect).run(file, files.text(name), Some(line)) { r =>
            found += 1
            info(s"${at}: ${r.outcome.label}: ${r.outcome.detail}\n${r.sql}")
          }
          found shouldBe 1
      case None =>
        skip("WVLET_SLT_REPLAY isn't set")
  }

end SqliteLogicSuite
