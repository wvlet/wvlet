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

import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path

/**
  * Runs SQLite's sqllogictest files (design/testing.md). PRs run the records under
  * src/test/resources; `WVLET_SLT_FULL=1` downloads the corpus and runs all of it, and
  * `WVLET_SLT_REPLAY=<file>:<line>` runs one query
  */
class SqliteLogicTest extends UniTest:
  SltDialect.silence()

  private val full   = sys.env.get("WVLET_SLT_FULL").contains("1")
  private val replay = sys.env.get("WVLET_SLT_REPLAY")
  private val out    = Path.of("target/logic-tests")

  test("return the rows that SQLite's files expect") {
    if replay.isDefined then
      skip("replaying one query")
    val report =
      if full then
        SltWorker.run(
          SltCorpus.sqlite(),
          SqliteDialect,
          sys.env.get("WVLET_SLT_WORKERS").map(_.toInt).getOrElse(4),
          out.resolve("sqlite")
        )
      else
        SltFiles(SltCorpus.sqliteSample, SqliteDialect.suffixes).run(SqliteDialect)
    val text = report.summary(r =>
      val mode =
        if full then
          "WVLET_SLT_FULL=1 "
        else
          ""
      s"""${mode}WVLET_SLT_REPLAY=${r.file}:${r.line} ./sbt "engineJVM/testOnly *SqliteLogicTest""""
    )
    Files.createDirectories(out)
    Files.writeString(out.resolve("sqlite.txt"), text)
    info(text.linesIterator.take(30).mkString("\n"))
    // Before the floors, which a missing share would fail with a less useful message
    report.unfinished.toList shouldBe Nil
    if report.failures.nonEmpty then
      fail(text.substring(text.lastIndexOf(s"\n${report.failures.size} failures")))
    val (floors, ceilings) =
      if full then
        (SltFloors.sqlite, SltFloors.sqliteAccepted)
      else
        (SltFloors.sqliteSample, SltFloors.sqliteSampleAccepted)
    // The first only go up, the second only down
    SltFloors.below(report.compared, floors) shouldBe Nil
    SltFloors.above(report.accepted, ceilings) shouldBe Nil
  }

  test("replay one query") {
    replay match
      case Some(at) =>
        val (file, line) = (at.substring(0, at.lastIndexOf(':')), at.split(":").last.toInt)
        val root         =
          if full then
            SltCorpus.sqlite()
          else
            SltCorpus.sqliteSample
        val files = SltFiles(root, SqliteDialect.suffixes)
        val name  = files.names.find(_.stripSuffix(".gz") == file).get
        var found = 0
        SltRunner(SqliteDialect).run(file, files.text(name), Some(line)) { r =>
          found += 1
          println(s"${at}: ${r.outcome.label}: ${r.outcome.detail}\n${r.sql}")
        }
        found shouldBe 1
      case None =>
        skip("WVLET_SLT_REPLAY isn't set")
  }

end SqliteLogicTest
