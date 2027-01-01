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
  * Runs DuckDB's sqllogictest files (design/testing.md). PRs run the files under
  * src/test/resources; `WVLET_SLT_FULL=1` fetches the corpus and runs all of it, and
  * `WVLET_SLT_REPLAY=<file>:<line>` runs one query
  */
class DuckDBLogicTest extends UniTest:
  SltDialect.silence()

  private val full   = sys.env.get("WVLET_SLT_FULL").contains("1")
  private val replay = sys.env.get("WVLET_SLT_REPLAY")
  private val out    = Path.of("target/logic-tests")

  private def root: Path =
    if full then
      SltCorpus.duckdb()
    else
      SltCorpus.duckdbSample

  test("return the rows that DuckDB's files expect") {
    if replay.isDefined then
      skip("replaying one query")
    val files = SltFiles(root, DuckDBDialect.suffixes)
    // In JVMs of its own, the sample too: what others in this one left of the heap, and the code the
    // JIT compiled for this corpus's many errors (which then have no message), must not matter
    val dir    = out.resolve("duckdb")
    val report =
      if full then
        val workers = sys.env.get("WVLET_SLT_WORKERS").map(_.toInt).getOrElse(4)
        SltWorker.run(root, DuckDBDialect, workers, dir)
      else
        // Two JVMs that live for seconds: each warms up, and C2 would compile most of that time.
        // Only C2 drops the messages of errors
        val perJvm = (files.names.size + 1) / 2
        SltWorker.run(
          root,
          DuckDBDialect,
          workers = 2,
          dir,
          filesPerJvm = perJvm,
          jvmOptions = List("-XX:TieredStopAtLevel=1")
        )
    val text = report.summary(r =>
      val mode =
        if full then
          "WVLET_SLT_FULL=1 "
        else
          ""
      s"""${mode}WVLET_SLT_REPLAY=${r.file}:${r.line} ./sbt "engineJVM/testOnly *DuckDBLogicTest""""
    )
    Files.createDirectories(out)
    Files.writeString(out.resolve("duckdb.txt"), text)
    // Every difference, to sort new ones by their cause
    report.writeDifferences(out.resolve("duckdb-differences.tsv"))
    info(text.linesIterator.take(20).mkString("\n"))
    val floors =
      if full then
        SltFloors.duckdb
      else
        SltFloors.duckdbSample
    // What is fixed must leave the list. A whole run must see all of it
    val names   = files.names.map(_.stripSuffix(".gz")).toSet
    val known   = SltKnown.entries.filter(e => full || names(e.file))
    val verdict = SltVerdict(
      report,
      floors,
      None,
      known,
      full,
      Option.when(full)(SltFloors.duckdbRejected)
    )
    verdict.write(out.resolve("duckdb-verdict.tsv"))
    verdict.unfinished shouldBe Nil
    if verdict.failures.nonEmpty then
      fail(text.substring(text.lastIndexOf(s"\n${report.failures.size} failures")))
    verdict.below shouldBe Nil
    verdict.withoutFloor shouldBe Nil
    verdict.moreRejected shouldBe Nil
    if full then
      DuckDBDialect.excluded.keySet.diff(names) shouldBe Set.empty
    verdict.unlike shouldBe Nil
  }

  test("replay one query") {
    replay match
      case Some(at) =>
        val (file, line) = (at.substring(0, at.lastIndexOf(':')), at.split(":").last.toInt)
        val files        = SltFiles(root, DuckDBDialect.suffixes)
        val name         = files.names.find(_.stripSuffix(".gz") == file).get
        var found        = 0
        SltRunner(DuckDBDialect, DuckDBDialect.timeoutMillis).run(
          file,
          files.text(name),
          Some(line)
        ) { r =>
          found += 1
          info(s"${at}: ${r.outcome.label}: ${r.outcome.detail}\n${r.sql}")
        }
        // A line of a loop runs several times
        found >= 1 shouldBe true
      case None =>
        skip("WVLET_SLT_REPLAY isn't set")
  }

end DuckDBLogicTest
