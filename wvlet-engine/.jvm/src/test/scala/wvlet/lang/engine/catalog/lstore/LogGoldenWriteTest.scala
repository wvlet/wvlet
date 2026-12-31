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
package wvlet.lang.engine.catalog.lstore

import wvlet.lang.lstore.LocalLogStorage
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

import java.nio.charset.StandardCharsets

/**
  * Writes the current golden database, and checks it describes the same after a reopen. With
  * `WVLET_LSTORE_GOLDEN=<release>`, it also adds it as `spec/lstore/<release>`, which must not
  * exist: golden databases are never edited (`design/lstore-format.md`). A release ending in
  * `-truncated` is expired and truncated first
  */
class LogGoldenWriteTest extends UniTest:
  test("should write the golden database and describe it the same after a reopen") {
    val root = s"target/lstore-golden-write/${System.nanoTime()}"
    LogGoldenDatabases.write(root)
    val first = LogGoldenDatabases.describe(root)
    first shouldContain "branch dev head"
    first shouldContain "issues 0"
    LogGoldenDatabases.describe(root) shouldBe first

    sys
      .env
      .get("WVLET_LSTORE_GOLDEN")
      .foreach { release =>
        val dest =
          Seq("spec/lstore", "../spec/lstore")
            .map(IOPath.parse)
            .find(FileSystem.isDirectory)
            .getOrElse(fail("spec/lstore is missing")) / release
        if FileSystem.exists(dest) then
          fail(s"${dest} exists: golden databases are never edited")
        val db = s"${dest}/db"
        LogGoldenDatabases.copy(root, db)
        LogGoldenDatabases.saveExternal(dest / "external")
        if release.endsWith("-truncated") then
          LogGoldenDatabases.truncate(db)
        FileSystem.writeBytes(
          dest / "expected.txt",
          LogGoldenDatabases.describe(db).getBytes(StandardCharsets.UTF_8)
        )
      }
  }

  test("should pass check after expiry, and still report a missing file a retained version reads") {
    val root = s"target/lstore-golden-write/${System.nanoTime()}"
    LogGoldenDatabases.write(root)
    def dataFiles = LocalLogStorage(root).list("data/", limit = Int.MaxValue).size
    val written   = dataFiles
    LogGoldenDatabases.expire(root)
    dataFiles < written shouldBe true
    val w = new LogWarehouse(root, LogWarehouse.open(root))
    w.checkNow().issues shouldBe Nil
    val live = w.table("events").asInstanceOf[LogTable].logFiles.head.path
    FileSystem.delete(IOPath.parse(live))
    w.checkNow().issues.map(i => (i.kind, i.detail)) shouldBe Seq(("data_file", "is missing"))
  }

  test("should pass check after truncation, and open from the root after the horizon") {
    val root = s"target/lstore-golden-write/${System.nanoTime()}"
    LogGoldenDatabases.write(root)
    val before = LogGoldenDatabases.describe(root)
    LogGoldenDatabases.truncate(root)
    val w = new LogWarehouse(root, LogWarehouse.open(root))
    val h = w.catalog.latest.horizon
    (h > 1) shouldBe true
    w.checkNow().issues shouldBe Nil
    val after = LogGoldenDatabases.describe(root)
    after shouldContain "truncated"
    w.catalog.root.exists(_.seq >= h) shouldBe true
    // Every version still read reads as before, except the tables that expired in it
    val (old, now) = (versionsOf(before), versionsOf(after))
    val kept       = old.keys.filter(v => now(v).hash != "truncated").toSeq
    kept.size > 1 shouldBe true
    kept.size < old.size shouldBe true
    kept.foreach { v =>
      val expired = now(v)
        .parts
        .collect {
          case (name, Seq(line)) if line == s"    ${name} expired" =>
            name
        }
      (v, now(v).hash, now(v).parts -- expired) shouldBe (v, old(v).hash, old(v).parts -- expired)
    }
  }

  // The lines of each table and workspace of a version, by its name
  private case class Version(hash: String, parts: Map[String, Seq[String]])

  // The versions of [[LogGoldenDatabases.describe]], by branch and number
  private def versionsOf(description: String): Map[(String, String), Version] =
    val out     = Map.newBuilder[(String, String), Version]
    var branch  = ""
    val lines   = description.linesIterator.toIndexedSeq
    val markers = lines.indices.filter(i => !lines(i).startsWith("    ")) :+ lines.size
    markers
      .sliding(2)
      .foreach { case Seq(from, until) =>
        lines(from) match
          case s"branch ${name} head ${_}" =>
            branch = name
          case s"  version ${v} ${hash}" =>
            val body   = lines.slice(from + 1, until)
            val starts = body.indices.filter(i => !body(i).startsWith("      ")) :+ body.size
            val parts  =
              starts
                .sliding(2)
                .collect { case Seq(a, b) =>
                  val name =
                    body(a).trim match
                      case s"workspace ${name} ${_}" =>
                        s"workspace ${name}"
                      case s"${name} ${_}" =>
                        name
                  name -> body.slice(a, b)
                }
                .toMap
            out += (branch, v) -> Version(hash, parts)
          case _ =>
      }
    out.result()

  end versionsOf

end LogGoldenWriteTest
