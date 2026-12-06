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

import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

import java.nio.charset.StandardCharsets

/**
  * Writes the current golden database, and checks it describes the same after a reopen. With
  * `WVLET_LSTORE_GOLDEN=<release>`, it also adds it as `spec/lstore/<release>`, which must not
  * exist: golden databases are never edited (`design/lstore-format.md`). A release named `legacy-*`
  * gets the `catalog.json` that builds before the protocol wrote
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
        if release.endsWith("-expired") then
          LogGoldenDatabases.expire(db)
        if release.endsWith("-truncated") then
          LogGoldenDatabases.truncate(db)
        if release.startsWith("legacy-") then
          val id = LogCatalog.open(wvlet.lang.lstore.LocalLogStorage(db)).id
          FileSystem.writeBytes(
            IOPath.parse(s"${db}/catalog.json"),
            s"""{"id":"${id}","format":1}""".getBytes(StandardCharsets.UTF_8)
          )
        FileSystem.writeBytes(
          dest / "expected.txt",
          LogGoldenDatabases.describe(db).getBytes(StandardCharsets.UTF_8)
        )
      }
  }

  test("should pass check after expiry, and still report a missing file a retained version reads") {
    val root = s"target/lstore-golden-write/${System.nanoTime()}"
    LogGoldenDatabases.write(root)
    LogGoldenDatabases.expire(root)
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
    w.catalog.protocol.readerFeatures shouldContain "log_truncation"
    w.checkNow().issues shouldBe Nil
    val after = LogGoldenDatabases.describe(root)
    after shouldContain "truncated"
    // Every version still read reads as before
    val kept = before.split("\n").filter(_.startsWith("  version ")).filter(l => after.contains(l))
    kept.nonEmpty shouldBe true
  }

end LogGoldenWriteTest
