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
import wvlet.uni.io.ListOptions
import wvlet.uni.test.UniTest

import java.nio.charset.StandardCharsets

/**
  * Every golden database under `spec/lstore/` replays to the state hashes, rows, and check result
  * its `expected.txt` records, on every platform. A database is copied first, so a test never
  * writes to the checked-in folder
  */
class LogGoldenDatabaseTest extends UniTest:
  LogGoldenDatabases
    .releases
    .foreach { release =>
      test(s"should replay golden database ${release}") {
        val src      = LogGoldenDatabases.folder(release)
        val expected = String(FileSystem.readBytes(src / "expected.txt"), StandardCharsets.UTF_8)
        val db       = s"target/lstore-golden/${System.nanoTime()}-${release}"
        LogGoldenDatabases.copy(s"${src}/db", db)
        LogGoldenDatabases.loadExternal(release)
        LogGoldenDatabases.describe(db) shouldBe expected
      }
    }

  test("should replay every folder of spec/lstore") {
    val folder = IOPath.parse(LogGoldenDatabases.folder("1.0").path.stripSuffix("/1.0"))
    FileSystem
      .list(folder, ListOptions())
      .filter(FileSystem.isDirectory)
      .map(_.fileName)
      .sorted shouldBe LogGoldenDatabases.releases.sorted
  }

  test("should replace a root of an older format, keeping every read") {
    val src = LogGoldenDatabases.folder("1.0-binary")
    val db  = s"target/lstore-golden/${System.nanoTime()}-upgraded"
    LogGoldenDatabases.copy(s"${src}/db", db)
    def reads(c: LogCatalog) = (0L to c.head).map(s =>
      (CatalogStateHash.of(c.at(s)), c.at(s).partitions.map((k, p) => (k, p.file.path)).toSeq)
    )
    val c      = LogCatalog.open(LocalLogStorage(db))
    val before = reads(c)
    c.root.map(_.format) shouldBe Some(2)
    val t = c.latest.tables.find((id, _) => c.latest.files(id).nonEmpty).get._1
    c.commit(Seq(CatalogOp.RetireFiles(t, Seq(c.latest.files(t).head._1))))
    c.compact(stateHash = true).map(_.format) shouldBe Some(3)
    val upgraded = LogCatalog.open(LocalLogStorage(db))
    upgraded.root shouldBe c.root
    Seq(c, upgraded).foreach(x => reads(x).take(before.size) shouldBe before)
    reads(upgraded) shouldBe reads(LogCatalog.open(LocalLogStorage(db), maxRootSeq = 0))
    LogCatalogCheck.run(LocalLogStorage(db)).issues shouldBe Nil
  }

end LogGoldenDatabaseTest
