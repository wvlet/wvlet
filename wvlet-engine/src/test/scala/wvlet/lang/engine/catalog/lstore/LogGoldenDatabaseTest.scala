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
        LogGoldenDatabases.describe(db) shouldBe expected
      }
    }

end LogGoldenDatabaseTest
