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
package wvlet.lang.oltp

import wvlet.lang.api.WvletLangException
import wvlet.uni.io.FileSystem
import wvlet.uni.test.UniTest

class SortedRunTest extends UniTest:
  private def entries = Seq(
    Versioned(Bytes("a"), 3, Some(Bytes("x" * 100))),
    Versioned(Bytes("a"), 1, None),
    Versioned(Bytes("b"), 2, Some(Bytes("short"))),
    Versioned(Bytes("c" * 40), 2, Some(Bytes.empty))
  )

  private def show(run: SortedRun): Seq[String] =
    run.entries.map(e => s"${e.key.utf8}@${e.version}=${e.value.map(_.utf8)}").toSeq

  test("should read back a run streamed through buffers smaller than its entries") {
    val dir     = OltpTestDirs.newDir("run")
    val run     = SortedRun.fromSorted(entries.iterator, maxVersion = 3)
    val written = SortedRun.write(run, dir / "r.sst", chunkSize = 16)
    val read    = SortedRun.read(dir / "r.sst", chunkSize = 16)
    read.maxVersion shouldBe 3L
    show(read) shouldBe show(run)
    show(SortedRun.read(dir / "r.sst")) shouldBe show(run)
    written.file shouldBe Some(dir / "r.sst")
  }

  test("should reject a run with a damaged byte") {
    val dir  = OltpTestDirs.newDir("run-damaged")
    val path = dir / "r.sst"
    SortedRun.write(SortedRun.fromSorted(entries.iterator, maxVersion = 3), path)
    val bytes = FileSystem.readBytes(path)
    bytes(30) = (bytes(30) ^ 1).toByte
    FileSystem.writeBytes(path, bytes)
    val e = intercept[WvletLangException] {
      SortedRun.read(path, chunkSize = 16)
    }
    e.getMessage shouldContain "CRC mismatch"
  }

end SortedRunTest
