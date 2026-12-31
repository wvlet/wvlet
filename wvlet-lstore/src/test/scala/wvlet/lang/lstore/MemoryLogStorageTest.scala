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
package wvlet.lang.lstore

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.uni.test.UniTest

class MemoryLogStorageTest extends UniTest:
  protected def newStorage(): LogStorage = MemoryLogStorage()

  test("should create a path once") {
    val s = newStorage()
    s.putIfAbsent("log/1", Array[Byte](1)) shouldBe true
    s.putIfAbsent("log/1", Array[Byte](2)) shouldBe false
    s.read("log/1").map(_.toSeq) shouldBe Some(Seq[Byte](1))
    s.read("log/2") shouldBe None
  }

  test("should not share arrays with callers") {
    val s     = newStorage()
    val bytes = Array[Byte](1)
    s.put("seg/a", bytes)
    bytes(0) = 9
    s.read("seg/a").get(0) = 7
    s.read("seg/a").map(_.toSeq) shouldBe Some(Seq[Byte](1))
  }

  test("should list by prefix in order, after a path, up to a limit") {
    val s = newStorage()
    for seq <- Seq(3L, 1L, 12L, 2L) do
      s.putIfAbsent(LogStorage.logPath(seq), Array.empty)
    s.put("roots/1", Array.empty)
    s.put("logs/1", Array.empty)
    s.list("log/").map(LogStorage.seqOf) shouldBe Seq(1L, 2L, 3L, 12L)
    s.list("log/", after = Some(LogStorage.logPath(2))).map(LogStorage.seqOf) shouldBe Seq(3L, 12L)
    s.list("log/", limit = 2).map(LogStorage.seqOf) shouldBe Seq(1L, 2L)
    s.list("log/", after = Some("a")) shouldBe s.list("log/")
    s.list("missing/") shouldBe Seq.empty
  }

  test("should delete a path, and ignore a missing one") {
    val s = newStorage()
    s.put("staging/tx", Array[Byte](1))
    s.delete("staging/tx")
    s.read("staging/tx") shouldBe None
    s.list("staging/") shouldBe Seq.empty
    s.delete("staging/tx")
  }

  test("should read a range of a path, up to its end") {
    val s = newStorage()
    s.put("seg/a", Array[Byte](1, 2, 3, 4, 5))
    def range(offset: Long, length: Long) = s.readRange("seg/a", offset, length).map(_.toSeq)
    range(1, 3) shouldBe Some(Seq[Byte](2, 3, 4))
    range(3, 10) shouldBe Some(Seq[Byte](4, 5))
    range(9, 2) shouldBe Some(Seq.empty[Byte])
    s.readRange("seg/none", 0, 1) shouldBe None
  }

  test("should name logs with a fixed width") {
    LogStorage.logPath(42) shouldBe "log/00000000000000000042"
    LogStorage.seqOf(LogStorage.logPath(Long.MaxValue)) shouldBe Long.MaxValue
  }

  test("should reject paths that leave the root") {
    val s = newStorage()
    for p <- Seq("", "/abs", "a/../b", "./a", "a//b", "a/", "a\\b", ".tmp/x", "log/.DS_Store") do
      val e = intercept[WvletLangException](s.putIfAbsent(p, Array.empty))
      e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    for prefix <- Seq("../", "/", "a/../") do
      val e = intercept[WvletLangException](s.list(prefix))
      e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    for p <- Seq("log/", "log/x", "log/.DS_Store") do
      intercept[WvletLangException](LogStorage.seqOf(p)).statusCode shouldBe
        StatusCode.INVALID_ARGUMENT
  }

end MemoryLogStorageTest
