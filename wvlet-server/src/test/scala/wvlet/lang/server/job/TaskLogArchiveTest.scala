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
package wvlet.lang.server.job

import wvlet.lang.lstore.MemoryLogStorage
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.TimeUnit

/** The output of tasks that a server on another host goes on with */
class TaskLogArchiveTest extends UniTest:
  private val text = "aé漢😀" * 5

  private class SwitchedStorage extends MemoryLogStorage:
    var isDown = false

    override def putIfAbsent(path: String, bytes: Array[Byte]): Boolean =
      if isDown then
        throw java.io.IOException("down")
      super.putIfAbsent(path, bytes)

  private def host(): Path = Files.createTempDirectory("task-logs").toRealPath()

  private def logsOn(
      dir: Path,
      archive: TaskLogArchive,
      limits: TaskLogLimits = TaskLogLimits()
  ): TaskLogs = TaskLogs(dir.toString, limits, Some(archive))

  test("give a new host the output, and go on where it ends") {
    val archive = TaskLogArchive(MemoryLogStorage())
    val a       = logsOn(host(), archive)
    a.append("j1", 0, text) shouldBe 50
    a.append("j1", 50, "more") shouldBe 54
    a.append("j2", 0, "other")
    val b = logsOn(host(), archive)
    b.sizeOf("j1") shouldBe 54
    b.readAll("j1") shouldBe s"${text}more"
    // The runner sends again what the first server didn't answer
    b.append("j1", 50, "more, and more") shouldBe 64
    logsOn(host(), archive).readAll("j1") shouldBe s"${text}more, and more"
    logsOn(host(), archive).readAll("j2") shouldBe "other"
    logsOn(host(), archive).readAll("none") shouldBe ""
  }

  test("wait on a new host for no output that is there already") {
    val archive = TaskLogArchive(MemoryLogStorage())
    logsOn(host(), archive).append("j1", 0, text)
    val b     = logsOn(host(), archive)
    val start = System.nanoTime()
    b.await("j1", 10, 30_000L)(false)
    (System.nanoTime() - start < 20_000_000_000L) shouldBe true
  }

  test("complete a file that a crash left behind the archive, also inside an addition") {
    val archive = TaskLogArchive(MemoryLogStorage())
    val dir     = host()
    val a       = logsOn(dir, archive)
    a.append("j1", 0, "0123456789")
    a.append("j1", 10, "abcdefghij")
    a.append("j1", 20, "ABCDEFGHIJ")
    for size <- Seq(0, 5, 10, 13, 20, 29, 30) do
      val file = dir.resolve("j1.log")
      Files.writeString(file, "0123456789abcdefghijABCDEFGHIJ".take(size))
      logsOn(dir, archive).readAll("j1") shouldBe "0123456789abcdefghijABCDEFGHIJ"
  }

  test("keep an addition that arrived although it failed, and add nothing twice") {
    val archive = TaskLogArchive(MemoryLogStorage())
    val dir     = host()
    val a       = logsOn(dir, archive)
    a.append("j1", 0, "one ")
    archive.add("j1", 4, "two ".getBytes("UTF-8")) shouldBe true
    // Sent again with what the task wrote since. The answer tells the runner where to go on
    a.append("j1", 4, "two three ") shouldBe 8
    a.append("j1", 8, "three ") shouldBe 14
    a.readAll("j1") shouldBe "one two three "
    logsOn(host(), archive).readAll("j1") shouldBe "one two three "
  }

  test("take what the server before added since, when a runner goes on after it") {
    val archive = TaskLogArchive(MemoryLogStorage())
    val old     = logsOn(host(), archive)
    val next    = logsOn(host(), archive)
    old.append("j1", 0, "one ")
    next.readAll("j1") shouldBe "one "
    // The old server doesn't know yet that it was replaced
    old.append("j1", 4, "two ") shouldBe 8
    next.append("j1", 8, "three") shouldBe 13
    next.readAll("j1") shouldBe "one two three"
  }

  test("fail an addition that the archive doesn't take, so that it is sent again") {
    val dir     = host()
    val storage = SwitchedStorage()
    val logs    = logsOn(dir, TaskLogArchive(storage))
    logs.append("j1", 0, "one ")
    storage.isDown = true
    intercept[TaskLogArchiveException](logs.append("j1", 4, "two "))
    logs.readAll("j1") shouldBe "one "
    storage.isDown = false
    logs.append("j1", 4, "two ") shouldBe 8
    logsOn(host(), TaskLogArchive(storage)).readAll("j1") shouldBe "one two "
  }

  test("read output again whose local file was swept") {
    val archive = TaskLogArchive(MemoryLogStorage())
    val logs    = logsOn(host(), archive, TaskLogLimits(total = 5))
    logs.append("j1", 0, "0123456789")
    logs.sweep(_ => Some(false))
    logs.readAll("j1") shouldBe "0123456789"
    logs.append("j1", 10, "ab") shouldBe 12
    logs.readAll("j1") shouldBe "0123456789ab"
  }

  test("answer no output after a gap") {
    val storage = MemoryLogStorage()
    val archive = TaskLogArchive(storage)
    archive.add("j1", 0, "0123".getBytes("UTF-8"))
    archive.add("j1", 8, "89".getBytes("UTF-8"))
    logsOn(host(), archive).readAll("j1") shouldBe "0123"
  }

  test("delete the oldest output past the limit, but none of running tasks") {
    val storage = MemoryLogStorage()
    val logs    = logsOn(host(), TaskLogArchive(storage), TaskLogLimits(total = 25))
    Seq("j1", "j2", "j3", "j4").foreach(logs.append(_, 0, "0123456789"))
    logs.sweepArchive(id => Some(id == "j1"))
    storage.list("").map(_.takeWhile(_ != '/')) shouldBe Seq("j1", "j3", "j4")
  }

  test("delete no output of the server that took over") {
    val storage = MemoryLogStorage()
    var owned   = true
    var now     = System.currentTimeMillis()
    val old     = TaskLogArchive(storage, () => owned, () => now)
    TaskLogArchive(storage).add("j9", 0, "new".getBytes("UTF-8"))
    // The job of another server, which this one doesn't know yet that it was replaced by
    old.sweep(_ => None, 100L)
    storage.list("").size shouldBe 1
    now += TimeUnit.DAYS.toMillis(2)
    owned = false
    old.sweep(_ => None, 100L)
    storage.list("").size shouldBe 1
    // The control: its own server deletes what it forgot
    owned = true
    old.sweep(_ => None, 100L)
    storage.list("") shouldBe Nil
  }

end TaskLogArchiveTest
