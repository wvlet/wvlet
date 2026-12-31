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
package wvlet.lang.oltp.sim

import wvlet.uni.io.IOOperationException
import wvlet.uni.io.IOPath
import wvlet.uni.io.OpenMode
import wvlet.uni.io.OpenOptions
import wvlet.uni.io.WriteMode
import wvlet.uni.io.WriteOptions
import wvlet.uni.test.UniTest

import scala.util.Random

class SimFileSystemTest extends UniTest:
  private val dir  = IOPath.parse("/d")
  private val file = dir / "f"

  private def withDir(keep: Double, random: Random = Random(1)): SimFileSystem =
    val fs = SimFileSystem(random, crashRate = 0.0, keepUnsynced = keep)
    fs.createDirectory(dir)
    fs.syncDirectory(IOPath.parse("/"))
    fs

  test("should keep synced bytes and names through a crash") {
    val fs = withDir(0.0)
    fs.writeBytes(file, "abc".getBytes, WriteOptions().withSync(true))
    fs.syncDirectory(dir)
    fs.writeBytes(file, "def".getBytes, WriteOptions(WriteMode.Append))
    fs.crash()
    fs.readString(file) shouldBe "abc"
  }

  test("should lose a file whose name was not synced") {
    val fs = withDir(0.0)
    fs.writeBytes(file, "abc".getBytes, WriteOptions().withSync(true))
    fs.crash()
    fs.exists(file) shouldBe false
  }

  test("should lose a folder whose parent was not synced") {
    val fs  = withDir(0.0)
    val sub = dir / "sub"
    fs.createDirectory(sub)
    fs.writeBytes(sub / "f", "abc".getBytes, WriteOptions().withSync(true))
    fs.syncDirectory(sub)
    fs.crash()
    fs.exists(sub) shouldBe false
  }

  test("should keep a prefix of an unsynced append when unsynced changes survive") {
    val fs = withDir(1.0)
    fs.writeBytes(file, "abc".getBytes, WriteOptions().withSync(true))
    fs.syncDirectory(dir)
    fs.writeBytes(file, "defgh".getBytes, WriteOptions(WriteMode.Append))
    fs.crash()
    val s = fs.readString(file)
    s.startsWith("abc") shouldBe true
    (s.length > 3) shouldBe true
    "abcdefgh".startsWith(s) shouldBe true
  }

  test("should keep what a file handle synced and lose what it did not") {
    val fs = withDir(0.0)
    val h  = fs.openFile(file, OpenOptions().withMode(OpenMode.CreateNew))
    fs.syncDirectory(dir)
    h.append("abc".getBytes)
    h.datasync()
    h.append("def".getBytes)
    h.size shouldBe 6L
    String(h.read(2, 3)) shouldBe "cde"
    fs.crash()
    fs.readString(file) shouldBe "abc"
  }

  test("should land a truncate whole when unsynced changes survive") {
    val fs = withDir(1.0)
    fs.writeBytes(file, "abcdef".getBytes, WriteOptions().withSync(true))
    fs.syncDirectory(dir)
    val h = fs.openFile(file, OpenOptions())
    h.truncate(4)
    fs.crash()
    fs.readString(file) shouldBe "abcd"
  }

  test("should leave the old or the new file after an unsynced rename over a synced name") {
    // One generator for all rounds: the first numbers of small seeds are almost the same
    val random    = Random(1)
    val survivors = (0 until 40).map { _ =>
      val fs  = withDir(0.5, random)
      val tmp = dir / "tmp"
      fs.writeBytes(file, "old".getBytes, WriteOptions().withSync(true))
      fs.syncDirectory(dir)
      fs.writeBytes(tmp, "new".getBytes, WriteOptions().withSync(true))
      fs.atomicReplace(tmp, file)
      fs.crash()
      fs.readString(file)
    }
    survivors.toSet shouldBe Set("old", "new")
  }

  test("should bring back a synced file whose delete was not synced") {
    val fs = withDir(0.0)
    fs.writeBytes(file, "abc".getBytes, WriteOptions().withSync(true))
    fs.syncDirectory(dir)
    fs.delete(file) shouldBe true
    fs.exists(file) shouldBe false
    fs.crash()
    fs.readString(file) shouldBe "abc"
  }

  test("should keep any of the pages that unsynced writes inside a file changed") {
    val page      = 16
    val random    = Random(1)
    val survivors = (0 until 40).map { _ =>
      val fs = withDir(1.0, random)
      fs.writeBytes(file, ("a" * 4 * page).getBytes, WriteOptions().withSync(true))
      fs.syncDirectory(dir)
      fs.openFile(file, OpenOptions()).write(0, ("b" * 4 * page).getBytes)
      fs.crash()
      fs.readString(file).grouped(page).toList
    }
    survivors.flatten.toSet shouldBe Set("a" * page, "b" * page)
    // Not only a prefix of the pages lands
    survivors.exists(p => p.head == "a" * page && p.last == "b" * page) shouldBe true
    survivors.exists(p => p.head == "b" * page && p.last == "a" * page) shouldBe true
  }

  test("should not write the pages of a failed sync with a later one, if it forgets them") {
    Seq(true -> "abc", false -> "abcdef").foreach { (forget, survivor) =>
      val fs = withDir(0.0)
      fs.forgetFailedSyncs = forget
      fs.writeBytes(file, "abc".getBytes, WriteOptions().withSync(true))
      fs.syncDirectory(dir)
      val h = fs.openFile(file, OpenOptions())
      h.append("def".getBytes)
      fs.failSyncs = true
      intercept[IOOperationException](h.datasync())
      fs.failSyncs = false
      h.datasync()
      fs.readString(file) shouldBe "abcdef"
      fs.crash()
      (forget, fs.readString(file)) shouldBe (forget, survivor)
    }
  }

  test("should crash calls while armed") {
    val fs = SimFileSystem(Random(1), crashRate = 1.0, keepUnsynced = 0.0)
    fs.armed = true
    intercept[SimCrash] {
      fs.createDirectory(dir)
    }
    fs.injectedCrashes shouldBe 1
  }

  test("should keep every change of threads that use it at the same time") {
    val fs      = withDir(0.0)
    val threads = 4
    val rounds  = 5000
    val start   = java.util.concurrent.CountDownLatch(1)
    val failure = java.util.concurrent.atomic.AtomicReference[Throwable]()
    val workers = (0 until threads).map { t =>
      Thread(() =>
        try
          start.await()
          (0 until rounds).foreach { i =>
            val path = dir / s"${t}-${i}"
            fs.openFile(path, OpenOptions().withMode(OpenMode.CreateNew)).close()
            // Every tenth file stays
            if i % 10 != 0 then
              fs.delete(path) shouldBe true
          }
        catch
          case e: Throwable =>
            failure.set(e)
      )
    }
    workers.foreach(_.start())
    start.countDown()
    workers.foreach(_.join())
    Option(failure.get()) shouldBe None
    fs.openHandles shouldBe 0
    fs.list(dir).size shouldBe threads * rounds / 10
  }

end SimFileSystemTest
