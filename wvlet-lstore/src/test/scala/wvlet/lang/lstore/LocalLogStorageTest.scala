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
import wvlet.uni.io.FileSystem
import wvlet.uni.io.WriteMode
import wvlet.uni.test.UniTest

/** The storage contract over local folders */
class LocalLogStorageContractTest extends MemoryLogStorageTest:
  private var dirs = List.empty[String]

  override protected def newStorage(): LogStorage =
    val dir = FileSystem.createTempDirectory("lstore-test").path
    dirs = dir :: dirs
    LocalLogStorage(dir)

  override protected def afterAll: Unit = dirs.foreach(FileSystem.deleteRecursively(_))

/** [[LocalLogStorage]] on every platform with a file system: the JVM, Node.js, and Native */
class LocalLogStorageTest extends UniTest:
  import LocalLogStorageTest.*

  private def batch(id: String): LogBatch = LogBatch(
    id,
    "local-test",
    1L,
    Seq(LogTransaction("tx", "a", Map.empty, Seq.empty, Seq(LogOperation(1, Seq.empty))))
  )

  test("should create a path once and leave no temporary files") {
    withStorage { (dir, s) =>
      s.putIfAbsent("log/1", Array[Byte](1)) shouldBe true
      s.putIfAbsent("log/1", Array[Byte](2)) shouldBe false
      s.read("log/1").map(_.toSeq) shouldBe Some(Seq[Byte](1))
      s.read("log/2") shouldBe None
      FileSystem.list(s"${dir}/${LocalLogStorage.tmpFolder}") shouldBe Seq.empty
    }
  }

  test("should remove only the temporary files last written before a time") {
    withStorage { (dir, s) =>
      val now = System.currentTimeMillis()
      s.removeTemporary(now + 60000) shouldBe Nil
      s.put("data/t/a.parquet", Array[Byte](1))
      // As a write leaves it when its process is killed
      FileSystem.writeBytes(s"${dir}/${LocalLogStorage.tmpFolder}/killed", Array[Byte](1, 2, 3))
      s.removeTemporary(now - 60000) shouldBe Nil
      s.removeTemporary(now + 60000) shouldBe Seq(".tmp/killed" -> 3L)
      FileSystem.list(s"${dir}/${LocalLogStorage.tmpFolder}") shouldBe Seq.empty
      s.read("data/t/a.parquet").map(_.toSeq) shouldBe Some(Seq[Byte](1))
    }
  }

  test("should create the database folder and its missing parents") {
    withStorage { (dir, _) =>
      val s = LocalLogStorage(s"${dir}/a/b")
      s.putIfAbsent("log/1", Array[Byte](1)) shouldBe true
      s.read("log/1").map(_.toSeq) shouldBe Some(Seq[Byte](1))
    }
  }

  test("should replace a path with put") {
    withStorage { (_, s) =>
      s.put("segments/r/a.parquet", Array[Byte](1))
      s.put("segments/r/a.parquet", Array[Byte](2))
      s.read("segments/r/a.parquet").map(_.toSeq) shouldBe Some(Seq[Byte](2))
    }
  }

  test("should stream a path into place, read it in chunks, and leave nothing when writing fails") {
    withStorage { (dir, s) =>
      s.put("data/t/a.parquet", Array[Byte](9))
      s.putStream("data/t/a.parquet") { out =>
        out.write(Array[Byte](1, 2, 3))
        out.write(4)
      }
      s.read("data/t/a.parquet").map(_.toSeq) shouldBe Some(Seq[Byte](1, 2, 3, 4))
      s.readChunks("data/t/a.parquet", 3).map(_.flatMap(_.toSeq).toSeq) shouldBe
        Some(Seq[Byte](1, 2, 3, 4))
      s.readChunks("data/t/none.parquet") shouldBe None
      FileSystem.createSymlink(s"${dir}/data/t/link.parquet", s"${dir}/data/t/a.parquet")
      s.readChunks("data/t/link.parquet").map(_.map(_.length).toSeq) shouldBe Some(Seq(4))
      intercept[IllegalStateException] {
        s.putStream("data/t/b.parquet") { out =>
          out.write(Array[Byte](1))
          throw IllegalStateException("encoder failed")
        }
      }
      s.read("data/t/b.parquet") shouldBe None
      FileSystem.list(s"${dir}/${LocalLogStorage.tmpFolder}") shouldBe Seq.empty
    }
  }

  test("should delete several paths, and ignore missing ones") {
    withStorage { (_, s) =>
      Seq("data/a", "data/b", "data/c", "roots/1").foreach(s.put(_, Array[Byte](1)))
      s.deleteAll(Seq("data/a", "data/none", "data/c", "roots/1"))
      s.list("") shouldBe Seq("data/b")
    }
  }

  test("should tell the size of a file and when it was written") {
    withStorage { (_, s) =>
      s.put("data/a", Array[Byte](1, 2, 3))
      val info = s.info("data/a").get
      info.size shouldBe 3L
      (info.modifiedMillis > 0) shouldBe true
      s.info("data/none") shouldBe None
      s.info("data") shouldBe None
    }
  }

  test("should list by prefix in order, skipping temporary files") {
    withStorage { (_, s) =>
      for seq <- Seq(3L, 1L, 12L, 2L) do
        s.putIfAbsent(LogStorage.logPath(seq), Array.empty)
      s.put("roots/1", Array.empty)
      s.put("logs/1", Array.empty)
      s.list("log/").map(LogStorage.seqOf) shouldBe Seq(1L, 2L, 3L, 12L)
      s.list("log/", after = Some(LogStorage.logPath(2))).map(LogStorage.seqOf) shouldBe
        Seq(3L, 12L)
      s.list("log/", limit = 2).map(LogStorage.seqOf) shouldBe Seq(1L, 2L)
      s.list("").filter(_.startsWith(".")) shouldBe Seq.empty
      s.list("") shouldContain "roots/1"
      s.list("missing/") shouldBe Seq.empty
    }
  }

  test("should report file system errors as IOException, which committers retry") {
    withStorage { (dir, _) =>
      FileSystem.writeBytes(s"${dir}/file", Array[Byte](1), WriteMode.Create)
      intercept[java.io.IOException] {
        LocalLogStorage(s"${dir}/file").putIfAbsent("log/1", Array[Byte](1))
      }
    }
  }

  test("should fail the checksum of a truncated or flipped file") {
    withStorage { (dir, s) =>
      val path = LogStorage.logPath(1)
      s.putIfAbsent(path, LogBatchCodec.encode(batch("b1"))) shouldBe true
      val file  = s"${dir}/${path}"
      val bytes = FileSystem.readBytes(file)
      LogBatchCodec.decode(s.read(path).get) shouldBe batch("b1")

      def check(corrupted: Array[Byte]): Unit =
        FileSystem.writeBytes(file, corrupted, WriteMode.Create)
        val e = intercept[WvletLangException](LogBatchCodec.decode(s.read(path).get))
        e.statusCode shouldBe StatusCode.CORRUPTED_LOG_RECORD

      for len <- 0 until bytes.length do
        check(bytes.take(len))
      for i <- bytes.indices do
        val flipped = bytes.clone()
        flipped(i) = (flipped(i) ^ 0x01).toByte
        check(flipped)
    }
  }

end LocalLogStorageTest

object LocalLogStorageTest:
  /** Runs `body` with a storage in a new temporary folder, removed afterwards */
  def withStorage[A](body: (String, LogStorage) => A): A =
    val dir = FileSystem.createTempDirectory("lstore-test").path
    try body(dir, LocalLogStorage(dir))
    finally FileSystem.deleteRecursively(dir)
