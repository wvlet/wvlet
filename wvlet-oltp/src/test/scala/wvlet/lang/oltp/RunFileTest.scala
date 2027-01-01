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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.lstore.MemoryObjectStore
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

import scala.util.Random

class RunFileTest extends UniTest:
  private def show(e: Versioned): String = s"${e.key.utf8}@${e.version}=${e.value.map(_.utf8)}"

  private def k(i: Int): Bytes = Bytes(f"k${i}%05d")

  /** Several versions per key, deletes, empty values, and values larger than a block */
  private def history(rnd: Random, keys: Int): Vector[Versioned] = (0 until keys)
    .toVector
    .flatMap { i =>
      val versions = (1 to 9).filter(_ => rnd.nextInt(4) == 0).reverse
      versions.map { v =>
        val value =
          rnd.nextInt(20) match
            case 0 =>
              None
            case 1 =>
              Some(Bytes.empty)
            case 2 =>
              Some(Bytes("L" * 9000))
            case n =>
              Some(Bytes(s"v${v}-" + "x" * n * 5))
        Versioned(k(i * 2), v, value)
      }
    }

  private def write(dir: IOPath, entries: Seq[Versioned], cache: BlockCache, maxBytes: Long) =
    FileRun(RunFile.write(entries.iterator, 9, dir, cache, maxBytes), 9)

  test("should read as a run in memory does, across blocks, leaves, and files") {
    val rnd   = Random(1)
    val es    = history(rnd, 6000)
    val cache = BlockCache(200000)
    val run   = write(OltpTestDirs.newDir("run"), es, cache, 300000)
    val model = SortedRun.fromSorted(es.iterator, 9)
    (run.files.size > 3) shouldBe true
    run.size shouldBe model.size
    run.entries.sameElements(es.iterator) shouldBe true
    for _ <- 0 until 3000 do
      val key = k(rnd.nextInt(12100))
      val v   = rnd.nextInt(10)
      run.get(key, v).map(show) shouldBe model.get(key, v).map(show)
    for _ <- 0 until 100 do
      val from  = rnd.nextInt(12100)
      val until = Option.when(rnd.nextInt(5) > 0)(k(from + rnd.nextInt(500)))
      val v     = rnd.nextInt(10)
      run.scan(k(from), until, v).sameElements(model.scan(k(from), until, v)) shouldBe true
    (cache.usedBytes <= cache.maxBytes) shouldBe true
    (cache.evictions > 0) shouldBe true
    run.files.foreach(_.close())
  }

  // Computed from the documented layout by a separate program. Stores and replicas read runs of
  // this layout, so it must never change
  private val goldenRun =
    "0000000161000000000000000300000002613300000001610000000000000001000000026131000000016200" +
      "00000000000002ffffffff000000016300000000000000040000000000000001ff0000000000000005000000" +
      "017a0000000106f930cc41b04810000000016100000000000000000000001000000000000000000000002606" +
      "507b3000000001620000000000000000000000100000000000000026000000228553ce7400000001ff000000" +
      "000000000000000010000000000000004800000012186ec42400000000000000050000000000000005000000" +
      "01ff0000000161000000000000000000000010000000000000005a0000006fd830680a00000000000000c900" +
      "000036d2211064000000000000000557564f32"

  test("should write and read the same bytes as earlier builds") {
    val es = Seq(
      Versioned(Bytes("a"), 3, Some(Bytes("a3"))),
      Versioned(Bytes("a"), 1, Some(Bytes("a1"))),
      Versioned(Bytes("b"), 2, None),
      Versioned(Bytes("c"), 4, Some(Bytes.empty)),
      Versioned(Bytes(Array[Byte](-1)), 5, Some(Bytes("z")))
    )
    // Three data blocks
    val bytes = BlockRun.encode(es.iterator, 5, blockBytes = 40).bytes
    bytes.map(b => f"${b & 0xff}%02x").mkString shouldBe goldenRun
    val path = OltpTestDirs.newDir("golden") / "golden.run"
    FileSystem.writeBytes(path, goldenRun.grouped(2).map(Integer.parseInt(_, 16).toByte).toArray)
    val f = RunFile.open(path, BlockCache())
    try
      (f.size, f.maxVersion) shouldBe (5L, 5L)
      f.entries.toSeq shouldBe es
      es.foreach(e => f.get(e.key, e.version) shouldBe Some(e))
    finally
      f.close()
  }

  test("should answer most reads of missing keys from the filter") {
    val cache = BlockCache()
    val es    = (0 until 5000).map(i => Versioned(k(i * 2), 1, Some(Bytes("x" * 100))))
    val run   = write(OltpTestDirs.newDir("filter"), es, cache, 1 << 30)
    (0 until 5000).foreach(i => run.get(k(i * 2 + 1), 1) shouldBe None)
    val blocks = cache.fetches
    // Each key lies inside the range of a data block, and only false positives read one
    (blocks < 200) shouldBe true
    run.files.foreach(_.close())
  }

  test("should keep blocks of a full buffer that scans read twice, or once from object storage") {
    val es = (0 until 12000).map(i => Versioned(k(i), 1, Some(Bytes("x" * 1000))))

    /** The blocks that each of three scans of the same 30 rows fetches */
    def fetches(cache: BlockCache, run: VersionedSource): Seq[Long] =
      // Fills the buffer, and leaves the first rows out of it
      es.foreach(e => run.get(e.key, 1).isDefined shouldBe true)
      (cache.evictions > 0) shouldBe true
      (0 until 3).map { _ =>
        val before = cache.fetches
        run.scan(k(0), Some(k(30)), 1).size shouldBe 30
        cache.fetches - before
      }

    val local                 = BlockCache(8 << 20)
    val file                  = write(OltpTestDirs.newDir("scanned"), es, local, 1 << 30)
    val Seq(first, again, l3) = fetches(local, file): @unchecked
    (first >= 8) shouldBe true
    (again >= 8) shouldBe true
    // Two blocks may share a hash slot, and then neither is kept
    (l3 <= 4) shouldBe true
    file.files.foreach(_.close())

    val cs             = CheckpointStore(MemoryObjectStore(), ObjectUri("test", "scanned"))
    val ref            = cs.publishRun(es.iterator, 1)
    val remote         = BlockCache(8 << 20)
    val Seq(r1, r2, _) =
      fetches(remote, RemoteRun(ref, cs.store, cs.runUri(ref.name), remote)): @unchecked
    (r1 >= 8) shouldBe true
    r2 shouldBe 0L
  }

  test("should reject every damaged part of a file") {
    val dir   = OltpTestDirs.newDir("damaged")
    val es    = (0 until 300).map(i => Versioned(k(i), 1, Some(Bytes("x" * 100))))
    val run   = write(dir, es, BlockCache(), 1 << 30)
    val path  = run.files.head.path
    val bytes = OltpTestDirs.readFile(path)
    run.files.foreach(_.close())
    for at <- (0 until bytes.length by 997) ++ (bytes.length - 120 until bytes.length) do
      val damaged = bytes.clone()
      damaged(at) = (damaged(at) ^ 1).toByte
      FileSystem.writeBytes(path, damaged)
      intercept[WvletLangException] {
        val f = RunFile.open(path, BlockCache())
        try f.entries.foreach(_ => ())
        finally f.close()
      }.statusCode shouldBe StatusCode.CORRUPTED_DATA_FILE
  }

  test("should leave no file when writing a run fails") {
    val dir = OltpTestDirs.newDir("failed-write")
    val es  = (0 until 100)
      .iterator
      .map { i =>
        if i == 50 then
          throw IllegalStateException("disk full")
        Versioned(k(i), 1, Some(Bytes("x" * 100)))
      }
    intercept[IllegalStateException](RunFile.write(es, 1, dir, BlockCache(), maxBytes = 1000))
    FileSystem.list(dir).toSeq shouldBe Nil
  }

  test("should keep reading after an interrupted reader closed the file's channel") {
    val es  = (0 until 2000).map(i => Versioned(k(i), 1, Some(Bytes(s"v${i}"))))
    val run = write(OltpTestDirs.newDir("interrupt"), es, BlockCache(0), 1 << 30)
    var ok  = false
    val t   = Thread { () =>
      Thread.currentThread().interrupt()
      ok = run.get(k(5), 1).exists(_.value.contains(Bytes("v5"))) && Thread.interrupted()
    }
    t.start()
    t.join()
    ok shouldBe true
    run.get(k(6), 1).flatMap(_.value) shouldBe Some(Bytes("v6"))
    run.files.foreach(_.close())
  }

end RunFileTest
