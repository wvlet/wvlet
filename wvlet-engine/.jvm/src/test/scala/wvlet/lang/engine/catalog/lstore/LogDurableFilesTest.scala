package wvlet.lang.engine.catalog.lstore

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.vector.*
import wvlet.lang.lstore.FaultPlan
import wvlet.lang.lstore.FaultyLogStorage
import wvlet.lang.lstore.LocalLogStorage
import wvlet.lang.lstore.SimulatedCrash
import wvlet.lang.lstore.StorageCall
import wvlet.lang.lstore.StorageFault
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

/**
  * Data files written through a warehouse are durable before their commit and recorded with their
  * size and CRC32; a read fails clearly on a truncated or missing file, and a crash between writing
  * a file and committing never leaves a version that names a torn or missing file
  */
class LogDurableFilesTest extends UniTest:
  private val schema = Schema(IndexedSeq(Field("id", PType.Int64)))

  private def rows(ids: Long*): Seq[Batch] = Seq(
    Batch(Array(Vec.fromValues(PType.Int64, ids)), ids.size)
  )

  private def newRoot(): String =
    s"target/engine-lstore-durable/${System.nanoTime()}-${scala.util.Random.nextInt(1000000)}"

  private def ids(t: TableSource): Seq[Long] =
    t.scan(ScanSpec())
      .flatMap(b => (0 until b.size).map(b.column(0).get(_).asInstanceOf[Long]))
      .toSeq
      .sorted

  // A table of two files: 1, 2 and 3
  private def written(): (String, LogWarehouse) =
    val root = newRoot()
    val w    = LogWarehouse(root)
    w.replace("t", schema, rows(1, 2))
    w.append("t", schema, rows(3))
    w.refresh()
    (root, w)

  private def reopened(root: String): LogWarehouse = new LogWarehouse(root, LogWarehouse.open(root))

  private def dataFiles(w: LogWarehouse): Seq[DataFile] =
    w.table("t").asInstanceOf[LogTable].logFiles

  test("should record each data file's size and checksum, and pass check") {
    val (root, w) = written()
    val files     = dataFiles(w)
    files.size shouldBe 2
    files.foreach { f =>
      val bytes = FileSystem.readBytes(IOPath.parse(f.path))
      f.bytes shouldBe bytes.length.toLong
      f.checksum shouldBe Some(LogFiles.checksum(bytes))
    }
    val result = w.checkNow()
    result.issues shouldBe Nil
    result.dataFiles shouldBe 2
    ids(reopened(root).table("t")) shouldBe Seq(1L, 2L, 3L)
  }

  test("should fail a read of a truncated or missing data file with a clear error") {
    val (root, w) = written()
    val f         = dataFiles(w).last
    val bytes     = FileSystem.readBytes(IOPath.parse(f.path))
    FileSystem.writeBytes(IOPath.parse(f.path), bytes.take(bytes.length - 8))
    val e = intercept[WvletLangException](ids(reopened(root).table("t")))
    e.statusCode shouldBe StatusCode.CORRUPTED_DATA_FILE
    e.getMessage shouldContain
      s"is ${bytes.length - 8} bytes, but its catalog entry records ${bytes.length}"
    w.checkNow().issues.map(_.kind) shouldBe Seq("data_file")

    FileSystem.delete(IOPath.parse(f.path))
    val missing = intercept[WvletLangException](ids(reopened(root).table("t")))
    missing.statusCode shouldBe StatusCode.CORRUPTED_DATA_FILE
    missing.getMessage shouldContain "is missing"
  }

  test("should report a data file replaced by one of the same size in check") {
    val (_, w) = written()
    val f      = dataFiles(w).head
    val other  = FileSystem.readBytes(IOPath.parse(f.path)).clone()
    other(other.length / 2) = (other(other.length / 2) ^ 0x55).toByte
    FileSystem.writeBytes(IOPath.parse(f.path), other)
    val issues = w.checkNow().issues
    issues.map(_.kind) shouldBe Seq("data_file")
    issues.head.detail shouldContain "checksum"
  }

  // Writes through storage that injects `fault` on the first call `at` accepts, until it crashes
  private def crashing(
      root: String,
      fault: StorageFault,
      at: (StorageCall, String) => Boolean
  ): LogWarehouse =
    var fired           = false
    val plan: FaultPlan =
      (call, path) =>
        synchronized {
          if !fired && at(call, path) then
            fired = true
            Some(fault)
          else
            None
        }
    new LogWarehouse(root, LogCatalog.open(FaultyLogStorage(LocalLogStorage(root), plan)))

  private def isDataFile(call: StorageCall, path: String): Boolean =
    call == StorageCall.Put && path.startsWith("data/")

  private def isLogAppend(call: StorageCall, path: String): Boolean =
    call == StorageCall.PutIfAbsent && path.startsWith("log/")

  test("should never commit a version whose data file was torn by a crash") {
    val (root, _) = written()
    val w         = crashing(root, StorageFault.CrashTorn, isDataFile)
    intercept[SimulatedCrash](w.append("t", schema, rows(4, 5)))
    // The torn file is on disk, but no version names it
    val onDisk = FileSystem
      .list(IOPath.parse(s"${root}/data"), wvlet.uni.io.ListOptions.default.withRecursive(true))
      .filter(_.path.endsWith(".parquet"))
    onDisk.size shouldBe 3
    val after = reopened(root)
    ids(after.table("t")) shouldBe Seq(1L, 2L, 3L)
    after.checkNow().issues shouldBe Nil
  }

  test("should leave the previous version after a crash between the data file and the commit") {
    val (root, _) = written()
    val w         = crashing(root, StorageFault.CrashBefore, isLogAppend)
    intercept[SimulatedCrash](w.append("t", schema, rows(4, 5)))
    val after = reopened(root)
    ids(after.table("t")) shouldBe Seq(1L, 2L, 3L)
    after.checkNow().issues shouldBe Nil
  }

  test("should read the whole file of a commit that landed just before a crash") {
    val (root, _) = written()
    val w         = crashing(root, StorageFault.CrashAfter, isLogAppend)
    intercept[SimulatedCrash](w.append("t", schema, rows(4, 5)))
    val after = reopened(root)
    ids(after.table("t")) shouldBe Seq(1L, 2L, 3L, 4L, 5L)
    after.checkNow().issues shouldBe Nil
  }

end LogDurableFilesTest
