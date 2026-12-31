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
package wvlet.lang.oltp.connector

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.catalog.ConnectorConfig
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.connector.Connector
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.engine.incremental.ZSet
import wvlet.lang.engine.vector.Field
import wvlet.lang.engine.vector.PType
import wvlet.lang.engine.vector.Schema
import wvlet.lang.oltp.FailingLog
import wvlet.lang.oltp.LsmStore
import wvlet.lang.oltp.MemoryCommitLog
import wvlet.lang.oltp.OltpConfig
import wvlet.lang.oltp.OltpStore
import wvlet.lang.oltp.SegmentCommitLog
import wvlet.lang.oltp.TxnRecord
import wvlet.lang.oltp.table.TableDdl
import wvlet.uni.json.JSON.*
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import scala.concurrent.duration.*
import scala.jdk.CollectionConverters.*

/** The `mirror` setting of the `oltp` connector */
class StoreMirrorTest extends UniTest:
  private val ddl =
    """create table accounts (id bigint primary key, name text);
      |create table stock (w_id int, item text, qty int, primary key (w_id, item));
      |""".stripMargin

  private class Fixture:
    val dir: Path        = Files.createTempDirectory("store-mirror")
    val path: String     = dir.resolve("app").toString
    val database: String = dir.resolve("lake").toString

    def connect(props: (String, String)*): Connector = OltpConnectorFactory.create(
      ConnectorConfig(
        name = "app",
        `type` = "oltp",
        properties = Map("ddl" -> ddl, "path" -> path) ++ props
      ),
      WorkEnv()
    )

    def mirrored(): Connector = connect("mirror" -> database, "mirrorInterval" -> "20ms")

    /** The rows of a mirrored table, read as another process does */
    def rows(table: String): Seq[String] = StoreMirrorTest.this.rows(database, table)

  end Fixture

  private def rows(database: String, table: String): Seq[String] =
    val w = new LogWarehouse(database, LogWarehouse.openOrCreate(database))
    ZSet.rowsOf(w.table(table).scan(ScanSpec()).toSeq).map(_.mkString(",")).toSeq.sorted

  private def storeRows(c: Connector, table: String): Seq[String] =
    val tx = c.keyedTables.get.begin()
    try tx.scan(table).map(_.mkString(",")).toSeq.sorted
    finally tx.rollback()

  private def put(c: Connector, table: String, rows: Array[Any]*): Unit =
    val tx = c.keyedTables.get.begin()
    rows.foreach(tx.put(table, _))
    tx.commit()

  private def status(c: Connector): Map[String, Any] =
    c.invoke("mirror_status", JSONObject(Nil)).content match
      case o: JSONObject =>
        o.v
          .map {
            case (k, JSONLong(n)) =>
              k -> n
            case (k, JSONString(s)) =>
              k -> s
            case (k, _) =>
              k -> null
          }
          .toMap
      case other =>
        fail(s"Unexpected status: ${other}")

  private def await(what: => Any)(done: => Boolean): Unit =
    val deadline = System.nanoTime() + 60.seconds.toNanos
    while !done do
      if System.nanoTime() > deadline then
        fail(s"Timed out: ${what}")
      Thread.sleep(5)

  private def awaitUpToDate(c: Connector): Unit =
    await(status(c)) {
      val s = status(c)
      s("behind") == 0L && s("last_error") == null
    }

  test("should mirror the tables, and go on from the mirror's version after a restart") {
    val f = Fixture()
    val a = f.mirrored()
    put(a, "accounts", Array(1L, "alice"), Array(2L, "bob"))
    put(a, "stock", Array(1, "pen", 5), Array(1, "ink", 7), Array(2, "pen", 9))
    awaitUpToDate(a)
    f.rows("accounts") shouldBe Seq("1,alice", "2,bob")
    f.rows("stock") shouldBe Seq("1,ink,7", "1,pen,5", "2,pen,9")

    val tx = a.keyedTables.get.begin()
    tx.put("stock", Array(1, "pen", 4))
    tx.delete("stock", Seq(2, "pen"))
    tx.delete("accounts", Seq(1L))
    tx.commit()
    // Closing copies what is left
    a.close()
    f.rows("accounts") shouldBe Seq("2,bob")
    f.rows("stock") shouldBe Seq("1,ink,7", "1,pen,4")

    val b = f.mirrored()
    put(b, "stock", Array(3, "pen", 1))
    awaitUpToDate(b)
    f.rows("stock") shouldBe storeRows(b, "stock")
    b.close()
    // The new row is in a file of its own, where a seed writes one file of all rows
    val w    = new LogWarehouse(f.database, LogWarehouse.openOrCreate(f.database))
    val view = w.catalog.latest
    val id   = view.tableNamed("stock").get._1
    (view.files(id).size > 1) shouldBe true
  }

  test("should seed a table larger than one batch") {
    val f = Fixture()
    val a = f.connect()
    val n = 150000
    put(a, "accounts", (0 until n).map(i => Array[Any](i.toLong, s"n${i}"))*)
    a.close()
    val b = f.mirrored()
    b.close()
    f.rows("accounts") shouldBe (0 until n).map(i => s"${i},n${i}").sorted
  }

  test("should have one mirror for the connectors of a folder") {
    val f = Fixture()
    val a = f.mirrored()
    val b = f.mirrored()
    put(a, "accounts", Array(1L, "alice"))
    awaitUpToDate(b)
    a.close()
    put(b, "accounts", Array(2L, "bob"))
    awaitUpToDate(b)
    f.rows("accounts") shouldBe Seq("1,alice", "2,bob")
    val e = intercept[WvletLangException](f.connect("mirror" -> f.dir.resolve("other").toString))
    e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    e.getMessage shouldContain "mirror"
    b.close()
  }

  test("should have no mirror and no tools without the setting") {
    val f = Fixture()
    val a = f.connect()
    put(a, "accounts", Array(1L, "alice"))
    a.tools shouldBe Nil
    intercept[WvletLangException](a.invoke("mirror_status", JSONObject(Nil))).statusCode shouldBe
      StatusCode.NOT_IMPLEMENTED
    a.close()
    Files.list(f.dir).iterator().asScala.map(_.getFileName.toString).toSeq shouldBe Seq("app")
  }

  test("should commit while the mirror's database can't be opened, tell why, and catch up") {
    val f = Fixture()
    // A file where the database's folder should be
    Files.writeString(Path.of(f.database), "")
    val a = f.mirrored()
    put(a, "accounts", Array(1L, "alice"))
    await(status(a))(status(a)("last_error") != null)
    status(a)("version") shouldBe null
    put(a, "accounts", Array(2L, "bob"))
    Files.delete(Path.of(f.database))
    awaitUpToDate(a)
    f.rows("accounts") shouldBe Seq("1,alice", "2,bob")
    a.close()
  }

  test("should drop the pin of a mirror that the setting no longer has") {
    val f = Fixture()
    val a = f.mirrored()
    put(a, "accounts", Array(1L, "alice"))
    a.close()
    val pins = Path.of(f.path, "pins")
    Files.readString(pins) shouldContain "mirror:app"
    val b = f.connect()
    put(b, "accounts", Array(2L, "bob"))
    b.close()
    Files.readString(pins) shouldNotContain "mirror:app"
    val c = f.mirrored()
    awaitUpToDate(c)
    f.rows("accounts") shouldBe Seq("1,alice", "2,bob")
    c.close()
  }

  test("should stop at a store replaced by an older copy until the mirror is rebuilt") {
    val f = Fixture()
    val a = f.mirrored()
    put(a, "accounts", Array(1L, "alice"))
    a.close()
    val copy = f.dir.resolve("copy")
    copyFolder(Path.of(f.path), copy)
    val b = f.mirrored()
    put(b, "accounts", Array(2L, "bob"))
    b.close()
    copyFolder(Path.of(f.path), f.dir.resolve("newer"))
    Files.move(Path.of(f.path), f.dir.resolve("replaced"))
    Files.move(copy, Path.of(f.path))
    val c = f.mirrored()
    put(c, "accounts", Array(3L, "carol"))
    await(status(c))(status(c)("last_error") != null)
    status(c)("last_error").toString shouldContain "rebuild_mirror()"
    f.rows("accounts") shouldBe Seq("1,alice", "2,bob")
    c.invoke("rebuild_mirror", JSONObject(Nil)).isError shouldBe false
    f.rows("accounts") shouldBe Seq("1,alice", "3,carol")
    put(c, "accounts", Array(4L, "dave"))
    awaitUpToDate(c)
    f.rows("accounts") shouldBe storeRows(c, "accounts")
    c.close()
  }

  private def copyFolder(from: Path, to: Path): Unit =
    val s = Files.walk(from)
    try s.iterator().asScala.foreach(p => Files.copy(p, to.resolve(from.relativize(p).toString)))
    finally s.close()

  test("should follow a failed store to the one opened after it") {
    @volatile
    var failAppends = false
    val f           = Fixture()
    val stores      = OpenStores((dir, config, cutAfter) =>
      OltpStore(
        config,
        FailingLog(SegmentCommitLog(dir.resolve("log"), cutAfter = cutAfter), () => failAppends),
        LsmStore.open(dir.resolve("runs"))
      )
    )
    val setup = OpenStores.Setup(
      TableDdl.parse(ddl),
      OltpConfig(),
      Some(MirrorSetup(f.database, "app", 20.millis))
    )
    val use = stores.acquire(f.path, setup)
    val c   = OltpConnector(
      "app",
      () => use.store.begin(),
      setup.tables,
      () => use.release(),
      () => use.mirror
    )
    put(c, "accounts", Array(1L, "alice"))
    awaitUpToDate(c)
    failAppends = true
    intercept[Exception](put(c, "accounts", Array(2L, "lost")))
    failAppends = false
    put(c, "accounts", Array(3L, "carol"))
    awaitUpToDate(c)
    f.rows("accounts") shouldBe Seq("1,alice", "3,carol")
    c.close()
    f.rows("accounts") shouldBe Seq("1,alice", "3,carol")
  }

  test("should not replace a table that no mirror wrote") {
    val f = Fixture()
    val w = new LogWarehouse(f.database, LogWarehouse.openOrCreate(f.database))
    w.replace(
      "stock",
      Schema(IndexedSeq(Field("mine", PType.Int64))),
      Seq(ZSet.batchOf(Schema(IndexedSeq(Field("mine", PType.Int64))), Seq(IndexedSeq(42L)))),
      Map.empty
    )
    val a = f.mirrored()
    put(a, "accounts", Array(1L, "alice"))
    await(status(a))(status(a)("last_error") != null)
    status(a)("last_error").toString shouldContain "a table stock that isn't mirrored"
    a.close()
    f.rows("stock") shouldBe Seq("42")
    // Once it is out of the way, the mirror goes on
    w.refresh()
    w.drop("stock")
    val b = f.mirrored()
    awaitUpToDate(b)
    f.rows("accounts") shouldBe Seq("1,alice")
    b.close()
  }

  test("should find a relative database in the work folder, as the wvlet connector does") {
    val f = Fixture()
    val c = OltpConnectorFactory.create(
      ConnectorConfig(
        name = "app",
        `type` = "oltp",
        properties = Map("ddl" -> ddl, "path" -> f.path, "mirror" -> "lake")
      ),
      WorkEnv(f.dir.toString)
    )
    put(c, "accounts", Array(1L, "alice"))
    c.close()
    f.rows("accounts") shouldBe Seq("1,alice")
  }

  test("should not show the secrets of the database's URL") {
    val f = Fixture()
    val a = f.connect("mirror" -> "ftp://bob:hidden1@host/lake?token=hidden2")
    await(status(a))(status(a)("last_error") != null)
    val shown = status(a).toString
    shown shouldContain "ftp://"
    shown shouldNotContain "hidden"
    a.close()
  }

  test("should free the folder when its mirror can't be made") {
    val f      = Fixture()
    val stores = OpenStores((dir, config, cutAfter) =>
      OltpStore.open(dir, config, cutAfter = cutAfter)
    )
    val setup = OpenStores.Setup(TableDdl.parse(ddl), OltpConfig(), None)
    intercept[IllegalArgumentException](
      stores.acquire(f.path, setup.copy(mirror = Some(MirrorSetup(f.database, "not an id"))))
    )
    stores.acquire(f.path, setup).release()
  }

  test("should open a folder again as soon as its last connector has closed") {
    val f       = Fixture()
    val errors  = java.util.concurrent.ConcurrentLinkedQueue[Throwable]()
    val threads = (0 until 4).map { t =>
      Thread
        .ofPlatform()
        .start { () =>
          try
            (0 until 10).foreach { i =>
              val c = f.mirrored()
              try put(c, "accounts", Array(t * 100L + i, s"t${t}"))
              finally c.close()
            }
          catch
            case e: Throwable =>
              errors.add(e)
        }
    }
    threads.foreach(_.join())
    errors.asScala.toSeq shouldBe Nil
    f.rows("accounts").size shouldBe 40
  }

  /** A log whose reads wait for `go` once they are `held`, as reads of a slow disk do */
  private class HeldReads extends MemoryCommitLog():
    @volatile
    var held = false

    val reading = CountDownLatch(1)
    val go      = CountDownLatch(1)

    override def readFrom(version: Long): Iterator[TxnRecord] =
      if held then
        reading.countDown()
        go.await()
      super.readFrom(version)

  test("should open a store while the last cut of another folder's mirror runs") {
    val f      = Fixture()
    val log    = HeldReads()
    val stores = OpenStores { (dir, config, _) =>
      if dir.toString == f.path then
        OltpStore(config, log, LsmStore.inMemory())
      else
        OltpStore.inMemory(config)
    }
    val setup = OpenStores.Setup(TableDdl.parse(ddl), OltpConfig())
    // Only the first cut and the last one
    val use = stores.acquire(
      f.path,
      setup.copy(mirror = Some(MirrorSetup(f.database, "app", 1.hour)))
    )
    val mirror = use.mirror.get
    await(mirror.status)(mirror.status.upToDateAt.isDefined)
    val c = OltpConnector("app", () => use.store.begin(), setup.tables, () => use.release())
    put(c, "accounts", Array(1L, "alice"))
    log.held = true
    def inThread[A](body: => A) = CompletableFuture.supplyAsync(() => body, r => Thread(r).start())
    val closed                  = inThread(c.close())
    try
      log.reading.await(30, TimeUnit.SECONDS) shouldBe true
      inThread(stores.acquire(f.dir.resolve("other").toString, setup))
        .get(30, TimeUnit.SECONDS)
        .release()
      closed.isDone shouldBe false
    finally
      log.go.countDown()
    closed.get(30, TimeUnit.SECONDS)
    f.rows("accounts") shouldBe Seq("1,alice")
  }

  test("should reject settings that can't work") {
    val f                                         = Fixture()
    def message(props: (String, String)*): String =
      val e = intercept[WvletLangException](f.connect(props*).close())
      e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
      e.getMessage
    message("mirrorInterval" -> "5s") shouldContain "no mirror"
    message("mirror" -> s"${f.path}/lake") shouldContain "inside its own path"
    message("mirror" -> f.database, "s3PathStyle" -> "maybe") shouldContain "true or false"
    message("mirror" -> " ") shouldContain "empty mirror"
    for v <- Seq("5", "0s", "soon", "-1s") do
      message("mirror" -> f.database, "mirrorInterval" -> v) shouldContain "500ms, 5s, or 1m"
    val e = intercept[WvletLangException] {
      OltpConnectorFactory.create(
        ConnectorConfig(
          name = "app",
          `type` = "oltp",
          properties = Map("ddl" -> ddl, "mirror" -> f.database)
        ),
        WorkEnv()
      )
    }
    e.getMessage shouldContain "no path"
  }

end StoreMirrorTest
