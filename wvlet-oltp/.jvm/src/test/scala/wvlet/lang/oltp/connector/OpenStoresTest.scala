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

import wvlet.lang.api.WvletLangException
import wvlet.lang.oltp.CommitLog
import wvlet.lang.oltp.HeldLog
import wvlet.lang.oltp.HeldTruncations
import wvlet.lang.oltp.LsmStore
import wvlet.lang.oltp.OltpConfig
import wvlet.lang.oltp.OltpStore
import wvlet.lang.oltp.SegmentCommitLog
import wvlet.lang.oltp.StoreLock
import wvlet.lang.oltp.TxnRecord
import wvlet.lang.oltp.table.TableDdl
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import scala.util.Try

/** Connectors of one process sharing a store that fails */
class OpenStoresTest extends UniTest:
  /** Writes a group to the log and then fails, as a failed sync does, while `failing` */
  private class FailingLog(log: CommitLog, failing: () => Boolean) extends CommitLog:
    override def append(records: IndexedSeq[TxnRecord]): Unit =
      log.append(records)
      if failing() then
        throw java.io.IOException("injected sync failure")

    override def readFrom(version: Long): Iterator[TxnRecord] = log.readFrom(version)
    override def lastVersion: Long                            = log.lastVersion
    override def truncateBefore(version: Long): Unit          = log.truncateBefore(version)
    override def close(): Unit                                = log.close()

  private class Fixture:
    @volatile
    var failAppends = false

    var failOpens = false
    var opened    = 0

    private val path  = Files.createTempDirectory("open-stores").toString
    private val setup = OpenStores.Setup(
      TableDdl.parse("create table t (id bigint primary key, v bigint);"),
      OltpConfig()
    )

    private val stores = OpenStores { (dir, config, cutAfter) =>
      if failOpens then
        throw java.io.IOException("injected open failure")
      opened += 1
      OltpStore(
        config,
        FailingLog(SegmentCommitLog(dir.resolve("log"), cutAfter = cutAfter), () => failAppends),
        LsmStore.open(dir.resolve("runs"))
      )
    }

    def connect(): OltpConnector =
      val use = stores.acquire(path, setup)
      OltpConnector("app", () => use.store.begin(), setup.tables, () => use.release())

  end Fixture

  private def put(c: OltpConnector, id: Long): Unit =
    val tx = c.keyedTables.get.begin()
    tx.put("t", Array[Any](id, id))
    tx.commit()

  private def ids(c: OltpConnector): List[Any] =
    val tx = c.keyedTables.get.begin()
    try tx.scan("t").map(_(0)).toList
    finally tx.rollback()

  test("should reopen a failed store for new and open connections") {
    val f = Fixture()
    val a = f.connect()
    val b = f.connect()
    put(a, 1L)
    val before = b.keyedTables.get.begin()
    before.put("t", Array[Any](9L, 9L))

    f.failAppends = true
    intercept[Exception](put(a, 2L))
    f.failAppends = false

    val c = f.connect()
    ids(c) shouldBe List(1L)
    // A transaction from before the failure still reads, but can't write to the folder
    before.get("t", Seq(1L)).map(_.toList) shouldBe Some(List(1L, 1L))
    intercept[WvletLangException](before.commit()).getMessage shouldContain "The store failed"

    Seq(a -> 3L, b -> 4L, c -> 5L).foreach(put(_, _))
    Seq(a, b, c).foreach(ids(_) shouldBe List(1L, 3L, 4L, 5L))
    f.opened shouldBe 2

    Seq(a, b, c).foreach(_.close())
    val d = f.connect()
    ids(d) shouldBe List(1L, 3L, 4L, 5L)
    d.close()
  }

  test("should try again when reopening a failed store fails") {
    val f = Fixture()
    val a = f.connect()
    put(a, 1L)
    f.failAppends = true
    intercept[Exception](put(a, 2L))
    f.failOpens = true
    intercept[java.io.IOException](f.connect())
    intercept[java.io.IOException](ids(a))
    f.failOpens = false
    f.failAppends = false
    ids(a) shouldBe List(1L)
    // The failed connect didn't count as a user, so closing the last one releases the folder
    a.close()
    val b = f.connect()
    f.opened shouldBe 3
    b.close()
  }

  test("should drop failed commits when the last connection closes a failed store") {
    val f = Fixture()
    val a = f.connect()
    put(a, 1L)
    f.failAppends = true
    intercept[Exception](put(a, 2L))
    f.failAppends = false
    a.close()
    val b = f.connect()
    ids(b) shouldBe List(1L)
    b.close()
  }

  test("should reopen a failed store after an interrupted thread tried to") {
    val f = Fixture()
    val a = f.connect()
    put(a, 1L)
    f.failAppends = true
    intercept[Exception](put(a, 2L))
    f.failAppends = false
    Thread.currentThread().interrupt()
    try
      ids(a)
    catch
      // Opening files fails on an interrupted thread
      case _: java.io.IOException =>
    finally
      Thread.interrupted() shouldBe true
    ids(a) shouldBe List(1L)
    a.close()
  }

  test("should keep the folder locked until a flush that outlives the close ends") {
    val path   = Files.createTempDirectory("open-stores").toString
    val config = OltpConfig().withMemtableBytes(1)
    var log    = Option.empty[HeldTruncations]
    val stores = OpenStores { (dir, config, _) =>
      val held = HeldTruncations(SegmentCommitLog(dir.resolve("log")))
      log = Some(held)
      val s = OltpStore(config, held, LsmStore.open(dir.resolve("runs")))
      s.closeWaitMillis = 50
      s
    }
    val setup = OpenStores.Setup(
      TableDdl.parse("create table t (id bigint primary key, v bigint);"),
      config
    )
    val use = stores.acquire(path, setup)
    put(OltpConnector("app", () => use.store.begin(), setup.tables, () => use.release()), 1L)
    HeldLog.eventually("nothing is flushed")(log.get.reached)
    use.release()
    intercept[WvletLangException](StoreLock.acquire(path)).getMessage shouldContain "already open"
    log.get.release()
    HeldLog.eventually("the folder stays locked")(Try(StoreLock.acquire(path).release()).isSuccess)
  }

  test("should open a store while another folder is still being opened") {
    val dirs    = Seq("slow", "fast").map(n => Files.createTempDirectory(s"open-stores-${n}"))
    val started = CountDownLatch(1)
    val go      = CountDownLatch(1)
    val opens   = AtomicInteger()
    val stores  = OpenStores { (dir, config, _) =>
      opens.incrementAndGet()
      if dir.toString.contains("open-stores-slow") then
        started.countDown()
        go.await()
      OltpStore.inMemory(config)
    }
    val setup = OpenStores.Setup(
      TableDdl.parse("create table t (id bigint primary key);"),
      OltpConfig()
    )
    def acquire(i: Int) = CompletableFuture.supplyAsync(
      () => stores.acquire(dirs(i).toString, setup),
      r => Thread(r).start()
    )
    val slow = acquire(0)
    started.await(30, TimeUnit.SECONDS) shouldBe true
    val slow2 = acquire(0)
    try
      acquire(1).get(30, TimeUnit.SECONDS).release()
      slow.isDone shouldBe false
      slow2.isDone shouldBe false
    finally
      go.countDown()
    val uses = Seq(slow, slow2).map(_.get(30, TimeUnit.SECONDS))
    (uses(0).store eq uses(1).store) shouldBe true
    uses.foreach(_.release())
    opens.get() shouldBe 2
  }

end OpenStoresTest
