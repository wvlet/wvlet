package wvlet.lang.runner.activity

import wvlet.lang.runner.SQLiteFlowRunStore

import java.nio.file.Files
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import scala.util.Using

/** The item store contract on SQLite, plus what only a database file has */
class SQLiteItemStoreTest extends ItemStoreSuite:

  override protected def withStorage(body: (() => ItemStore) => Unit): Unit =
    val dir = Files.createTempDirectory("wv-item-store-test")
    body(() => SQLiteItemStore(dir.resolve("items.db")))

  test("open a new database from several stores at once") {
    val pool = Executors.newFixedThreadPool(8)
    try (1 to 20).foreach { _ =>
        val dir   = Files.createTempDirectory("wv-item-store-race")
        val start = CountDownLatch(1)
        val opens = (1 to 8).map { _ =>
          pool.submit[Unit] { () =>
            start.await()
            SQLiteItemStore(dir.resolve("items.db")).close()
            SQLiteFlowRunStore(dir.resolve("registry.db")).close()
          }
        }
        start.countDown()
        opens.foreach(_.get(60, TimeUnit.SECONDS))
      }
    finally pool.shutdownNow()
  }

  test("keep items when the store is opened again") {
    withStorage { open =>
      val running = item("i1", ItemState.Running).copy(leaseExpiresAtMillis = Some(1000L))
      Using.resource(open())(_.saveItem(running))
      Using.resource(open()) { store =>
        store.listActiveItems() shouldBe List(running)
        // The attempt that ran before the restart can still report
        store.reportResult("i1", "attempt-i1", "succeeded", None, None, 200L) shouldBe true
      }
    }
  }

  test("ItemRecord.itemId is deterministic") {
    val id = ItemRecord.itemId("run-x", "stage-y", "key-z")
    ItemRecord.itemId("run-x", "stage-y", "key-z") shouldBe id
    (ItemRecord.itemId("run-x", "stage-y", "key-w") == id) shouldBe false
  }

end SQLiteItemStoreTest
