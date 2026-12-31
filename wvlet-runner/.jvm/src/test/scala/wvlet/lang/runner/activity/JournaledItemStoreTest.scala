package wvlet.lang.runner.activity

import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger
import scala.jdk.CollectionConverters.*

class MemoryItemJournal extends ItemJournal:
  val rows = ConcurrentHashMap[String, String]()

  @volatile
  var isDown = false

  override def load(): Seq[(String, String)] = rows.asScala.toSeq

  override def write(entries: Seq[(String, Option[String])]): Unit = synchronized {
    if isDown then
      throw java.io.IOException("down")
    entries.foreach {
      case (k, Some(v)) =>
        rows.put(k, v)
      case (k, None) =>
        rows.remove(k)
    }
  }

/** The item store contract over a journal */
class JournaledItemStoreTest extends ItemStoreSuite:
  // One process owns the journal
  override protected def withStorage(body: (() => ItemStore) => Unit): Unit =
    val store = JournaledItemStore(MemoryItemJournal())
    body(() => store)

  test("keep the items and their order when the store is opened again") {
    val journal = MemoryItemJournal()
    val a       = JournaledItemStore(journal)
    val ids     = (1 to 20).map(i => s"i${i}")
    ids.foreach(i => a.saveItem(item(i)))
    a.claimItem("i3", "attempt-i3", "w", 1L, 2L) shouldBe true
    a.reportResult("i4", "attempt-i4", "succeeded", Some("4"), None, System.currentTimeMillis())
    a.saveItem(item("other", runId = "run-2"))
    a.deleteItems("run-2")
    val b = JournaledItemStore(journal)
    b.listItems("run-1", "stage-a").map(_.itemId) shouldBe ids.toList
    b.getItem("other") shouldBe None
    b.getItem("i4").flatMap(_.output) shouldBe Some("4")
    // The attempt that ran before can still report, once
    b.reportResult("i3", "attempt-i3", "succeeded", None, None, 200L) shouldBe true
    b.saveItem(item("i21"))
    JournaledItemStore(journal).listItems("run-1", "stage-a").map(_.itemId) shouldBe
      ids.toList :+ "i21"
  }

  test("don't write renewed leases, but give running attempts a new one when it opens") {
    val journal = MemoryItemJournal()
    val a       = JournaledItemStore(journal)
    a.saveItem(item("i1").copy(heartbeatMillis = Some(1000L)))
    a.claimItem("i1", "attempt-i1", "w", 1L, 2000L)
    val rows = journal.load()
    a.refreshItemLease("i1", "attempt-i1", 5000L)
    journal.load() shouldBe rows
    def leaseAt(now: Long) = JournaledItemStore(journal, clock = () => now)
      .getItem("i1")
      .flatMap(_.leaseExpiresAtMillis)
    leaseAt(10_000L) shouldBe Some(13_000L)
    leaseAt(0L) shouldBe Some(3000L)
  }

  test("write the items of a fan-out together, also from several threads") {
    val writes  = AtomicInteger()
    val journal =
      new MemoryItemJournal:
        override def write(entries: Seq[(String, Option[String])]): Unit =
          writes.incrementAndGet()
          super.write(entries)
    val s       = JournaledItemStore(journal)
    val threads = (1 to 8).map { t =>
      val items = (1 to 1500).map(i => item(s"i${t}-${i}", runId = s"run-${t}"))
      Thread(() => s.saveItems(scala.util.Random.shuffle(items)))
    }
    threads.foreach(_.start())
    threads.foreach(_.join(60_000L))
    writes.get shouldBe 16
    val again = JournaledItemStore(journal)
    (1 to 8).foreach { t =>
      again.listItems(s"run-${t}", "stage-a").size shouldBe 1500
      again.listItems(s"run-${t}", "stage-a") shouldBe s.listItems(s"run-${t}", "stage-a")
    }
  }

  test("change nothing that couldn't be written") {
    val journal = MemoryItemJournal()
    val s       = JournaledItemStore(journal)
    s.saveItem(item("i1"))
    journal.isDown = true
    intercept[java.io.IOException](s.claimItem("i1", "attempt-i1", "w", 1L, 2L))
    intercept[java.io.IOException](s.saveItem(item("i2")))
    intercept[java.io.IOException](s.deleteItems("run-1"))
    s.listItems("run-1", "stage-a") shouldBe List(item("i1"))
    journal.isDown = false
    s.claimItem("i1", "attempt-i1", "w", 1L, 2L) shouldBe true
  }

  test("delete runs whose last item ended long ago when it opens") {
    val journal                                  = MemoryItemJournal()
    val a                                        = JournaledItemStore(journal)
    def ended(id: String, run: String, at: Long) = a.saveItem(
      item(id, ItemState.Succeeded, run).copy(finishedAtMillis = Some(at))
    )
    ended("a1", "old", 100L)
    ended("a2", "old", 200L)
    ended("b1", "new", 100L)
    ended("b2", "new", 900L)
    ended("c1", "waits", 100L)
    a.saveItem(item("c2", runId = "waits"))
    val b = JournaledItemStore(journal, clock = () => ItemStore.RetentionMillis + 500L)
    Seq("a1", "a2", "b1", "b2", "c1", "c2").filter(b.getItem(_).isDefined) shouldBe
      Seq("b1", "b2", "c1", "c2")
    journal.load().size shouldBe 4
  }

  test("keep an item that is queued again while its old run is deleted") {
    var onDelete = () => ()
    val journal  =
      new MemoryItemJournal:
        override def write(entries: Seq[(String, Option[String])]): Unit =
          if entries.exists(_._2.isEmpty) then
            onDelete()
          super.write(entries)
    val s = JournaledItemStore(journal)
    s.saveItem(item("i1", ItemState.Failed).copy(finishedAtMillis = Some(100L)))
    val resume = Thread(() => s.saveItem(item("i1")))
    onDelete =
      () =>
        resume.start()
        // It ends here only when the deletion doesn't hold it back
        resume.join(500L)
    s.deleteEndedRuns(500L)
    resume.join(60_000L)
    s.getItem("i1") shouldBe Some(item("i1"))
    JournaledItemStore(journal).getItem("i1") shouldBe Some(item("i1"))
  }

end JournaledItemStoreTest
