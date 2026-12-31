package wvlet.lang.runner.activity

import wvlet.uni.test.UniTest

import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import scala.util.Using

/**
  * The contract every [[ItemStore]] keeps besides the fenced transitions of the Lean model, which
  * [[ActivityModelConformanceTest]] replays. A backend extends this suite with its storage
  */
abstract class ItemStoreSuite extends UniTest:

  /**
    * Runs the body over empty storage. Each call of its argument opens another store on that
    * storage, as another process would; a store without shared storage returns the same one
    */
  protected def withStorage(body: (() => ItemStore) => Unit): Unit

  protected def withStore(body: ItemStore => Unit): Unit = withStorage { open =>
    Using.resource(open())(body)
  }

  protected def item(
      itemId: String,
      state: ItemState = ItemState.Queued,
      runId: String = "run-1",
      stageName: String = "stage-a"
  ): ItemRecord = ItemRecord(
    itemId = itemId,
    runId = runId,
    stageName = stageName,
    itemKey = s"key-${itemId}",
    state = state.stateName,
    attemptId = s"attempt-${itemId}",
    attempts = 1
  )

  /** Runs `body(i)` for i < n at the same time and returns the results */
  private def race[A](n: Int)(body: Int => A): Seq[A] =
    val pool = Executors.newFixedThreadPool(n)
    try
      val start = CountDownLatch(1)
      val tasks = (0 until n).map { i =>
        pool.submit[A] { () =>
          start.await()
          body(i)
        }
      }
      start.countDown()
      tasks.map(_.get(60, TimeUnit.SECONDS))
    finally
      pool.shutdownNow()

  test("round-trip every field of an item") {
    withStore { store =>
      val full = item("i1", ItemState.Running).copy(
        attempts = 3,
        output = Some("""{"result":"ok"}"""),
        error = Some("it's \"quoted\"\nトークン"),
        startedAtMillis = Some(1000L),
        finishedAtMillis = Some(2000L),
        leaseExpiresAtMillis = Some(61_000L),
        activityType = Some("agent"),
        input = Some("""{"x":"1"}"""),
        timeoutMillis = Some(5000L),
        heartbeatMillis = Some(100L),
        workerId = Some("worker-1")
      )
      store.saveItem(full)
      store.getItem("i1") shouldBe Some(full)
      // Saving again replaces every field, including those that became empty
      store.saveItem(item("i1"))
      store.getItem("i1") shouldBe Some(item("i1"))
      store.getItem("missing") shouldBe None
    }
  }

  test("list the items of one stage in insertion order") {
    withStore { store =>
      List("c", "a", "b").foreach(id => store.saveItem(item(id)))
      store.saveItem(item("other-stage", stageName = "stage-b"))
      store.saveItem(item("other-run", runId = "run-2"))
      // Updating an item keeps its place
      store.saveItem(item("c", ItemState.Succeeded))
      store.claimItem("a", "attempt-a", "worker", 0L, 1000L) shouldBe true
      store.listItems("run-1", "stage-a").map(_.itemId) shouldBe List("c", "a", "b")
      store.listItems("run-1", "no-stage") shouldBe Nil
    }
  }

  test("page and count items by state") {
    withStore { store =>
      (1 to 5).foreach { i =>
        val state =
          if i % 2 == 0 then
            ItemState.Failed
          else
            ItemState.Succeeded
        store.saveItem(item(s"i${i}", state))
      }
      store.saveItem(item("other-run", ItemState.Failed, runId = "run-2"))
      def page(state: Option[ItemState], offset: Int, limit: Int): List[String] = store
        .listItemsPage("run-1", "stage-a", state.map(_.stateName), offset, limit)
        .map(_.itemId)
      page(None, 0, 2) shouldBe List("i1", "i2")
      page(None, 4, 2) shouldBe List("i5")
      page(None, 5, 2) shouldBe Nil
      page(Some(ItemState.Succeeded), 1, 5) shouldBe List("i3", "i5")
      store.countItemsByState("run-1", "stage-a") shouldBe Map("succeeded" -> 3, "failed" -> 2)
      store.countItemsByState("run-1", "no-stage") shouldBe Map.empty
    }
  }

  test("list the active items of every run") {
    withStore { store =>
      ItemState
        .values
        .zipWithIndex
        .foreach { (state, i) =>
          store.saveItem(item(state.stateName, state, runId = s"run-${i}"))
        }
      store.listActiveItems().map(_.itemId) shouldBe
        ItemState.values.filterNot(_.isTerminal).map(_.stateName).toList
    }
  }

  test("record the worker, start, and lease of a claim") {
    withStore { store =>
      store.saveItem(item("i1"))
      store.claimItem("i1", "attempt-i1", "worker-1", 100L, 1100L) shouldBe true
      store.getItem("i1") shouldBe
        Some(
          item("i1", ItemState.Running).copy(
            workerId = Some("worker-1"),
            startedAtMillis = Some(100L),
            leaseExpiresAtMillis = Some(1100L)
          )
        )
    }
  }

  test("record a result and end the lease") {
    withStore { store =>
      val running = item("i1", ItemState.Running).copy(leaseExpiresAtMillis = Some(1100L))
      store.saveItem(running)
      store.reportResult("i1", "attempt-i1", "succeeded", Some("{}"), None, 200L) shouldBe true
      store.getItem("i1") shouldBe
        Some(
          item("i1", ItemState.Succeeded).copy(output = Some("{}"), finishedAtMillis = Some(200L))
        )
    }
  }

  test("refuse every operation of an attempt that a retry replaced") {
    withStore { store =>
      val retried = item("i1").copy(attemptId = "attempt-2", attempts = 2)
      store.saveItem(item("i1", ItemState.Running))
      store.saveItem(retried)
      val old = "attempt-i1"
      store.claimItem("i1", old, "worker", 0L, 1000L) shouldBe false
      store.markCancelling("i1", old) shouldBe false
      store.reportResult("i1", old, "succeeded", Some("{}"), None, 200L) shouldBe false
      store.refreshItemLease("i1", old, 9999L)
      store.getItem("i1") shouldBe Some(retried)
    }
  }

  test("accept a late result of an uncertain attempt once") {
    withStore { store =>
      store.saveItem(item("i1", ItemState.Running))
      def report(state: ItemState, error: Option[String]): Boolean = store.reportResult(
        "i1",
        "attempt-i1",
        state.stateName,
        None,
        error,
        200L
      )
      report(ItemState.Uncertain, Some("lease expired")) shouldBe true
      report(ItemState.Succeeded, None) shouldBe true
      report(ItemState.Failed, Some("too late")) shouldBe false
      store.getItem("i1").map(r => (r.state, r.error)) shouldBe Some(("succeeded", None))
    }
  }

  test("refuse operations on an item that is not recorded") {
    withStore { store =>
      store.claimItem("missing", "a", "worker", 0L, 1000L) shouldBe false
      store.markCancelling("missing", "a") shouldBe false
      store.reportResult("missing", "a", "succeeded", None, None, 0L) shouldBe false
      store.refreshItemLease("missing", "a", 1000L)
      store.getItem("missing") shouldBe None
    }
  }

  test("refresh the lease of the current attempt") {
    withStore { store =>
      store.saveItem(item("i1", ItemState.Running))
      store.refreshItemLease("i1", "attempt-i1", 99_999L)
      store.getItem("i1").flatMap(_.leaseExpiresAtMillis) shouldBe Some(99_999L)
    }
  }

  test("delete the items of one run") {
    withStore { store =>
      store.saveItem(item("i1"))
      store.saveItem(item("i2", stageName = "stage-b"))
      store.saveItem(item("i3", runId = "run-2"))
      store.deleteItems("run-1")
      store.listActiveItems().map(_.itemId) shouldBe List("i3")
    }
  }

  test("delete the runs whose last item ended before a time") {
    withStore { store =>
      def ended(id: String, run: String, at: Option[Long], state: ItemState = ItemState.Succeeded) =
        store.saveItem(item(id, state, run).copy(finishedAtMillis = at))
      ended("a1", "old", Some(100L))
      ended("a2", "old", Some(200L), ItemState.Cancelled)
      ended("b1", "new", Some(100L))
      ended("b2", "new", Some(900L))
      ended("c1", "waits", Some(100L))
      store.saveItem(item("c2", runId = "waits"))
      ended("d1", "unknown", None)
      store.deleteEndedRuns(500L)
      Seq("a1", "a2", "b1", "b2", "c1", "c2", "d1").filter(store.getItem(_).isDefined) shouldBe
        Seq("b1", "b2", "c1", "c2", "d1")
    }
  }

  test("let one of several concurrent claims win") {
    withStorage { open =>
      val stores = List.fill(4)(open())
      try (1 to 20).foreach { round =>
          val id = s"i${round}"
          stores.head.saveItem(item(id))
          val won =
            race(stores.size) { i =>
              stores(i).claimItem(id, s"attempt-${id}", s"worker-${i}", 0L, 1000L)
            }
          won.count(identity) shouldBe 1
          stores.head.getItem(id).flatMap(_.workerId) shouldBe Some(s"worker-${won.indexOf(true)}")
        }
      finally stores.foreach(_.close())
    }
  }

  test("keep the first of several concurrent results") {
    withStorage { open =>
      val stores = List.fill(4)(open())
      try (1 to 20).foreach { round =>
          val id = s"i${round}"
          stores.head.saveItem(item(id, ItemState.Running))
          val accepted =
            race(stores.size) { i =>
              stores(i).reportResult(
                id,
                s"attempt-${id}",
                "succeeded",
                Some(s"${i}"),
                None,
                i.toLong
              )
            }
          accepted.count(identity) shouldBe 1
          stores.head.getItem(id).flatMap(_.output) shouldBe Some(s"${accepted.indexOf(true)}")
        }
      finally stores.foreach(_.close())
    }
  }

end ItemStoreSuite
