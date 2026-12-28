package wvlet.lang.runner

import wvlet.lang.runner.FlowRunStore.SlotClaim
import wvlet.uni.test.UniTest
import wvlet.uni.weaver.Weaver

import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.locks.LockSupport
import scala.io.Source
import scala.util.Using

/**
  * The contract every [[FlowRunStore]] keeps. A backend extends this suite with its storage; tests
  * of its own schema or migrations stay in its subclass
  */
abstract class FlowRunStoreSuite extends UniTest:

  /**
    * Runs the body over empty storage. Each call of its argument opens another store on that
    * storage, as another process would
    */
  protected def withStorage(body: (() => FlowRunStore) => Unit): Unit

  /** Whether run slots hold across stores that share the storage, not only within one store */
  protected def claimsAcrossStores: Boolean = true

  protected def withStore(body: FlowRunStore => Unit): Unit = withStorage { open =>
    Using.resource(open())(body)
  }

  protected def record(
      runId: String,
      flowName: String,
      state: String,
      startedAt: Long
  ): FlowRunRecord = FlowRunRecord(
    runId,
    flowName,
    state,
    startedAt,
    finishedAtMillis =
      if state == FlowRunRecord.STATE_RUNNING then
        None
      else
        Some(startedAt + 10)
    ,
    stages = List(
      StageRunRecord("src", "success", 1, None, Some(s"__wv_flow_${runId}_src")),
      StageRunRecord("out", "failed", 2, Some("boom"), None)
    )
  )

  test("find the latest run of a flow that was not skipped") {
    withStore { store =>
      store.save(record("run1", "FlowA", FlowRunRecord.STATE_SUCCESS, 100L))
      store.save(record("run2", "FlowA", FlowRunRecord.STATE_FAILED, 200L))
      store.save(record("run3", "FlowA", FlowRunRecord.STATE_SKIPPED, 300L))
      store.save(record("run4", "FlowB", FlowRunRecord.STATE_SKIPPED, 400L))
      store.latestRunOf("FlowA").map(_.runId) shouldBe Some("run3")
      store.latestExecutedRunOf("FlowA").map(_.runId) shouldBe Some("run2")
      store.latestExecutedRunOf("FlowA", except = Some("run2")).map(_.runId) shouldBe Some("run1")
      store.latestExecutedRunOf("FlowB") shouldBe None
      store.latestExecutedRunOf("FlowA", Some("sales")) shouldBe None
    }
  }

  test("save, get, and list runs most recent first") {
    withStore { store =>
      store.save(record("run1", "FlowA", FlowRunRecord.STATE_FAILED, 100L))
      store.save(record("run2", "FlowB", FlowRunRecord.STATE_RUNNING, 200L))
      store.save(record("run3", "FlowA", FlowRunRecord.STATE_SUCCESS, 300L))

      val r1 = store.get("run1").getOrElse(fail("run1 not found"))
      r1.flowName shouldBe "FlowA"
      r1.state shouldBe FlowRunRecord.STATE_FAILED
      r1.finishedAtMillis shouldBe Some(110L)
      r1.stages.map(_.name) shouldBe List("src", "out")
      r1.stages.head.table shouldBe Some("__wv_flow_run1_src")
      r1.stages.last.error shouldBe Some("boom")

      store.get("run2").get.finishedAtMillis shouldBe None
      store.list().map(_.runId) shouldBe List("run3", "run2", "run1")
      store.latestRunOf("FlowA").get.runId shouldBe "run3"
      store.latestRunOf("NoSuchFlow") shouldBe None
    }
  }

  test("overwrite a run record on save") {
    withStore { store =>
      store.save(record("run1", "FlowA", FlowRunRecord.STATE_RUNNING, 100L))
      val updated = record("run1", "FlowA", FlowRunRecord.STATE_SUCCESS, 100L).copy(stages =
        List(StageRunRecord("src", "success", 1))
      )
      store.save(updated)
      val r = store.get("run1").get
      r.state shouldBe FlowRunRecord.STATE_SUCCESS
      r.stages.size shouldBe 1
      store.list().size shouldBe 1
    }
  }

  test("track cancellation requests") {
    withStore { store =>
      store.save(record("run1", "FlowA", FlowRunRecord.STATE_RUNNING, 100L))
      store.cancelRequested("run1") shouldBe false
      store.requestCancel("run1")
      store.cancelRequested("run1") shouldBe true
      store.clearCancelRequest("run1")
      store.cancelRequested("run1") shouldBe false
    }
  }

  test("delete run records") {
    withStore { store =>
      store.save(record("run1", "FlowA", FlowRunRecord.STATE_SUCCESS, 100L))
      store.requestCancel("run1")
      store.delete("run1")
      store.get("run1") shouldBe None
      store.cancelRequested("run1") shouldBe false
      store.list() shouldBe Nil
    }
  }

  test("claim a slot for a run that was cancelled before it ran") {
    withStore { store =>
      store.save(record("run1", "FlowA", FlowRunRecord.STATE_CANCELLED, 100L))
      val again = record("run1", "FlowA", FlowRunRecord.STATE_RUNNING, 200L)
      store.claimRunSlot(again, concurrencyLimit = 0) shouldBe SlotClaim.NoFreeSlot
      store.get("run1").get.state shouldBe FlowRunRecord.STATE_CANCELLED
      store.claimRunSlot(again, concurrencyLimit = 1) shouldBe SlotClaim.Claimed
      store.get("run1").get.state shouldBe FlowRunRecord.STATE_RUNNING
    }
  }

  test("claim run slots up to the concurrency limit") {
    withStore { store =>
      val first = record("run1", "FlowA", FlowRunRecord.STATE_RUNNING, 100L)
      store.claimRunSlot(first, concurrencyLimit = 2) shouldBe SlotClaim.Claimed
      store.get("run1").get.stages.map(_.name) shouldBe List("src", "out")
      store.claimRunSlot(
        record("run2", "FlowA", FlowRunRecord.STATE_RUNNING, 200L),
        concurrencyLimit = 2
      ) shouldBe SlotClaim.Claimed
      // The limit is reached: the third concurrent run of FlowA is rejected
      store.claimRunSlot(
        record("run3", "FlowA", FlowRunRecord.STATE_RUNNING, 300L),
        concurrencyLimit = 2
      ) shouldBe SlotClaim.NoFreeSlot
      store.get("run3") shouldBe None
      // Other flows have their own slots
      store.claimRunSlot(
        record("runB", "FlowB", FlowRunRecord.STATE_RUNNING, 300L),
        concurrencyLimit = 1
      ) shouldBe SlotClaim.Claimed

      // Finishing a run frees its slot
      store.save(record("run1", "FlowA", FlowRunRecord.STATE_SUCCESS, 100L))
      store.claimRunSlot(
        record("run3", "FlowA", FlowRunRecord.STATE_RUNNING, 300L),
        concurrencyLimit = 2
      ) shouldBe SlotClaim.Claimed
    }
  }

  test("persist and refresh run leases") {
    withStore { store =>
      store.save(
        record("run1", "FlowA", FlowRunRecord.STATE_RUNNING, 100L).copy(leaseExpiresAtMillis =
          Some(1000L)
        )
      )
      store.get("run1").get.leaseExpiresAtMillis shouldBe Some(1000L)

      store.refreshLease("run1", None, 5000L)
      val r = store.get("run1").get
      r.leaseExpiresAtMillis shouldBe Some(5000L)
      // The stage records survive a lease refresh
      r.stages.map(_.name) shouldBe List("src", "out")
      r.isStaleAt(4000L) shouldBe false
      r.isStaleAt(6000L) shouldBe true
      r.effectiveStateAt(6000L) shouldBe FlowRunRecord.STATE_FAILED

      // Terminal records are never stale, regardless of their lease
      store.save(
        record("run2", "FlowA", FlowRunRecord.STATE_SUCCESS, 100L).copy(leaseExpiresAtMillis =
          Some(10L)
        )
      )
      store.get("run2").get.isStaleAt(6000L) shouldBe false
      // A running record without a lease (e.g. written by an older version) is not stale
      store.save(record("run3", "FlowA", FlowRunRecord.STATE_RUNNING, 100L))
      store.get("run3").get.isStaleAt(6000L) shouldBe false
    }
  }

  test("free the run slot of a running record whose lease expired") {
    withStore { store =>
      val now = System.currentTimeMillis()
      // A crashed process left this record running, but its lease has expired
      store.save(
        record("crashed", "FlowA", FlowRunRecord.STATE_RUNNING, 100L).copy(leaseExpiresAtMillis =
          Some(now - 10000)
        )
      )
      store.claimRunSlot(
        record("run2", "FlowA", FlowRunRecord.STATE_RUNNING, 200L).copy(leaseExpiresAtMillis =
          Some(now + 60000)
        ),
        concurrencyLimit = 1
      ) shouldBe SlotClaim.Claimed
      // A run holding a live lease still occupies its slot
      store.claimRunSlot(
        record("run3", "FlowA", FlowRunRecord.STATE_RUNNING, 300L).copy(leaseExpiresAtMillis =
          Some(now + 60000)
        ),
        concurrencyLimit = 1
      ) shouldBe SlotClaim.NoFreeSlot
    }
  }

  test("persist bound arguments and the logical run time") {
    withStore { store =>
      val invoked = record("run1", "FlowA", FlowRunRecord.STATE_SUCCESS, 100L).copy(
        args = Map("segment" -> "'a'", "min_id" -> "3"),
        runTimeMillis = Some(1234L)
      )
      store.save(invoked)
      val r = store.get("run1").getOrElse(fail("run1 not found"))
      r.args shouldBe Map("segment" -> "'a'", "min_id" -> "3")
      r.runTimeMillis shouldBe Some(1234L)
      r.flowCallForm shouldBe "FlowA(min_id = 3, segment = 'a')"

      // Records without arguments keep an empty map and no run time
      store.save(record("run2", "FlowB", FlowRunRecord.STATE_SUCCESS, 200L))
      val plain = store.get("run2").get
      plain.args shouldBe Map.empty
      plain.runTimeMillis shouldBe None
      plain.flowCallForm shouldBe "FlowB"

      // claimRunSlot persists the invocation like save
      val claimed = record("run3", "FlowC", FlowRunRecord.STATE_RUNNING, 300L).copy(
        args = Map("segment" -> "'b'"),
        runTimeMillis = Some(5678L)
      )
      store.claimRunSlot(claimed, concurrencyLimit = 1) shouldBe SlotClaim.Claimed
      store.get("run3").get.args shouldBe Map("segment" -> "'b'")
      store.get("run3").get.runTimeMillis shouldBe Some(5678L)
    }
  }

  test("round-trip sensor liveness fields of waiting stages") {
    withStore { store =>
      val waiting = record("run1", "FlowA", FlowRunRecord.STATE_RUNNING, 100L).copy(stages =
        List(
          StageRunRecord(
            "gate",
            "running",
            1,
            waitingSinceMillis = Some(150L),
            lastPollAtMillis = Some(170L)
          ),
          StageRunRecord("out", "pending", 0)
        )
      )
      store.save(waiting)
      val r = store.get("run1").getOrElse(fail("run1 not found"))
      r.stages.head.waitingSinceMillis shouldBe Some(150L)
      r.stages.head.lastPollAtMillis shouldBe Some(170L)
      r.stages.last.waitingSinceMillis shouldBe None
      r.stages.last.lastPollAtMillis shouldBe None
    }
  }

  test("round-trip stage timings and row counts") {
    withStore { store =>
      store.save(
        record("run1", "FlowA", FlowRunRecord.STATE_SUCCESS, 100L).copy(stages =
          List(
            StageRunRecord(
              "src",
              "success",
              1,
              table = Some("t"),
              startedAtMillis = Some(110L),
              finishedAtMillis = Some(180L),
              rows = Some(12345L),
              version = Some(67L),
              request = Some("01hzzzzzzzzzzzzzzzzzzzzzzz")
            ),
            StageRunRecord("out", "running", 1, startedAtMillis = Some(185L))
          )
        )
      )
      val r   = store.get("run1").getOrElse(fail("run1 not found"))
      val src = r.stages.head
      src.startedAtMillis shouldBe Some(110L)
      src.finishedAtMillis shouldBe Some(180L)
      src.rows shouldBe Some(12345L)
      val out = r.stages.last
      out.startedAtMillis shouldBe Some(185L)
      out.finishedAtMillis shouldBe None
      out.rows shouldBe None
    }
  }

  test("record the project and revision of a run, and find latest runs per project") {
    withStore { store =>
      store.save(record("w1", "daily", FlowRunRecord.STATE_FAILED, 100L))
      store.save(
        record("p1", "daily", FlowRunRecord.STATE_SUCCESS, 200L).copy(
          project = Some("sales"),
          revision = Some(3)
        )
      )
      store.save(
        record("q1", "daily", FlowRunRecord.STATE_CANCELLED, 300L).copy(
          project = Some("ops"),
          revision = Some(1)
        )
      )
      val p1 = store.get("p1").get
      p1.project shouldBe Some("sales")
      p1.revision shouldBe Some(3)
      store.get("w1").get.project shouldBe None
      store.latestRunOf("daily").map(_.runId) shouldBe Some("w1")
      store.latestRunOf("daily", Some("sales")).map(_.runId) shouldBe Some("p1")
      store.latestRunOf("daily", Some("ops")).map(_.runId) shouldBe Some("q1")
      store.latestRunOf("daily", Some("other")) shouldBe None
    }
  }

  test("claim run slots per project") {
    withStore { store =>
      val running = record("w1", "daily", FlowRunRecord.STATE_RUNNING, 100L)
      store.claimRunSlot(running, concurrencyLimit = 1) shouldBe SlotClaim.Claimed
      // Another project's flow of the same name has its own slots
      val sales = record("p1", "daily", FlowRunRecord.STATE_RUNNING, 200L).copy(project =
        Some("sales")
      )
      store.claimRunSlot(sales, concurrencyLimit = 1) shouldBe SlotClaim.Claimed
      store.claimRunSlot(sales.copy(runId = "p2"), concurrencyLimit = 1) shouldBe
        SlotClaim.NoFreeSlot
      store.claimRunSlot(running.copy(runId = "w2"), concurrencyLimit = 1) shouldBe
        SlotClaim.NoFreeSlot
      store.get("p1").get.project shouldBe Some("sales")
    }
  }

  test("list runs that started at the same time in descending run id order") {
    withStore { store =>
      List("run2", "run3", "run1").foreach(id =>
        store.save(record(id, "FlowA", FlowRunRecord.STATE_SUCCESS, 100L))
      )
      store.list().map(_.runId) shouldBe List("run3", "run2", "run1")
      store.latestRunOf("FlowA").map(_.runId) shouldBe Some("run3")
    }
  }

  test("find runs by id in any letter case") {
    withStore { store =>
      store.save(record("01ABC", "FlowA", FlowRunRecord.STATE_RUNNING, 100L))
      store.get("01abc").isDefined shouldBe true
      store.get("01ABC").isDefined shouldBe true
      store.requestCancel("01abc")
      store.cancelRequested("01ABC") shouldBe true
      store.delete("01abc")
      store.get("01ABC") shouldBe None
    }
  }

  test("keep a cancellation request when the run is saved or claims its slot") {
    withStore { store =>
      val run = record("run1", "FlowA", FlowRunRecord.STATE_RUNNING, 100L)
      store.save(run)
      store.requestCancel("run1")
      store.save(run.copy(stages = Nil))
      store.refreshLease("run1", None, 1000L)
      store.cancelRequested("run1") shouldBe true
      store.claimRunSlot(run.copy(leaseExpiresAtMillis = Some(1L)), 2) shouldBe SlotClaim.Claimed
      store.cancelRequested("run1") shouldBe true
    }
  }

  test("ignore a lease refresh of a run that is not recorded") {
    withStore { store =>
      store.refreshLease("missing", None, 1000L)
      store.get("missing") shouldBe None
      store.list() shouldBe Nil
    }
  }

  test("keep runs, leases, and cancellation requests when the store is opened again") {
    withStorage { open =>
      val run = record("run1", "FlowA", FlowRunRecord.STATE_RUNNING, 100L).copy(
        leaseExpiresAtMillis = Some(1000L),
        args = Map("segment" -> "'a'"),
        runTimeMillis = Some(50L),
        project = Some("sales"),
        revision = Some(2)
      )
      Using.resource(open()) { store =>
        store.save(run)
        store.requestCancel("run1")
      }
      Using.resource(open()) { store =>
        store.get("run1") shouldBe Some(run)
        store.cancelRequested("run1") shouldBe true
      }
    }
  }

  test("share runs and cancellation requests between stores") {
    withStorage { open =>
      Using.resources(open(), open()) { (writer, reader) =>
        writer.save(record("run1", "FlowA", FlowRunRecord.STATE_RUNNING, 100L))
        reader.get("run1").isDefined shouldBe true
        reader.requestCancel("run1")
        writer.cancelRequested("run1") shouldBe true
      }
    }
  }

  test("grant concurrent claims no more slots than the limit") {
    val claimers = 6
    val limit    = 2
    withStorage { open =>
      val storeCount =
        if claimsAcrossStores then
          claimers
        else
          1
      val stores = List.fill(storeCount)(open())
      val pool   = Executors.newFixedThreadPool(claimers)
      try
        (1 to 10).foreach { round =>
          val start  = CountDownLatch(1)
          val claims = (0 until claimers).map { i =>
            pool.submit[SlotClaim] { () =>
              start.await()
              stores(i % stores.size).claimRunSlot(
                record(s"run${round}-${i}", s"Flow${round}", FlowRunRecord.STATE_RUNNING, i.toLong)
                  .copy(leaseExpiresAtMillis = Some(System.currentTimeMillis() + 60000)),
                limit
              )
            }
          }
          start.countDown()
          claims.map(_.get(60, TimeUnit.SECONDS)).count(_ == SlotClaim.Claimed) shouldBe limit
          stores.head.list().count(_.flowName == s"Flow${round}") shouldBe limit
        }
      finally
        pool.shutdownNow()
        stores.foreach(_.close())
    }
  }

  /** Runs `background` repeatedly on another thread while the body runs */
  private def whileRepeating(background: () => Unit)(body: => Unit): Unit =
    val stop = AtomicBoolean(false)
    val pool = Executors.newSingleThreadExecutor()
    try
      val loop = pool.submit[Unit] { () =>
        while !stop.get() do
          background()
          // Without a pause, this thread retakes the store's lock at once and starves the body
          LockSupport.parkNanos(100000)
      }
      try
        body
      finally
        stop.set(true)
        loop.get(60, TimeUnit.SECONDS)
    finally
      pool.shutdownNow()

  test("never undo a save or a delete with a concurrent lease refresh") {
    withStore { store =>
      whileRepeating(() => store.refreshLease("run1", None, 5000L)) {
        (1 to 200).foreach { _ =>
          store.save(record("run1", "FlowA", FlowRunRecord.STATE_RUNNING, 100L))
          store.save(record("run1", "FlowA", FlowRunRecord.STATE_SUCCESS, 100L))
          Thread.sleep(1)
          store.get("run1").map(_.state) shouldBe Some(FlowRunRecord.STATE_SUCCESS)
          store.delete("run1")
          Thread.sleep(1)
          store.get("run1") shouldBe None
        }
      }
    }
  }

  test("show readers a run and its stages from the same save") {
    withStorage { open =>
      def run(state: String) = record("run1", "FlowA", state, 100L).copy(stages =
        List(StageRunRecord("a", state, 1), StageRunRecord("b", state, 1))
      )
      Using.resources(open(), open()) { (writer, reader) =>
        writer.save(run(FlowRunRecord.STATE_RUNNING))
        whileRepeating { () =>
          writer.save(run(FlowRunRecord.STATE_SUCCESS))
          writer.save(run(FlowRunRecord.STATE_RUNNING))
        } {
          (1 to 500).foreach { _ =>
            (reader.get("run1").toList ++ reader.list()).foreach { r =>
              r.stages.map(_.state) shouldBe List(r.state, r.state)
            }
          }
        }
      }
    }
  }

  test("show readers a claimed run with its stages") {
    withStorage { open =>
      Using.resources(open(), open()) { (writer, reader) =>
        val run = record("run1", "FlowA", FlowRunRecord.STATE_RUNNING, 100L)
        whileRepeating { () =>
          writer.claimRunSlot(run, concurrencyLimit = 1)
          writer.delete("run1")
        } {
          (1 to 500).foreach { _ =>
            reader.get("run1").foreach(_.stages.map(_.name) shouldBe List("src", "out"))
          }
        }
      }
    }
  }

  test("count a run's own slot as free when it claims again") {
    withStore { store =>
      val run = record("run1", "FlowA", FlowRunRecord.STATE_RUNNING, 100L).copy(owner = Some("a"))
      store.claimRunSlot(run, concurrencyLimit = 1) shouldBe SlotClaim.Claimed
      store.claimRunSlot(run, concurrencyLimit = 1) shouldBe SlotClaim.Claimed
      store.claimRunSlot(run.copy(runId = "run2"), concurrencyLimit = 1) shouldBe
        SlotClaim.NoFreeSlot
    }
  }

  test("let one of many concurrent resumes take a run") {
    withStorage { open =>
      val resumers = 6
      val stores   =
        List.fill(
          if claimsAcrossStores then
            resumers
          else
            1
        )(open())
      val pool = Executors.newFixedThreadPool(resumers)
      try
        (1 to 10).foreach { round =>
          val id = s"run${round}"
          stores.head.save(record(id, "FlowA", FlowRunRecord.STATE_FAILED, 100L))
          val seen   = stores.head.get(id)
          val gate   = CountDownLatch(1)
          val starts = (0 until resumers).map { i =>
            pool.submit[Boolean] { () =>
              gate.await()
              stores(i % stores.size).start(
                record(id, "FlowA", FlowRunRecord.STATE_RUNNING, 200L).copy(owner = Some(s"e${i}")),
                seen
              )
            }
          }
          gate.countDown()
          val won = starts
            .map(_.get(60, TimeUnit.SECONDS))
            .zipWithIndex
            .collect { case (true, i) =>
              s"e${i}"
            }
          won.size shouldBe 1
          stores.head.get(id).flatMap(_.owner) shouldBe won.headOption
        }
      finally
        pool.shutdownNow()
        stores.foreach(_.close())
    }
  }

  // The traces of formal/WvletFormal/FlowRun, which `lake exe flow-run-traces` writes
  private lazy val ownershipTraces: FlowRunStoreSuite.Traces =
    val text =
      Using.resource(
        Source.fromInputStream(
          getClass.getResourceAsStream("/wvlet/lang/runner/flow-run-traces.json")
        )
      )(_.mkString)
    Weaver.of[FlowRunStoreSuite.Traces].fromJson(text)

  private def replayOwnership(
      start: (FlowRunStore, FlowRunRecord, Option[FlowRunRecord]) => Boolean
  ): Unit = withStore { store =>
    ownershipTraces.runs.size shouldBe 68
    ownershipTraces
      .runs
      .zipWithIndex
      .foreach { (trace, i) =>
        val runId             = s"trace${i}"
        def lease(b: Boolean) =
          if b then
            Long.MaxValue
          else
            1L
        def recordOf(r: FlowRunStoreSuite.Run) = FlowRunRecord(
          runId,
          // Its own flow, so that other traces hold none of its slots
          s"Flow${i}",
          if r.running then
            FlowRunRecord.STATE_RUNNING
          else
            FlowRunRecord.STATE_FAILED
          ,
          startedAtMillis = r.body,
          leaseExpiresAtMillis = Option.when(r.running)(lease(r.fresh)),
          stages = List(StageRunRecord("src", "running", r.body.toInt)),
          owner = r.owner.map(n => s"exec${n}")
        )
        var seen = Map.empty[Int, Option[FlowRunRecord]]
        trace
          .steps
          .zipWithIndex
          .foreach { (step, k) =>
            val applied =
              step.op match
                case "read" =>
                  seen += step.process.get -> store.get(runId)
                  None
                case "start" =>
                  val from = seen.getOrElse(step.process.get, None)
                  Some(start(store, recordOf(step.record.get), from))
                case "save" =>
                  Some(store.save(recordOf(step.record.get)))
                case "refresh" =>
                  Some(
                    store.refreshLease(
                      runId,
                      step.owner.map(n => s"exec${n}"),
                      lease(step.fresh.get)
                    )
                  )
                case "delete" =>
                  store.delete(runId)
                  Some(true)
            // A lease of an ended run means nothing
            def observed(r: FlowRunRecord) =
              if r.isTerminal then
                r.copy(leaseExpiresAtMillis = None)
              else
                r
            val at = s"${trace.name}, step ${k + 1} (${step.op})"
            (at, applied) shouldBe (at, step.applied)
            (at, store.get(runId).map(observed)) shouldBe (at, step.after.map(recordOf))
          }
      }
  }

  test("let only the owner change a run, as the Lean model does") {
    replayOwnership((store, record, seen) => store.start(record, seen))
  }

  test("check the owner when a run claims a slot, as the Lean model does") {
    replayOwnership { (store, record, seen) =>
      val claim = store.claimRunSlot(record, 1, seen)
      // No other run of the flow holds a slot
      claim shouldNotBe SlotClaim.NoFreeSlot
      claim == SlotClaim.Claimed
    }
  }

  test("tell a run that waits for a slot from one that another process took") {
    withStore { store =>
      val lease                              = Some(Long.MaxValue)
      def running(id: String, owner: String) = record(id, "FlowA", FlowRunRecord.STATE_RUNNING, 1L)
        .copy(owner = Some(owner), leaseExpiresAtMillis = lease)
      store.claimRunSlot(running("run1", "a"), 1) shouldBe SlotClaim.Claimed
      store.claimRunSlot(running("run2", "a"), 1) shouldBe SlotClaim.NoFreeSlot
      store.start(running("run2", "b"), None) shouldBe true
      // Both without and with a free slot
      store.claimRunSlot(running("run2", "a"), 1) shouldBe SlotClaim.RunLost
      store.claimRunSlot(running("run2", "a"), 2) shouldBe SlotClaim.RunLost
      store.get("run2").flatMap(_.owner) shouldBe Some("b")
    }
  }

end FlowRunStoreSuite

object FlowRunStoreSuite:
  case class Run(owner: Option[Int] = None, running: Boolean, fresh: Boolean, body: Long)
  case class Step(
      op: String,
      process: Option[Int] = None,
      owner: Option[Int] = None,
      fresh: Option[Boolean] = None,
      record: Option[Run] = None,
      applied: Option[Boolean] = None,
      after: Option[Run] = None
  )

  case class Trace(name: String, steps: List[Step])
  case class Traces(runs: List[Trace])
