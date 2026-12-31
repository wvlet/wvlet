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
package wvlet.lang.server.job

import wvlet.uni.test.UniTest

import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import scala.collection.mutable

/** What [[JobAdmission]] adds to the queues: starting jobs, and the runs of limited flows */
class JobAdmissionTest extends UniTest:

  private val batch = QueuePath.parse("batch")

  private class Env(maxRunning: Int = 10):
    val started   = mutable.ListBuffer.empty[String]
    val admission = JobAdmission(
      QueueLimits(Some(maxRunning), Some(100)),
      QueueConfig.parse("""{"queues": {"batch": {"maxRunning": 3}}}""")
    )

    def submit(id: String, flow: Option[(String, Int)] = None, queue: QueuePath = batch): Unit =
      admission.submit(id, queue, id, flow)(() => started += id) shouldBe None
      admission.ready(id)

    def flowUsage(flow: String): Option[(Int, Int)] = admission
      .usage
      .get(batch / JobAdmission.flowQueue(flow))

  /** Wait until a queue has these stages, running and waiting */
  private def awaitStages(
      admission: JobAdmission,
      queue: QueuePath,
      expected: Option[(Int, Int)]
  ): Unit =
    val deadline = System.currentTimeMillis() + 10000
    while admission.stageUsage.get(queue) != expected && System.currentTimeMillis() < deadline do
      Thread.sleep(5)
    admission.stageUsage.get(queue) shouldBe expected

  test("should run only as many runs of a flow as it allows, beside the queue's other jobs") {
    val e = Env()
    e.submit("daily-1", Some("sales.daily" -> 1))
    e.submit("daily-2", Some("sales.daily" -> 1))
    e.submit("query-1")
    e.submit("hourly-1", Some("sales.hourly" -> 1))
    e.started.toList shouldBe List("daily-1", "query-1", "hourly-1")
    e.flowUsage("sales.daily") shouldBe Some((1, 1))
    e.admission.usage(batch) shouldBe (3, 1)

    // The queue has a free slot now, but the flow has none
    e.admission.finish("query-1")
    e.started.size shouldBe 3
    e.admission.finish("daily-1")
    e.started.last shouldBe "daily-2"
    e.admission.finish("daily-2")
    e.flowUsage("sales.daily") shouldBe None
  }

  test("should let stages run beside the runs that fill their queue, within its limit") {
    val e = Env()
    (1 to 3).foreach(i => e.submit(s"run-${i}"))
    val held    = (1 to 3).map(_ => e.admission.acquireStage(batch))
    val entered = CountDownLatch(1)
    val waiter  = Thread(() =>
      val slot = e.admission.acquireStage(batch)
      entered.countDown()
      slot.close()
    )
    waiter.start()
    awaitStages(e.admission, batch, Some((3, 1)))
    entered.getCount shouldBe 1L
    // Closing twice frees one slot
    held.head.close()
    held.head.close()
    entered.await(10, TimeUnit.SECONDS) shouldBe true
    waiter.join()

    // A stage that is stopped while it waits leaves nothing behind
    val again       = e.admission.acquireStage(batch)
    val interrupted = Thread(() =>
      try
        e.admission.acquireStage(batch).close()
      catch
        case _: InterruptedException =>
          ()
    )
    interrupted.start()
    awaitStages(e.admission, batch, Some((3, 1)))
    interrupted.interrupt()
    interrupted.join()
    (again +: held.tail).foreach(_.close())
    e.admission.stageUsage.get(batch) shouldBe None
    e.admission.usage(batch) shouldBe (3, 0)
  }

  test("should count the jobs that only a missing worker holds back") {
    var short     = Map(JobResource.Workers -> "no worker")
    val started   = mutable.ListBuffer.empty[String]
    val admission = JobAdmission(
      QueueLimits(Some(10), Some(100)),
      QueueConfig.parse(
        "{\"queues\": {\"batch\": {\"maxRunning\": 3}, \"one\": {\"maxRunning\": 1}}}"
      ),
      shortage = () => short
    )
    def submit(id: String, queue: String, session: String, engine: JobEngine): Unit =
      admission.submit(id, QueuePath.parse(queue), session, engine = engine)(() =>
        started += id
      ) shouldBe None
      admission.ready(id)
    admission.heldBack shouldBe Map.empty
    // The queues allow 3 and 1 of them, and the last two share a session
    (1 to 5).foreach(i => submit(s"b${i}", "batch", s"b${i}", JobEngine.Cluster))
    (1 to 2).foreach(i => submit(s"o${i}", "one", s"o${i}", JobEngine.Cluster))
    (1 to 2).foreach(i => submit(s"d${i}", "default", "same", JobEngine.Cluster))
    // A flow run waits for no engine itself
    submit("run", "default", "run", JobEngine.Coordinator)
    started.toList shouldBe List("run")
    admission.heldBack shouldBe Map(JobResource.Workers -> 5)
    short = Map.empty
    admission.poll()
    started.size shouldBe 6
    admission.heldBack shouldBe Map.empty
  }

  test("should count jobs without a worker behind older jobs that wait for the CPU") {
    val admission = JobAdmission(
      QueueLimits(Some(2), Some(100)),
      QueueConfig.parse("{}"),
      shortage = () => Map(JobResource.Workers -> "no worker", JobResource.Cpu -> "busy")
    )
    def submit(id: String, session: String, engine: JobEngine): Unit =
      admission.submit(id, QueuePath.parse("q"), session, engine = engine)(() => ()) shouldBe None
      admission.ready(id)
    // One runs even on a busy machine
    (1 to 4).foreach(i => submit(s"l${i}", s"l${i}", JobEngine.Local))
    submit("c", "l4", JobEngine.Cluster)
    admission.heldBack.get(JobResource.Workers) shouldBe Some(1)
  }

  test("should tell why a job waits, and start it once its limit is raised") {
    val e                      = Env(maxRunning = 4)
    def reason(id: String)     = e.admission.waitingReason(id)
    def set(q: String, n: Int) = e
      .admission
      .setOverrides(Map(QueuePath.parse(q) -> QueueOverride(maxRunning = Some(n))))
    e.submit("daily-1", Some("daily" -> 1))
    e.submit("daily-2", Some("daily" -> 1))
    reason("daily-1") shouldBe None
    reason("daily-2") shouldBe Some("the flow is at 1/1 running")
    e.submit("q1")
    e.submit("q2")
    e.submit("q3")
    reason("q3") shouldBe Some("queue 'batch' is at 3/3 running")
    e.admission.waitingReasons(_ => true)(batch) shouldBe "the flow is at 1/1 running"

    set("batch", 5)
    e.started.last shouldBe "q3"
    e.submit("q4")
    reason("q4") shouldBe Some("the server is at 4/4 running")
    e.admission.limitsOf(batch).maxRunning shouldBe Some(5)
    (e.admission.isChanged(batch), e.admission.isChanged(QueuePath.default)) shouldBe (true, false)

    // Lowering a limit stops nothing, and going back restores the file's
    set("batch", 1)
    e.admission.usage(batch) shouldBe (4, 2)
    e.admission.setOverrides(Map.empty)
    e.admission.limitsOf(batch).maxRunning shouldBe Some(3)
    set("", 6)
    e.started.size shouldBe 4
    reason("q4") shouldBe Some("queue 'batch' is at 4/3 running")
  }

  test("should let a started flow go on when its queue is held") {
    val e = Env(maxRunning = 4)
    e.submit("daily-1", Some("daily" -> 1))
    e.admission.setOverrides(Map(QueuePath.root -> QueueOverride(maxRunning = Some(0))))
    e.submit("q1")
    e.started.toSeq shouldBe Seq("daily-1")
    // Would wait forever without a slot
    e.admission.acquireStage(batch).close()
  }

  test("should keep the jobs accepted before a restart, over the limit on waiting jobs") {
    val admission          = JobAdmission(QueueLimits(Some(1), Some(1)), QueueConfig.default)
    def submit(id: String) =
      val full = admission.submit(id, QueuePath.default, id)(() => ())
      if full.isEmpty then
        admission.ready(id)
      full.isEmpty
    admission.acceptingAll(Seq("a", "b", "c", "d").map(submit)) shouldBe Seq.fill(4)(true)
    admission.usage(QueuePath.default) shouldBe (1, 3)
    submit("e") shouldBe false
  }

  test("should not name a queue the caller can't see as the reason") {
    val admission = JobAdmission(
      QueueLimits(Some(10)),
      QueueConfig.parse("""{"queues": {"batch": {"queues": {"${org}": {"maxRunning": 1}}}}}""")
    )
    val globex = QueuePath.parse("batch/globex")
    Seq("a", "b").foreach { id =>
      admission.submit(id, globex, id)(() => ()) shouldBe None
      admission.ready(id)
    }
    admission.waitingReasons(_ => true)(QueuePath.root) shouldContain "batch/globex"
    admission.waitingReasons(_ != globex) shouldBe Map.empty
  }

  test("should tell when a job waits for its session or for memory") {
    var free      = true
    val admission = JobAdmission(
      QueueLimits(Some(4), Some(100)),
      QueueConfig.default,
      shortage =
        () =>
          if free then
            Map.empty
          else
            Map(JobResource.Memory -> "the engine's memory is full (104% of its pool)")
    )
    def submit(id: String, session: String) =
      admission.submit(id, QueuePath.default, session)(() => ()) shouldBe None
      admission.ready(id)
    submit("a1", "a")
    submit("a2", "a")
    free = false
    submit("b1", "b")
    admission.waitingReason("a2") shouldBe Some("another job of its session is running")
    admission.waitingReason("b1") shouldBe Some("the engine's memory is full (104% of its pool)")

    // Memory is free again, though no job ended
    free = true
    admission.poll()
    admission.usage(QueuePath.root) shouldBe (2, 1)
  }

  test("should let jobs of remote engines start while the machine is busy, up to their limit") {
    val trino     = JobEngine.Remote("trino")
    val admission = JobAdmission(
      QueueLimits(Some(10)),
      QueueConfig.parse("""{"engines": {"trino": {"maxRunning": 2}}}"""),
      shortage = () => Map(JobResource.Cpu -> "the server's CPUs are busy"),
      stageEngine = (_, connector) => connector.fold(trino)(_ => JobEngine.Local)
    )
    val started                               = mutable.ListBuffer.empty[String]
    def submit(id: String, engine: JobEngine) =
      admission.submit(id, QueuePath.default, id, engine = engine)(() => started += id)
      admission.ready(id)
    submit("local-1", JobEngine.Local)
    submit("local-2", JobEngine.Local)
    submit("flow-1", JobEngine.Coordinator)
    submit("trino-1", trino)
    // The stages of flows and the queries share the engine
    val stage = admission.acquireStage(QueuePath.default)
    submit("trino-2", trino)
    submit("snowflake-1", JobEngine.Remote("snowflake"))
    started.toList shouldBe List("local-1", "flow-1", "trino-1", "snowflake-1")
    admission.waitingReason("local-2") shouldBe Some("the server's CPUs are busy")
    admission.waitingReason("trino-2") shouldBe Some("engine 'trino' is at 2/2 running")
    stage.close()
    started.last shouldBe "trino-2"

    // A stage that names a connector counts on its engine: local-1 runs, so this one waits
    val waiter = Thread(() => admission.acquireStage(QueuePath.default, Some("duckdb")).close())
    waiter.start()
    awaitStages(admission, QueuePath.default, Some((0, 1)))
    admission.finish("local-1")
    waiter.join(10000)
    waiter.isAlive shouldBe false
  }

  test("should hold the cluster's jobs while no worker lives or its workers lack memory") {
    var lacks: Map[JobResource, String] = Map(JobResource.Workers -> "no worker")
    val started                         = mutable.ListBuffer.empty[String]
    val admission                       = JobAdmission(
      QueueLimits(Some(10)),
      QueueConfig.parse("""{"queues": {"batch": {"target": "cluster"}}}"""),
      shortage = () => lacks,
      stageEngine = (_, _) => JobEngine.Cluster
    )
    def submit(id: String, engine: JobEngine) =
      admission.submit(id, batch, id, engine = engine)(() => started += id)
      admission.ready(id)
    submit("c1", JobEngine.Cluster)
    submit("c2", JobEngine.Cluster)
    submit("local", JobEngine.Local)
    started.toList shouldBe List("local")
    admission.waitingReason("c1") shouldBe Some("no worker")

    // One always runs, since only running jobs release the workers' memory
    lacks = Map(JobResource.WorkerMemory -> "workers are full")
    admission.poll()
    started.toList shouldBe List("local", "c1")
    admission.waitingReason("c2") shouldBe Some("workers are full")
    // CPUs of the server don't hold back work of the workers, but its memory does
    lacks = Map(JobResource.Cpu -> "busy", JobResource.Memory -> "full")
    admission.waitingReason("c2") shouldBe Some("full")
    lacks = Map(JobResource.Cpu -> "busy")
    admission.poll()
    started.last shouldBe "c2"

    // Stages of flows wait like queries, and count beside them
    lacks = Map(JobResource.WorkerMemory -> "workers are full")
    val stage = Thread(() => admission.acquireStage(batch, jobId = Some("run")).close())
    stage.start()
    awaitStages(admission, batch, Some((0, 1)))
    admission.waitingReason("run") shouldBe Some("a stage waits: workers are full")
    admission.waitingReasons(_ => true)(batch) shouldBe "a stage waits: workers are full"
    admission.finish("c1")
    admission.finish("c2")
    stage.join(10000)
    stage.isAlive shouldBe false
    admission.waitingReason("run") shouldBe None
  }

  test("should give each org's queue the changes of the queue it is created from") {
    val admission = JobAdmission(
      QueueLimits(Some(10)),
      QueueConfig.parse(
        """{"queues": {"batch": {"queues": {"${org}": {"maxRunning": 2, "weight": 3}}}}}"""
      )
    )
    admission.setOverrides(
      Map(
        QueuePath.parse("batch/${org}") -> QueueOverride(maxRunning = Some(4)),
        QueuePath.parse("batch/acme")   -> QueueOverride(weight = Some(9))
      )
    )
    admission.isChanged(QueuePath.parse("batch/beta")) shouldBe true
    admission.limitsOf(QueuePath.parse("batch/beta")) shouldBe QueueLimits(Some(4), weight = 3)
    admission.limitsOf(QueuePath.parse("batch/acme")) shouldBe QueueLimits(Some(4), weight = 9)
  }

  test("should apply the limit of a flow's newest revision to the runs that wait") {
    val e = Env()
    e.submit("run-1", Some("daily" -> 1))
    e.submit("run-2", Some("daily" -> 1))
    e.submit("run-3", Some("daily" -> 3))
    e.started.toList shouldBe List("run-1", "run-2", "run-3")
  }

  test("should not start a cancelled job, nor any job once closed") {
    val e = Env(maxRunning = 1)
    e.submit("a")
    e.submit("b")
    e.submit("c")
    e.admission.cancel("b") shouldBe true
    e.admission.cancel("a") shouldBe false
    e.admission.finish("a")
    e.started.toList shouldBe List("a", "c")
    e.submit("d")
    e.admission.close()
    e.admission.finish("c")
    e.started.toList shouldBe List("a", "c")
  }

  test("should give a freed engine to a waiting stage before a job, also once closed") {
    val trino     = JobEngine.Remote("trino")
    val admission = JobAdmission(
      QueueLimits(Some(10)),
      QueueConfig.parse("""{"engines": {"trino": {"maxRunning": 1}}}"""),
      stageEngine = (_, _) => trino
    )
    val started            = mutable.ListBuffer.empty[String]
    def submit(id: String) =
      admission.submit(id, QueuePath.default, id, engine = trino)(() => started += id)
      admission.ready(id)
    def waitingStage(): (Thread, CountDownLatch) =
      val end    = CountDownLatch(1)
      val thread = Thread { () =>
        val slot = admission.acquireStage(QueuePath.default)
        end.await(30, TimeUnit.SECONDS)
        slot.close()
      }
      thread.start()
      thread -> end

    submit("a")
    submit("b")
    val (first, endFirst) = waitingStage()
    awaitStages(admission, QueuePath.default, Some((0, 1)))
    admission.finish("a")
    awaitStages(admission, QueuePath.default, Some((1, 0)))
    started.toList shouldBe List("a")

    // The runs that go on after a close need their stages
    val (second, endSecond) = waitingStage()
    awaitStages(admission, QueuePath.default, Some((1, 1)))
    admission.close()
    endFirst.countDown()
    first.join(10000)
    awaitStages(admission, QueuePath.default, Some((1, 0)))
    endSecond.countDown()
    second.join(10000)
    started.toList shouldBe List("a")
  }

  test("should let a running query move to another engine only below that engine's limit") {
    val hive      = JobEngine.Remote("hive")
    var isShort   = false
    val started   = mutable.ListBuffer.empty[String]
    val admission = JobAdmission(
      QueueLimits(Some(10), Some(100)),
      QueueConfig.parse("""{"queues": {"batch": {}}, "engines": {"hive": {"maxRunning": 2}}}"""),
      shortage = () => Map(JobResource.Memory -> "no memory").filter(_ => isShort)
    )
    def submit(id: String): Unit =
      admission.submit(id, batch, id, engine = hive)(() => started += id) shouldBe None
      admission.ready(id)
    submit("q1")
    val room = admission.roomOn(hive)
    room.isDefined shouldBe true
    admission.roomOn(hive) shouldBe None
    // A job waits for the query that moved, too
    submit("q2")
    started.toList shouldBe List("q1")
    room.get.close()
    room.get.close()
    started.toList shouldBe List("q1", "q2")
    admission.roomOn(hive) shouldBe None

    admission.roomOn(JobEngine.Local).isDefined shouldBe true
    isShort = true
    admission.roomOn(JobEngine.Local) shouldBe None
  }

end JobAdmissionTest
