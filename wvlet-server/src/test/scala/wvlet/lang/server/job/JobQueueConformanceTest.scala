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

import wvlet.lang.access.AccessAudit
import wvlet.lang.access.AccessControl
import wvlet.lang.api.v1.job.JobInfo
import wvlet.lang.api.v1.job.JobKind
import wvlet.lang.api.v1.job.JobSpec
import wvlet.lang.api.v1.job.JobState
import wvlet.lang.api.v1.job.TaskSpec
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.JSONArray
import wvlet.uni.json.JSON.JSONBoolean
import wvlet.uni.json.JSON.JSONLong
import wvlet.uni.json.JSON.JSONObject
import wvlet.uni.json.JSON.JSONString
import wvlet.uni.json.JSON.JSONValue
import wvlet.uni.test.UniTest

import java.time.Instant
import scala.io.Source
import scala.util.Using

/**
  * Replays the traces of the Lean model of job admission (formal/WvletFormal/JobQueue, exported by
  * `lake exe job-queue-traces`) against [[JobQueues]], those of the job record against
  * [[JobStore]], and those of the placement of tasks against [[TaskPlacement]]
  */
class JobQueueConformanceTest extends UniTest:

  private val fixture: Map[String, JSONValue] =
    val text =
      Using.resource(
        Source.fromInputStream(
          getClass.getResourceAsStream("/wvlet/lang/server/job/job-queue-traces.json")
        )
      )(_.mkString)
    obj(JSON.parse(text))

  private def obj(v: JSONValue): Map[String, JSONValue] =
    v match
      case JSONObject(entries) =>
        entries.toMap
      case other =>
        fail(s"Expected a JSON object: ${other.toJSON}")

  extension (m: Map[String, JSONValue])
    private def list(key: String): List[JSONValue] =
      m(key) match
        case JSONArray(elems) =>
          elems.toList
        case other =>
          fail(s"Expected an array at ${key}: ${other.toJSON}")

    private def str(key: String): String =
      m(key) match
        case JSONString(s) =>
          s
        case other =>
          fail(s"Expected a string at ${key}: ${other.toJSON}")

    private def bool(key: String): Boolean =
      m(key) match
        case JSONBoolean(b) =>
          b
        case other =>
          fail(s"Expected a boolean at ${key}: ${other.toJSON}")

    private def intOpt(key: String): Option[Int] = m
      .get(key)
      .map {
        case JSONLong(n) =>
          n.toInt
        case other =>
          fail(s"Expected a number at ${key}: ${other.toJSON}")
      }

    private def int(key: String): Int = intOpt(key).getOrElse(fail(s"No ${key}"))

  end extension

  private def queueOf(q: Map[String, JSONValue]): (QueuePath, QueueLimits) =
    QueuePath.parse(q.str("path")) ->
      QueueLimits(q.intOpt("maxRunning"), q.intOpt("maxQueued"), q.int("weight"), q.int("priority"))

  private val trees: Map[String, Map[QueuePath, QueueLimits]] =
    fixture
      .list("trees")
      .map(obj)
      .map { t =>
        t.str("name") -> t.list("queues").map(obj).map(queueOf).toMap
      }
      .toMap

  // The model numbers its engines
  private val engines = Vector(
    JobEngine.Local,
    JobEngine.Cluster,
    JobEngine.Remote("a"),
    JobEngine.Remote("b")
  )

  private val resources = Map(
    "memory"       -> JobResource.Memory,
    "cpu"          -> JobResource.Cpu,
    "workers"      -> JobResource.Workers,
    "workerMemory" -> JobResource.WorkerMemory
  )

  test("queues admit and start jobs as the model does") {
    val runs = fixture.list("runs").map(obj)
    runs.size shouldBe 160
    runs
      .zipWithIndex
      .foreach { (run, i) =>
        var limits = trees(run.str("tree"))
        val queues = JobQueues(q => limits(q))
        run
          .list("ops")
          .map(obj)
          .zipWithIndex
          .foreach { (op, k) =>
            val step = s"run ${i} (${run.str("tree")}), op ${k}"
            op.str("op") match
              case "submit" =>
                val id   = op.intOpt("id")
                val full = queues.submit(
                  id.map(_.toString).getOrElse(s"rejected-${k}"),
                  QueuePath.parse(op.str("queue")),
                  op.int("session"),
                  engines(op.int("engine"))
                )
                id.map(_.toString).foreach(queues.ready)
                (step, full.isEmpty) shouldBe (step, id.isDefined)
              case "dispatch" =>
                val started  = List.newBuilder[JSONValue]
                val capacity = EngineCapacity(
                  limitOf = e => Option.when(e == engines(2))(fixture.int("engineLimit")),
                  lacks =
                    resources
                      .collect {
                        case (name, r) if !op.bool(name) =>
                          r
                      }
                      .toSet
                )
                var next = queues.startNext(capacity)
                while next.isDefined do
                  started += JSONLong(next.get.toLong)
                  next = queues.startNext(capacity)
                (step, started.result()) shouldBe (step, op.list("started"))
              case "finish" =>
                queues.finish(op.int("id").toString)
              case "limits" =>
                limits += queueOf(op)
                queues.reloadLimits()
              case "cancel" =>
                queues.cancel(op.int("id").toString)
            end match
          }
      }
  }

  test("job records are fenced as the model's are") {
    val traces = fixture.list("records").map(obj)
    traces.size shouldBe 196
    val base = IOPath.of("target", "job-queue-conformance-test")
    FileSystem.createDirectoryIfNotExists(base)
    val store = JobStore.open(
      JobStoreConfig(FileSystem.createTempDirectory("jobs", Some(base)).toString)
    )
    try
      val now                     = Instant.now()
      def attempt(n: Int): String = s"a${n}"
      traces
        .zipWithIndex
        .foreach { (trace, i) =>
          Seq(
            s"job-${i}"  -> JobKind.QUERY,
            s"flow-${i}" -> JobKind.FLOW_RUN,
            s"task-${i}" -> JobKind.TASK
          ).foreach { (id, kind) =>
            store.write(
              Seq(
                JobWrite.Create(
                  JobInfo(
                    jobId = id,
                    kind = kind,
                    state = JobState.QUEUED,
                    queue = "default",
                    target = "local",
                    attemptId = attempt(0),
                    ownerUser = "alice",
                    spec = JobSpec(task = Option.when(kind == JobKind.TASK)(TaskSpec("true"))),
                    createdAt = now
                  )
                )
              )
            )
            trace
              .list("writes")
              .map(obj)
              .foreach { w =>
                val write =
                  w.str("write") match
                    case "start" =>
                      JobWrite.Start(id, attempt(w.int("attempt")), now)
                    case "requeue" =>
                      val n = w.int("attempt")
                      JobWrite.Requeue(id, attempt(n), attempt(n + 1), "default", "local")
                    case "resume" =>
                      val n = w.int("attempt")
                      JobWrite.Resume(id, attempt(n), attempt(n + 1), now)
                    case _ =>
                      val to = JobState.fromName(w.str("to")).get
                      JobWrite.Finish(id, attempt(w.int("attempt")), to, now)
                (id, store.write(Seq(write))) shouldBe (id, Seq(w.bool("applied")))
                (id, store.get(id).get.state.toString) shouldBe (id, w.str("state"))
              }
          }
        }
      store.recover(now)
      val tasks = MachineTasks(
        store,
        MachineConfig(Map("big" -> MachineCapacity(1, 1L << 40))),
        AccessControl.allowAll,
        AccessAudit.none
      )
      val attempts = traces.indices.map(i => store.get(s"task-${i}").get.attemptId)
      tasks.start()
      tasks.close()
      traces
        .zipWithIndex
        .foreach { (trace, i) =>
          store.get(s"job-${i}").get.state.toString shouldBe trace.str("restarted")
          store.get(s"flow-${i}").get.state.toString shouldBe trace.str("restartedFlow")
          val task = store.get(s"task-${i}").get
          task.state.toString shouldBe trace.str("restartedTask")
          // A waiting one can't be started any more by a runner that got it before
          (i, task.attemptId == attempts(i)) shouldBe (i, task.state != JobState.QUEUED)
        }
    finally
      store.close()
    end try
  }

  test("tasks get machines as the model gives them") {
    val machines = fixture.list("machines").map(obj)
    val runs     = fixture.list("taskRuns")
    runs.size shouldBe 100
    var starts                                                         = 0
    var now                                                            = 0L
    def indexes(op: Map[String, JSONValue], key: String): List[String] = op.list(key).map(_.toJSON)
    runs
      .zipWithIndex
      .foreach { (run, i) =>
        val placement = TaskPlacement(
          machines
            .zipWithIndex
            .map((m, n) =>
              n.toString -> MachineCapacity(m.int("cpus"), m.int("memory"), m.int("benchCores"))
            )
            .toMap,
          fixture.int("window"),
          () => now
        )
        val asked = scala.collection.mutable.Map.empty[String, List[String]]
        Map("run" -> run)
          .list("run")
          .map(obj)
          .zipWithIndex
          .foreach { (op, k) =>
            op.str("op") match
              case "submit" =>
                val id = op.int("id").toString
                asked(id) = indexes(op, "machines")
                placement.submit(
                  id,
                  TaskNeeds(op.int("cpus"), op.int("memory"), op.bool("alone"), op.bool("bench"))
                )
              case "dispatch" =>
                now = op.int("now")
                val live                = indexes(op, "live").toSet
                def allowed(id: String) = asked(id).filter(live.contains)
                val started             =
                  Iterator
                    .continually(placement.startNext(allowed))
                    .takeWhile(_.isDefined)
                    .flatten
                    .map((id, m) => s"[${id},${m}]")
                    .toList
                starts += started.size
                (i, k, started) shouldBe (i, k, indexes(op, "started"))
                // Whoever still waits has a reason
                val waits = placement.waits(allowed)
                (i, k, waits.size) shouldBe (i, k, placement.waitingCount)
                waits.values.toSet.contains(TaskWait.Turn) shouldBe false
              case "remove" =>
                placement.remove(op.int("id").toString)
              case "giveBack" =>
                placement.giveBack(op.int("id").toString)
          }
      }
    starts shouldBe 758
  }

end JobQueueConformanceTest
