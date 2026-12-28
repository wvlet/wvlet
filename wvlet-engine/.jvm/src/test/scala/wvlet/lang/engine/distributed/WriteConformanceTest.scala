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
package wvlet.lang.engine.distributed

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.JSONArray
import wvlet.uni.json.JSON.JSONBoolean
import wvlet.uni.json.JSON.JSONLong
import wvlet.uni.json.JSON.JSONObject
import wvlet.uni.json.JSON.JSONString
import wvlet.uni.json.JSON.JSONValue
import wvlet.uni.test.UniTest

import scala.collection.mutable
import scala.collection.mutable.ArrayBuffer
import scala.io.Source
import scala.util.Using

/**
  * Replays the write traces of the Lean model (`writes` in exchange-traces.json, from
  * formal/WvletFormal/Exchange/Write.lean) against [[WriteCommit]]. The test plays the workers and
  * a target that loses requests and answers as each trace says; the phase, the committed attempts,
  * the files, and what a reader of the target sees must equal the model's state after every event.
  */
class WriteConformanceTest extends UniTest:

  private def obj(v: JSONValue): Map[String, JSONValue] =
    v match
      case JSONObject(entries) =>
        entries.toMap
      case other =>
        fail(s"Expected a JSON object: ${other.toJSON}")

  private def arr(v: JSONValue): List[JSONValue] =
    v match
      case JSONArray(elems) =>
        elems.toList
      case other =>
        fail(s"Expected a JSON array: ${other.toJSON}")

  private def num(v: JSONValue): Int =
    v match
      case JSONLong(n) =>
        n.toInt
      case other =>
        fail(s"Expected a number: ${other.toJSON}")

  private def bool(v: JSONValue): Boolean =
    v match
      case JSONBoolean(b) =>
        b
      case other =>
        fail(s"Expected a boolean: ${other.toJSON}")

  private def str(v: JSONValue): String =
    v match
      case JSONString(s) =>
        s
      case other =>
        fail(s"Expected a string: ${other.toJSON}")

  private val fixture: Map[String, JSONValue] =
    val text =
      Using.resource(
        Source.fromInputStream(
          getClass.getResourceAsStream("/wvlet/lang/engine/distributed/exchange-traces.json")
        )
      )(_.mkString)
    obj(JSON.parse(text))

  private def traces(kind: String): List[Map[String, JSONValue]] = arr(fixture(kind)).map(obj)
  private val writes: List[Map[String, JSONValue]]               = traces("writes")

  private val writeId = "01-w"

  private def pathOf(task: Int, attempt: Int, part: Int): String =
    s"data/${WriteFiles.prefix(writeId, task, attempt)}${part}.parquet"

  /** A target in memory: a log of commits, and files that hold the attempt that wrote them */
  private class MemoryTarget(replaces: Boolean) extends WriteTarget:
    val store = mutable.Map.empty[String, Int]
    var log   = 0
    var mine  = 0
    var view  = Vector.empty[String]
    // What happens to the next commit request
    var outcome = "answered"

    def other(replacesAll: Boolean): Unit =
      log += 1
      view =
        if replacesAll then
          Vector("other")
        else
          view :+ "other"

    def version(): Long = log

    def publish(base: Long, files: Seq[WrittenFile]): PublishResult =
      if outcome == "requestLost" then
        throw java.io.IOException("connection refused")
      val result =
        if outcome == "refused" then
          PublishResult.Refused(StatusCode.PERMISSION_DENIED.newException("read-only"))
        else if replaces && base != log then
          PublishResult.Refused(StatusCode.COMMIT_CONFLICT.newException("the target changed"))
        else
          log += 1
          mine += 1
          val old =
            if replaces then
              Vector.empty
            else
              view
          view = old ++ files.map(_.path)
          PublishResult.Committed
      if outcome == "answerLost" then
        PublishResult.Unknown("timeout")
      else
        result

    def landed(): Boolean                = mine > 0
    def files(): Seq[String]             = store.keys.toSeq
    def delete(paths: Seq[String]): Unit = store --= paths

  end MemoryTarget

  /** A worker's attempt: the coordinator doesn't see `alive`, `files`, or `done` */
  private class Attempt(val task: Int, val number: Int):
    var alive = true
    var done  = false
    var files = 0

    def written: Seq[WrittenFile] = (0 until files).map(i =>
      WrittenFile(pathOf(task, number, i), 1, 1)
    )

  private case class State(
      phase: String,
      committed: Map[Int, (Int, Int)],
      store: Map[String, Int],
      version: Int,
      commits: Int,
      view: List[String]
  )

  private class Write(replaces: Boolean, tasks: Int):
    private val target   = MemoryTarget(replaces)
    private val commit   = WriteCommit(writeId, target, tasks)
    private val attempts = ArrayBuffer.empty[Attempt]

    private def alive(run: Int): Option[Attempt] = attempts.lift(run).filter(_.alive)

    def apply(event: Map[String, JSONValue]): Boolean =
      str(event("event")) match
        case "start" =>
          val task    = num(event("task"))
          val started = commit.start(task)
          started.foreach { n =>
            n shouldBe attempts.size
            attempts += Attempt(task, n)
          }
          started.isDefined
        case "write" =>
          val a = alive(num(event("run"))).filterNot(_.done)
          a.foreach { a =>
            target.store(pathOf(a.task, a.number, a.files)) = a.number
            a.files += 1
          }
          a.isDefined
        case "commit" =>
          alive(num(event("run"))).exists { a =>
            a.done = true
            commit.complete(a.task, a.number, a.written)
          }
        case "lose" =>
          val a = attempts.lift(num(event("run")))
          a.foreach(_.alive = false)
          a.isDefined
        case "rerun" =>
          commit.rerun()
        case "fail" =>
          commit.fail()
        case "other" =>
          target.other(bool(event("replaces")))
          true
        case "begin" =>
          commit.begin()
        case "publish" =>
          target.outcome = str(event("outcome"))
          try
            commit.publish()
            true
          catch
            case e: WvletLangException if e.statusCode == StatusCode.UNEXPECTED_STATE =>
              false
        case "cleanup" =>
          commit.cleanup()
          true
        case other =>
          fail(s"Unknown event ${other}")

    def state: State = State(
      commit.phase.toString.toLowerCase,
      commit.committedTasks.map((t, c) => t -> (c.attempt, c.files.size)),
      target.store.toMap,
      target.log,
      target.mine,
      target.view.toList
    )

  end Write

  private def fileOf(v: JSONValue): String =
    val f = arr(v).map(num)
    pathOf(f(0), f(1), f(2))

  private def expected(s: Map[String, JSONValue]): State = State(
    str(s("phase")),
    arr(s("markers")).map(arr(_).map(num)).map(m => m(0) -> (m(1), m(2))).toMap,
    arr(s("store")).map(arr).map(p => fileOf(p(0)) -> num(p(1))).toMap,
    num(s("version")),
    num(s("commits")),
    arr(s("view")).map {
      case JSONString(other) =>
        other
      case file =>
        fileOf(file)
    }
  )

  test("should replay every write trace of the model on WriteCommit") {
    writes.size shouldBe 142
    val phases = mutable.Map.empty[String, Int].withDefaultValue(0)
    writes.foreach { trace =>
      val name  = str(trace("name"))
      val write = Write(str(trace("mode")) == "replace", num(trace("tasks")))
      arr(trace("steps"))
        .map(obj)
        .zipWithIndex
        .foreach { (step, i) =>
          val event    = obj(step("event"))
          val accepted = write(event)
          if accepted != bool(step("accepted")) then
            fail(s"${name} step ${i} ${event}: accepted ${accepted}")
          val want = expected(obj(step("state")))
          val got  = write.state
          if got != want then
            fail(s"${name} step ${i} ${event}:\n  model ${want}\n  code  ${got}")
        }
      phases(write.state.phase) += 1
    }
    // The walks reach both ends, not only the scripted runs
    (phases("published") > 20) shouldBe true
    (phases("failed") > 20) shouldBe true
  }

  /** A durable write that a coordinator of its own does each step of */
  private class Takeover(replaces: Boolean, tasks: Int):
    // It doesn't know the write ids of its first `forgotten` commits anymore
    private var forgotten = 0
    private val target    =
      new MemoryTarget(replaces):
        private var mineAt = 0

        override def landed(): Boolean = mine > 0 && mineAt >= forgotten

        override def publish(base: Long, files: Seq[WrittenFile]): PublishResult =
          if landed() then
            PublishResult.Refused(StatusCode.COMMIT_CONFLICT.newException("taken already"))
          else if base < forgotten then
            PublishResult.Unknown("it may be among the commits that expired")
          else
            val at     = log
            val result = super.publish(base, files)
            if result == PublishResult.Committed then
              mineAt = at
            result

    private var decision = Option.empty[WriteDecision]
    private var markers  = Map.empty[Int, (Int, Int)]
    private var steps    = 0

    private def coordinator(): WriteCommit =
      val c                   = WriteCommit(writeId, target, tasks)
      val record: WriteRecord =
        d =>
          if decision.isEmpty then
            decision = Some(d)
          decision.get
      // One that started the write knows less of others than one that resumed it
      steps += 1
      if steps % 2 == 0 then
        c.recordedIn(record)
      else
        c.resume(record, 0, 100)
      markers.foreach { case (task, (attempt, n)) =>
        c.complete(task, attempt, (0 until n).map(i => WrittenFile(pathOf(task, attempt, i), 1, 1)))
      }
      c

    private def decides(f: WriteCommit => Unit): Boolean =
      val before = decision
      try
        f(coordinator())
      catch
        case e: WvletLangException if decision.contains(WriteDecision.Fail) =>
          ()
      decision != before

    def apply(event: Map[String, JSONValue]): Boolean =
      str(event("event")) match
        case "write" =>
          val f = arr(event("file")).map(num)
          target.store(pathOf(f(0), f(1), f(2))) = f(1)
          true
        case "commit" =>
          val (t, a, n) = (num(event("task")), num(event("attempt")), num(event("files")))
          val commits   =
            t < tasks && !markers.contains(t) &&
              (0 until n).forall(i => target.store.contains(pathOf(t, a, i)))
          if commits then
            markers += t -> (a, n)
          commits
        case "publish" =>
          decides(_.begin())
        case "fail" =>
          decides(_.fail())
        case "other" =>
          target.other(bool(event("replaces")))
          true
        case "forget" =>
          forgotten = math.max(forgotten, math.min(num(event("commits")), target.log))
          true
        case "send" =>
          sent().exists(_.phase == WriteCommit.Phase.Published)
        case "cleanup" =>
          // A coordinator knows the outcome from the record or from sending. While the write can
          // still land, one that didn't send must keep every file
          val c =
            decision match
              case Some(WriteDecision.Fail) =>
                val c = coordinator()
                c.fail()
                c
              case Some(WriteDecision.Publish(base))
                  if target.mine > 0 || (replaces && base != target.log) =>
                sent().get
              case _ =>
                coordinator()
          c.cleanup()
          true
        case other =>
          fail(s"Unknown event ${other}")

    private def sent(): Option[WriteCommit] = decision.collect { case _: WriteDecision.Publish =>
      val c = coordinator()
      c.begin() shouldBe true
      c.publish()
      c
    }

    def state: Seq[Any] = Seq(
      decision,
      markers,
      target.store.keySet.toSet,
      target.log,
      target.mine,
      target.view.toList,
      forgotten
    )

  end Takeover

  test("should replay every trace of a write whose coordinators are replaced") {
    val takeovers = traces("takeovers")
    takeovers.size shouldBe 134
    var landed = 0
    takeovers.foreach { trace =>
      val name  = str(trace("name"))
      val write = Takeover(str(trace("mode")) == "replace", num(trace("tasks")))
      arr(trace("steps"))
        .map(obj)
        .zipWithIndex
        .foreach { (step, i) =>
          val event    = obj(step("event"))
          val accepted = write(event)
          if accepted != bool(step("accepted")) then
            fail(s"${name} step ${i} ${event}: accepted ${accepted}")
          val s        = obj(step("state"))
          val decision =
            s("decision") match
              case JSONString("none") =>
                None
              case JSONString(_) =>
                Some(WriteDecision.Fail)
              case base =>
                Some(WriteDecision.Publish(num(base)))
          val want = Seq(
            decision,
            arr(s("markers")).map(arr(_).map(num)).map(m => m(0) -> (m(1), m(2))).toMap,
            arr(s("store")).map(fileOf).toSet,
            num(s("version")),
            num(s("commits")),
            arr(s("view")).map {
              case JSONString(other) =>
                other
              case file =>
                fileOf(file)
            },
            num(s("forgotten"))
          )
          if write.state != want then
            fail(s"${name} step ${i} ${event}:\n  model ${want}\n  code  ${write.state}")
          if i == arr(trace("steps")).size - 1 then
            landed += num(s("commits"))
        }
    }
    (landed > 30) shouldBe true
  }

  test("should not start over a durable write that another coordinator publishes") {
    val target   = MemoryTarget(replaces = false)
    val publish  = WriteDecision.Publish(0)
    val commit   = WriteCommit(writeId, target, tasks = 1)
    var recorded = Seq.empty[WriteDecision]
    commit.resume(
      d =>
        recorded :+= d;
        publish
      ,
      0,
      10
    )
    commit.rerun() shouldBe false
    recorded shouldBe Seq(WriteDecision.Fail)
    commit.phase shouldBe WriteCommit.Phase.Unknown

    // One that isn't being published starts over, without the record of the query that ended
    val other = WriteCommit(writeId, target, tasks = 1)
    other.resume(identity(_), 0, 10)
    other.rerun() shouldBe true
    other.complete(0, 9, Nil) shouldBe false
    other.start(0) shouldBe Some(10)
  }

  test("should delete no file of a durable write that another coordinator may still publish") {
    val file = pathOf(0, 0, 0)

    // It ends before it reads the record
    val target = MemoryTarget(replaces = false)
    target.store += file -> 0
    val resumed = WriteCommit(writeId, target, tasks = 1, isResumed = true)
    resumed.rerun() shouldBe false
    resumed.finish()
    resumed.phase shouldBe WriteCommit.Phase.Unknown
    target.store.keySet.toSet shouldBe Set(file)

    // Its own try fails before the target could change
    Seq(true -> Set(file), false -> Set.empty[String]).foreach { (recorded, left) =>
      val failing =
        new MemoryTarget(replaces = false):
          override def publish(base: Long, files: Seq[WrittenFile]): PublishResult = PublishResult
            .NotSent(StatusCode.QUERY_EXECUTION_FAILURE.newException("the disk is full"))
      failing.store += file -> 0
      val c = WriteCommit(writeId, failing, tasks = 1)
      if recorded then
        c.recordedIn(identity(_))
      c.start(0) shouldBe Some(0)
      c.complete(0, 0, Seq(WrittenFile(file, 1, 1))) shouldBe true
      intercept[WvletLangException](c.commit()).getMessage shouldContain "the disk is full"
      c.finish()
      failing.store.keySet.toSet shouldBe left
    }
  }

  test("should fail a write whose target can't be read when publishing begins") {
    val target =
      new MemoryTarget(replaces = true):
        override def version(): Long = throw java.io.IOException("no route to host")
    val commit = WriteCommit(writeId, target, tasks = 1)
    val a      = commit.start(0).get
    commit.complete(0, a, Nil) shouldBe true
    intercept[java.io.IOException](commit.begin())
    commit.phase shouldBe WriteCommit.Phase.Failed
  }

  test("should clean up only the files of its own write") {
    val target = MemoryTarget(replaces = false)
    val other  = s"data/${writeId}0-0-0-0.parquet"
    val own    = pathOf(0, 0, 0)
    target.store ++= Seq(other -> 0, own -> 0, "data/part-0.parquet" -> 0)
    val commit = WriteCommit(writeId, target, tasks = 1)
    commit.fail() shouldBe true
    commit.cleanup()
    target.store.keySet.toSet shouldBe Set(other, "data/part-0.parquet")
  }

end WriteConformanceTest
