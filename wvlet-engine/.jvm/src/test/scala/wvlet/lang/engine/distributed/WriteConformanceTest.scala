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

  private val writes: List[Map[String, JSONValue]] =
    val text =
      Using.resource(
        Source.fromInputStream(
          getClass.getResourceAsStream("/wvlet/lang/engine/distributed/exchange-traces.json")
        )
      )(_.mkString)
    arr(obj(JSON.parse(text))("writes")).map(obj)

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
