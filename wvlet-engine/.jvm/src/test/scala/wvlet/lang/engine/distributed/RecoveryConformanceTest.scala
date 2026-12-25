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

import wvlet.lang.engine.vector.*
import wvlet.lang.lstore.MemoryObjectStore
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.JSONArray
import wvlet.uni.json.JSON.JSONBoolean
import wvlet.uni.json.JSON.JSONLong
import wvlet.uni.json.JSON.JSONNull
import wvlet.uni.json.JSON.JSONObject
import wvlet.uni.json.JSON.JSONString
import wvlet.uni.json.JSON.JSONValue
import wvlet.uni.test.UniTest

import java.nio.charset.StandardCharsets
import scala.collection.mutable.ArrayBuffer
import scala.io.Source
import scala.util.Using

/**
  * Replays the coordinator-recovery traces of the Lean model (`recoveries` in exchange-traces.json,
  * from formal/WvletFormal/Exchange/Recovery.lean) against a [[QueryJournal]] on an object store:
  * epochs, the recorded decision, attempt numbers, commits with `putIfAbsent` markers, attempt
  * output as `ObjectStoreSpool` pages with their index, sweeps, and the final read of committed
  * outputs. The test plays the coordinator's memory (epoch, attempt counter, planned decision) and
  * the workers; everything that survives a crash comes from the store, and must equal the model's
  * state after every event.
  */
class RecoveryConformanceTest extends UniTest:

  private val recoveries: List[Map[String, JSONValue]] =
    val text =
      Using.resource(
        Source.fromInputStream(
          getClass.getResourceAsStream("/wvlet/lang/engine/distributed/exchange-traces.json")
        )
      )(_.mkString)
    arr(obj(JSON.parse(text))("recoveries")).map(obj)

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

  private def nums(v: JSONValue): List[Int] = arr(v).map(num)

  private def optNums(v: JSONValue): Option[List[Int]] =
    v match
      case _: JSONNull =>
        None
      case other =>
        Some(nums(other))

  private def optNum(v: JSONValue): Option[Int] =
    v match
      case _: JSONNull =>
        None
      case other =>
        Some(num(other))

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

  private val root   = ObjectUri("bucket", "exchange")
  private val schema = Schema(IndexedSeq(Field("k", PType.Int64)))
  private val query  = "q"
  private val stage  = 0

  /** A page of one row holding `bucket` */
  private def row(bucket: Long): Batch = Batch(Array(LongVec(PType.Int64, Array(bucket), null)), 1)

  /** The state the model compares, from the store (and the test's coordinator memory) */
  private case class Run(
      task: Int,
      id: (Int, Int),
      decision: Int,
      alive: Boolean,
      wrote: Boolean,
      out: Option[List[Int]]
  )

  private case class State(
      epochs: Int,
      decision: Option[Int],
      markers: Map[Int, (Int, Int)],
      up: Boolean,
      epoch: Int,
      counter: Int,
      known: Option[Int],
      runs: List[Run],
      result: Option[List[Int]]
  )

  /** One durable query: a journal on an object store, a coordinator that crashes, and workers */
  private class Cluster(tasks: Int):
    private val store   = MemoryObjectStore()
    private val journal = QueryJournal(store, root, query)

    // The coordinator's memory, lost in a crash
    private var up      = false
    private var epoch   = 0
    private var counter = 0
    private var known   = Option.empty[Int]

    // Workers' attempts: (task, epoch, n), decision, alive, wrote
    private case class Attempt(task: Int, id: (Int, Int), decision: Int):
      var alive                     = true
      var wrote                     = false
      def number: Int               = journal.attempt(id._1, id._2)
      def producer: ProducerTask    = ProducerTask(query, stage, task)
      def spool: ObjectStoreSpool   = ObjectStoreSpool(store, root, producer, number)
      def output: Option[List[Int]] = read(producer, number)

    private val attempts = ArrayBuffer.empty[Attempt]
    private var result   = Option.empty[List[Int]]

    private def reads(d: Int, t: Int): List[Int] =
      if d == 0 then
        List(2 * t, 2 * t + 1)
      else
        List(t, t + tasks)

    private def decisionRecord(d: Int): Array[Byte] = d.toString.getBytes(StandardCharsets.UTF_8)
    private def decisionOf(b: Array[Byte]): Int     = String(b, StandardCharsets.UTF_8).toInt

    private def recordedDecision: Option[Int] = journal.recorded("decision/0").map(decisionOf)

    private def marker(t: Int): Option[Int] =
      journal.markers.committed(ProducerTask(query, stage, t)) match
        case Some(CommitRecord.Committed(a)) =>
          Some(a)
        case Some(CommitRecord.Superseded) =>
          fail("No task is superseded in the model")
        case None =>
          None

    /** The rows of an attempt's output: none when its index isn't in the store */
    private def read(task: ProducerTask, attempt: Int): Option[List[Int]] =
      val spool = ObjectStoreSpool(store, root, task, attempt)
      Option
        .when(store.head(spool.indexUri).isDefined)(
          ObjectStoreSpool.readIndex(store, root, task, attempt)
        )
        .map { index =>
          val out = CommittedOutput(index, spool)
          out
            .fetch(0, 0, Long.MaxValue)
            .pages
            .toList
            .flatMap { p =>
              val b = p.batch(schema)
              (0 until b.size).map(i => b.column(0).asInstanceOf[LongVec].values(i).toInt)
            }
        }

    def apply(event: Map[String, JSONValue]): Boolean =
      def at(key: String): Int = num(event(key))
      str(event("event")) match
        case "boot" =>
          if up then
            false
          else
            epoch = journal.claimEpoch()
            up = true
            counter = 0
            known = recordedDecision
            true
        case "crash" =>
          if up then
            up = false
            known = None
            true
          else
            false
        case "decide" =>
          if up && known.isEmpty then
            known = Some(decisionOf(journal.record("decision/0", decisionRecord(at("decision")))))
            true
          else
            false
        case "start" =>
          val t = at("task")
          (up, known) match
            case (true, Some(d)) if t < tasks && marker(t).isEmpty =>
              attempts += Attempt(t, (epoch, counter), d)
              counter += 1
              true
            case _ =>
              false
        case "write" =>
          attempts.lift(at("run")) match
            case Some(a) if a.alive && !a.wrote =>
              val spool   = a.spool
              val entries = reads(a.decision, a.task)
                .zipWithIndex
                .map { (b, seq) =>
                  val loc = spool.write(ExchangePage.encode(a.producer.pageKey(0, seq), row(b)))
                  SpoolEntry(0, seq, loc)
                }
              spool.writeIndex(
                SpoolIndex(
                  a.producer,
                  a.number,
                  entries.toIndexedSeq,
                  IndexedSeq(BucketStats(0, entries.size, entries.size, 0))
                )
              )
              a.wrote = true
              true
            case _ =>
              false
        case "commit" =>
          attempts.lift(at("run")) match
            case Some(a) if a.alive && a.wrote =>
              journal.markers.commit(a.producer, a.number) == CommitRecord.Committed(a.number)
            case _ =>
              false
        case "lose" =>
          attempts.lift(at("run")) match
            case Some(a) =>
              a.alive = false
              true
            case None =>
              false
        case "sweep" =>
          if up then
            journal.sweep()
            true
          else
            false
        case "finish" =>
          if up && result.isEmpty && (0 until tasks).forall(marker(_).isDefined) then
            result = Some(
              (0 until tasks)
                .toList
                .flatMap(t => read(ProducerTask(query, stage, t), marker(t).get).getOrElse(Nil))
            )
            true
          else
            false
        case other =>
          fail(s"Unknown event ${other}")
      end match

    end apply

    def state: State =
      val byNumber = attempts.map(a => a.number -> a.id).toMap
      State(
        journal.epochs,
        recordedDecision,
        (0 until tasks).flatMap(t => marker(t).map(a => t -> byNumber(a))).toMap,
        up,
        epoch,
        counter,
        known,
        attempts.toList.map(a => Run(a.task, a.id, a.decision, a.alive, a.wrote, a.output)),
        result
      )

  end Cluster

  private def expected(s: Map[String, JSONValue]): State =
    val runs = arr(s("runs"))
      .map(obj)
      .map { r =>
        val id = nums(r("id"))
        Run(
          num(r("task")),
          (id(0), id(1)),
          num(r("decision")),
          bool(r("alive")),
          bool(r("wrote")),
          optNums(r("out"))
        )
      }
    State(
      num(s("epochs")),
      optNum(s("decision")),
      arr(s("markers")).map(nums).map(m => m(0) -> (m(1), m(2))).toMap,
      bool(s("up")),
      num(s("epoch")),
      num(s("counter")),
      optNum(s("known")),
      runs,
      optNums(s("result"))
    )

  test("should replay every recovery trace of the model on the journal") {
    recoveries.size shouldBe 64
    var finished = 0
    recoveries.foreach { trace =>
      val name    = str(trace("name"))
      val cluster = Cluster(num(trace("tasks")))
      arr(trace("steps"))
        .map(obj)
        .zipWithIndex
        .foreach { (step, i) =>
          val event    = obj(step("event"))
          val accepted = cluster.apply(event)
          if accepted != bool(step("accepted")) then
            fail(s"${name} step ${i} ${event}: accepted ${accepted}")
          val want = expected(obj(step("state")))
          val got  = cluster.state
          if got != want then
            fail(s"${name} step ${i} ${event}:\n  model ${want}\n  code  ${got}")
        }
      if cluster.state.result.isDefined then
        finished += 1
    }
    // Walks that reach the final read, beyond the scripted ones
    (finished > 8) shouldBe true
  }

end RecoveryConformanceTest
