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
  * outputs. The test plays the coordinators' memory (attempt counter, planned decision) and the
  * workers; everything that survives a crash comes from the store, and must equal the model's state
  * after every event.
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

  private case class Coord(up: Boolean, counter: Int, known: Option[Int])

  private case class State(
      coords: List[Coord],
      ended: Boolean,
      // A purge leaves nothing but the epochs
      purged: Boolean,
      decision: Option[Int],
      markers: Map[Int, (Int, Int)],
      runs: List[Run],
      results: List[List[Int]]
  )

  /** One durable query: a journal on an object store, a coordinator that crashes, and workers */
  private class Cluster(tasks: Int):
    private val store   = MemoryObjectStore()
    private val journal = QueryJournal(store, root, query)
    // Each coordinator's own
    private val journals = ArrayBuffer.empty[QueryJournal]

    // The memory of each coordinator, lost in a crash. The index is the epoch it claimed
    private val coords    = ArrayBuffer.empty[Coord]
    private var purged    = false
    private var forgotten = false

    // Workers' attempts: (task, epoch, n), decision, alive, wrote
    private case class Attempt(task: Int, id: (Int, Int), decision: Int):
      var alive                     = true
      var wrote                     = false
      def number: Int               = journal.attempt(id._1, id._2)
      def producer: ProducerTask    = ProducerTask(query, stage, task)
      def spool: ObjectStoreSpool   = ObjectStoreSpool(store, root, producer, number)
      def output: Option[List[Int]] = read(producer, number)

    private val attempts = ArrayBuffer.empty[Attempt]
    private val results  = ArrayBuffer.empty[List[Int]]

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
      // Whether the event's coordinator runs and `f` accepts it
      def running(f: PartialFunction[(Int, Coord), Boolean]): Boolean =
        val k = at("coord")
        coords.lift(k).filter(_.up).map(k -> _).exists(f.applyOrElse(_, _ => false))
      str(event("event")) match
        case "boot" =>
          val own = QueryJournal(store, root, query)
          own.claimEpoch(resuming = coords.nonEmpty) match
            case Some(epoch) =>
              journals += own
              epoch shouldBe coords.size
              coords += Coord(true, 0, recordedDecision)
              true
            case None =>
              false
        case "crash" =>
          running { (k, c) =>
            coords(k) = c.copy(up = false, known = None)
            true
          }
        case "decide" =>
          running {
            case (k, c) if c.known.isEmpty =>
              val d = decisionOf(journal.record("decision/0", decisionRecord(at("decision"))))
              coords(k) = c.copy(known = Some(d))
              true
          }
        case "start" =>
          val t = at("task")
          running {
            case (k, c @ Coord(_, n, Some(d))) if t < tasks && marker(t).isEmpty =>
              attempts += Attempt(t, (k, n), d)
              coords(k) = c.copy(counter = n + 1)
              true
          }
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
          running { (_, _) =>
            journal.sweep()
            true
          }
        case "finish" =>
          running {
            case (k, _) if (0 until tasks).forall(marker(_).isDefined) =>
              // As a coordinator does: read the rows, and deliver them only if it ended the query
              val rows = (0 until tasks)
                .toList
                .flatMap(t => read(ProducerTask(query, stage, t), marker(t).get).getOrElse(Nil))
              val ended = journals(k).claimEnd(k)
              if ended then
                results += rows
              ended
          }
        case "abandon" =>
          running((k, _) => journals(k).claimEnd(k))
        case "purge" =>
          val purges = journal.isEnded && !purged
          if purges then
            journal.purge()
            purged = true
          purges
        case "forget" =>
          val forgets = purged && !forgotten
          if forgets then
            journal.deleteEpochs()
            forgotten = true
          forgets
        case other =>
          fail(s"Unknown event ${other}")
      end match

    end apply

    def state: State =
      val byNumber = attempts.map(a => a.number -> a.id).toMap
      State(
        coords.toList,
        journal.isEnded || forgotten,
        purged,
        recordedDecision,
        (0 until tasks).flatMap(t => marker(t).map(a => t -> byNumber(a))).toMap,
        attempts.toList.map(a => Run(a.task, a.id, a.decision, a.alive, a.wrote, a.output)),
        results.toList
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
      arr(s("coords"))
        .map(obj)
        .map(c => Coord(bool(c("up")), num(c("counter")), optNum(c("known")))),
      bool(s("ended")),
      bool(s("purged")),
      optNum(s("decision")),
      arr(s("markers")).map(nums).map(m => m(0) -> (m(1), m(2))).toMap,
      runs,
      arr(s("results")).map(nums)
    )

  test("should replay every recovery trace of the model on the journal") {
    recoveries.size shouldBe 67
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
      if cluster.state.results.nonEmpty then
        finished += 1
    }
    // Walks that reach the final read, beyond the scripted ones
    (finished > 8) shouldBe true
  }

end RecoveryConformanceTest
