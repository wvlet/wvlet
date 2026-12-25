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
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.exec.JoinKind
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

import java.io.File
import java.nio.file.Files
import scala.collection.mutable.ArrayBuffer
import scala.io.Source
import scala.util.Using

/**
  * Replays the traces of the Lean model of the exchange protocol (formal/WvletFormal/Exchange/,
  * exported by `lake exe exchange-traces`) against the shipping exchange: each producer attempt is
  * an `ExchangeSink` over an `ExchangeBuffer` with its spool and the task's `CommitMarkers`, and
  * the consumer is an `ExchangeSource` scan. The model proves that the consumer gets each page
  * exactly once and in order across retries, replays, attempt switches, and spill tiers, and that
  * the first commit wins; this test checks that the code makes the same moves. Bucket re-planning
  * (reads, moves, splits of a hot bucket by producer task, and whole re-plans) replays against the
  * coordinator's [[BucketAssignment]].
  */
class ExchangeConformanceTest extends UniTest:

  private val fixture: Map[String, JSONValue] =
    val text =
      Using.resource(
        Source.fromInputStream(
          getClass.getResourceAsStream("/wvlet/lang/engine/distributed/exchange-traces.json")
        )
      )(_.mkString)
    obj(JSON.parse(text))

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

  extension (m: Map[String, JSONValue])
    private def str(key: String): String =
      m(key) match
        case JSONString(s) =>
          s
        case other =>
          fail(s"Expected a string at ${key}: ${other.toJSON}")

    private def int(key: String): Int =
      m(key) match
        case JSONLong(n) =>
          n.toInt
        case other =>
          fail(s"Expected a number at ${key}: ${other.toJSON}")

    private def bool(key: String): Boolean =
      m(key) match
        case JSONBoolean(b) =>
          b
        case other =>
          fail(s"Expected a boolean at ${key}: ${other.toJSON}")

    private def ints(key: String): List[Int] = arr(m(key)).map {
      case JSONLong(n) =>
        n.toInt
      case other =>
        fail(s"Expected a number: ${other.toJSON}")
    }

  private def responseOf(r: Map[String, JSONValue]): Response =
    r.str("kind") match
      case "none" =>
        Response.NoAnswer
      case "pages" =>
        Response.Pages(r.ints("seqs"))
      case "gone" =>
        Response.Gone
      case "unknown" =>
        Response.Unknown
      case "commit" =>
        Response.Commit(r.bool("won"))
      case other =>
        fail(s"Unknown response ${other}")

  /** What a producer answers to an event of the model; `NoAnswer` for events that send none */
  private enum Response:
    case NoAnswer
    case Pages(seqs: List[Int])
    case Gone
    case Unknown
    case Commit(won: Boolean)

  // Stops the consumer's scan once it asks for more than the event's one fetch
  private object EndOfFetch extends Exception

  private val schema = Schema(IndexedSeq(Field("k", PType.Int64)))
  private val task   = ProducerTask("q", 1, 0)
  private val root   = ObjectUri("bucket", "exchange")

  /** A page of one row holding `seq`: every page has the same size */
  private def row(seq: Long): Batch = Batch(Array(LongVec(PType.Int64, Array(seq), null)), 1)

  private val pageBytes = ExchangePage.encode(task.pageKey(0, 0), row(0)).size

  /**
    * One (producer task, bucket) edge of the model on the real classes. Memory holds `cap` pages (a
    * byte limit of `cap` pages, spilled at once), and a fetch answers at most `batch` pages.
    */
  private class Edge(level: String, pages: Int, cap: Int, batch: Int, dir: File):
    private val durability =
      level match
        case "none" =>
          ExchangeDurability.None
        case "local" =>
          ExchangeDurability.Local
        case "durable" =>
          ExchangeDurability.Durable

    private val store   = MemoryObjectStore()
    private val markers =
      if durability == ExchangeDurability.Durable then
        ObjectStoreCommitMarkers(store, root)
      else
        MemoryCommitMarkers()

    class Attempt(val id: Int):
      var alive                = true
      val spool: ExchangeSpool =
        durability match
          case ExchangeDurability.Durable =>
            ObjectStoreSpool(store, root, task, id)
          case ExchangeDurability.Local =>
            LocalExchangeSpool(dir.getPath, task, id)
          case ExchangeDurability.None =>
            // Overflow pages cross tiers: one page on local disk, the rest in the object store
            TieredSpool(
              IndexedSeq(
                SpoolTier(
                  "disk",
                  pageBytes.toLong,
                  () => LocalExchangeSpool(dir.getPath, task, id)
                ),
                SpoolTier("store", Long.MaxValue, () => ObjectStoreSpool(store, root, task, id))
              )
            )

      val buffer = ExchangeBuffer(
        task,
        1,
        durability,
        spool,
        memoryLimitBytes = cap.toLong * pageBytes,
        spillAfterMillis = 0L,
        clock = () => 0L
      )

      buffer.setReaders(0, Set("c"))
      private val sink = ExchangeSink(
        schema,
        ExchangePartitioning.Hash(IndexedSeq(0), 1),
        buffer,
        pageRows = 1
      )

      def produced: Int = buffer.pages(0).toInt

      def produce(): Unit =
        if alive && produced < pages then
          sink.add(row(produced))
          if produced == pages then
            sink.finish()

      def state: (Boolean, Int, List[Int], List[Int], Int) =
        val mem =
          if alive then
            buffer.memorySeqs(0)
          else
            Nil
        val spooled =
          if alive || durability == ExchangeDurability.Durable then
            buffer.spooledSeqs(0)
          else
            Nil
        (
          alive,
          produced,
          mem.map(_.toInt).toList,
          spooled.map(_.toInt).toList,
          buffer.released(0).toInt
        )

    end Attempt

    val attempts        = ArrayBuffer.empty[Attempt]
    val received        = ArrayBuffer.empty[Int]
    var failed          = false
    private var request = Option.empty[(Attempt, Int)]
    private var answer  = Response.NoAnswer
    private val source  = ExchangeSource(
      "x",
      schema,
      IndexedSeq(task),
      IndexedSeq(0),
      _ => fetcher,
      maxBytes = batch.toLong * pageBytes,
      idle = () => ()
    )

    // Answers the event's one fetch from its attempt and token, then stops the scan
    private val fetcher: PageFetcher =
      (bucket: Int, token: Long, maxBytes: Long) =>
        request match
          case None =>
            throw EndOfFetch
          case Some((x, t)) =>
            request = None
            token shouldBe received.size.toLong
            val result =
              if x.alive then
                x.buffer.fetch("c", bucket, t, maxBytes)
              else if durability == ExchangeDurability.Durable && marker.contains(x.id) then
                CommittedOutput.open(store, root, task, markers).get.fetch(bucket, t, maxBytes)
              else
                FetchResult.UnknownAttempt
            result match
              case FetchResult.Pages(ps, next, _) =>
                answer = Response.Pages(ps.map(_.key.seq.toInt).toList)
                // The model's consumer never ends its stream
                FetchResult.Pages(ps, next, finished = false)
              case FetchResult.Gone =>
                answer = Response.Gone
                result
              case FetchResult.UnknownAttempt =>
                answer = Response.Unknown
                result

    private var scan: Iterator[Batch] = source.scan(ScanSpec())

    def marker: Option[Int] = markers
      .committed(task)
      .collect { case CommitRecord.Committed(a) =>
        a
      }

    private def live(f: => Response): Response =
      if failed then
        Response.NoAnswer
      else
        f

    def start(): Response = live {
      attempts += Attempt(attempts.size)
      Response.NoAnswer
    }

    private def onAttempt(a: Int)(f: Attempt => Unit): Response = live {
      attempts.lift(a).foreach(f)
      Response.NoAnswer
    }

    def produce(a: Int): Response = onAttempt(a)(_.produce())
    def spill(a: Int): Response   =
      onAttempt(a)(x =>
        if x.alive then
          x.buffer.spillAll()
      )

    def lose(a: Int): Response =
      onAttempt(a) { x =>
        x.alive = false
        // The worker's disk goes with it; the object store keeps a durable spool
        if durability != ExchangeDurability.Durable then
          x.spool.delete()
      }

    def fetch(a: Int, token: Int): Response = live {
      attempts.lift(a) match
        case Some(x) if token <= received.size =>
          request = Some((x, token))
          answer = Response.NoAnswer
          try
            while scan.hasNext do
              received += scan.next().column(0).get(0).asInstanceOf[Long].toInt
            fail("The consumer's stream ended")
          catch
            case EndOfFetch                                                                  =>
            case e: WvletLangException if e.statusCode == StatusCode.QUERY_EXECUTION_FAILURE =>
              failed = true
          answer
        case _ =>
          Response.NoAnswer
    }

    def loseConsumer(): Response = live {
      scan = source.scan(ScanSpec())
      received.clear()
      Response.NoAnswer
    }

    def commit(a: Int): Response = live {
      attempts.lift(a) match
        case Some(x) if x.alive && x.produced == pages =>
          Response.Commit(x.buffer.commit(a, markers) == CommitRecord.Committed(a))
        case _ =>
          Response.Commit(false)
    }

  end Edge

  private def withDir[A](f: File => A): A =
    val dir = Files.createTempDirectory("wvlet-exchange-conformance").toFile
    try
      f(dir)
    finally
      def rm(f: File): Unit =
        Option(f.listFiles()).foreach(_.foreach(rm))
        f.delete()
      rm(dir)

  test("exchange edges follow the model") {
    val walks = arr(fixture("walks")).map(obj)
    walks.size shouldBe 72
    val kinds =
      walks
        .groupBy(_.str("level"))
        .view
        .mapValues(
          _.flatMap(w => arr(w("steps")).map(s => obj(obj(s)("response")).str("kind"))).toSet
        )
        .toMap
    kinds("none") shouldBe Set("none", "pages", "gone", "unknown", "commit")
    kinds("local") shouldBe Set("none", "pages", "unknown", "commit")
    kinds("durable") shouldBe Set("none", "pages", "unknown", "commit")
    walks.foreach { w =>
      withDir(dir =>
        replay(w, Edge(w.str("level"), w.int("pages"), w.int("cap"), w.int("batch"), dir))
      )
    }
  }

  private def replay(w: Map[String, JSONValue], edge: Edge): Unit = arr(w("steps"))
    .map(obj)
    .zipWithIndex
    .foreach { (step, i) =>
      val e        = obj(step("event"))
      val response =
        e.str("event") match
          case "start" =>
            edge.start()
          case "produce" =>
            edge.produce(e.int("attempt"))
          case "spill" =>
            edge.spill(e.int("attempt"))
          case "lose" =>
            edge.lose(e.int("attempt"))
          case "fetch" =>
            edge.fetch(e.int("attempt"), e.int("token"))
          case "loseConsumer" =>
            edge.loseConsumer()
          case "commit" =>
            edge.commit(e.int("attempt"))
          case other =>
            fail(s"Unknown event ${other}")
      val clue = s"${w.str("name")} step ${i}: ${e}"
      (clue, response) shouldBe (clue, responseOf(obj(step("response"))))
      val state    = obj(step("state"))
      val expected = arr(state("attempts"))
        .map(obj)
        .map(x =>
          (x.bool("alive"), x.int("produced"), x.ints("mem"), x.ints("spool"), x.int("released"))
        )
      (clue, edge.attempts.map(_.state).toList) shouldBe (clue, expected)
      (clue, edge.received.size, edge.received.toList, edge.failed) shouldBe
        (clue, state.int("next"), state.ints("received"), state.bool("failed"))
      val marker =
        state("marker") match
          case _: JSONNull =>
            None
          case JSONLong(n) =>
            Some(n.toInt)
          case other =>
            fail(s"Expected a marker: ${other.toJSON}")
      (clue, edge.marker) shouldBe (clue, marker)
    }

  private def nats(v: JSONValue): List[Int] = arr(v).map {
    case JSONLong(n) =>
      n.toInt
    case other =>
      fail(s"Expected a number: ${other.toJSON}")
  }

  test("bucket re-planning follows the model") {
    val traces = arr(fixture("replans")).map(obj)
    traces.size shouldBe 40
    traces.foreach { t =>
      val stage = BucketAssignment(arr(t("init")).map(nats(_).toIndexedSeq).toIndexedSeq)
      arr(t("steps"))
        .map(obj)
        .zipWithIndex
        .foreach { (step, i) =>
          val op       = obj(step("op"))
          val accepted =
            op.str("op") match
              case "read" =>
                stage.read(op.int("bucket"), op.int("producer"))
              case "move" =>
                stage.move(op.int("bucket"), op.int("consumer"))
              case "split" =>
                stage.split(op.int("bucket"), op.int("producer"), op.int("consumer"))
              case "replan" =>
                stage.replan(arr(op("assign")).map(nats(_).toIndexedSeq).toIndexedSeq)
              case other =>
                fail(s"Unknown op ${other}")
          val clue   = s"replan step ${i}: ${op}"
          val assign = arr(step("assign")).map(nats)
          val reads  = arr(step("reads")).map(
            nats(_) match
              case List(b, p, c) =>
                (b, p, c)
              case other =>
                fail(s"Expected a triple: ${other}")
          )
          (clue, accepted, stage.assign.map(_.toList).toList, stage.reads.toList) shouldBe
            (clue, step.bool("accepted"), assign, reads)
        }
    }
  }

  test("the join sides a hot bucket may split on follow the model") {
    val sides = arr(fixture("joinSplits")).map(obj)
    sides.size shouldBe 18
    val kinds = Map(
      "inner"     -> JoinKind.Inner,
      "left"      -> JoinKind.Left,
      "right"     -> JoinKind.Right,
      "full"      -> JoinKind.Full,
      "semi"      -> JoinKind.Semi,
      "anti"      -> JoinKind.Anti,
      "cross"     -> JoinKind.Cross,
      "rightSemi" -> JoinKind.RightSemi,
      "rightAnti" -> JoinKind.RightAnti
    )
    kinds.size shouldBe JoinKind.values.size
    sides.foreach { x =>
      val clue = s"${x.str("kind")} ${x.str("side")}"
      (clue, Replanner.splitsSide(kinds(x.str("kind")), right = x.str("side") == "right")) shouldBe
        (clue, x.bool("ok"))
    }
  }

end ExchangeConformanceTest
