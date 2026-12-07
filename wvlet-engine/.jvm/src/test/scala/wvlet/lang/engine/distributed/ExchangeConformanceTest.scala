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

import wvlet.lang.engine.distributed.ExchangeReference.*
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.JSONArray
import wvlet.uni.json.JSON.JSONBoolean
import wvlet.uni.json.JSON.JSONLong
import wvlet.uni.json.JSON.JSONNull
import wvlet.uni.json.JSON.JSONObject
import wvlet.uni.json.JSON.JSONString
import wvlet.uni.json.JSON.JSONValue
import wvlet.uni.test.UniTest

import scala.io.Source
import scala.util.Using

/**
  * Replays the traces of the Lean model of the exchange protocol (formal/WvletFormal/Exchange/,
  * exported by `lake exe exchange-traces`) against `ExchangeReference`. The model proves that the
  * consumer gets each page exactly once and in order across retries, replays, attempt switches, and
  * spill tiers, and that the first commit wins; this test checks that an implementation makes the
  * same moves.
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

  test("exchange edges follow the model") {
    val walks = arr(fixture("walks")).map(obj)
    walks.size shouldBe 66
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
      val edge = Edge(Level.of(w.str("level")), w.int("pages"), w.int("cap"), w.int("batch"))
      arr(w("steps"))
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
              (
                x.bool("alive"),
                x.int("produced"),
                x.ints("mem"),
                x.ints("spool"),
                x.int("released")
              )
            )
          val actual =
            edge
              .attempts
              .map(x => (x.alive, x.produced, x.mem.toList, x.spool.toList, x.released))
              .toList
          (clue, actual) shouldBe (clue, expected)
          (clue, edge.next, edge.received.toList, edge.failed) shouldBe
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
    }
  }

  test("bucket re-planning follows the model") {
    val traces = arr(fixture("replans")).map(obj)
    traces.size shouldBe 30
    traces.foreach { t =>
      val stage = Stage(t.ints("init"))
      arr(t("steps"))
        .map(obj)
        .zipWithIndex
        .foreach { (step, i) =>
          val op       = obj(step("op"))
          val accepted =
            op.str("op") match
              case "read" =>
                stage.read(op.int("bucket"))
              case "move" =>
                stage.move(op.int("bucket"), op.int("consumer"))
              case "replan" =>
                stage.replan(op.ints("assign"))
              case other =>
                fail(s"Unknown op ${other}")
          val clue  = s"replan step ${i}: ${op}"
          val reads = arr(step("reads")).map(r =>
            arr(r).map {
              case JSONLong(n) =>
                n.toInt
              case other =>
                fail(s"Expected a number: ${other.toJSON}")
            } match
              case List(b, c) =>
                (b, c)
              case other =>
                fail(s"Expected a pair: ${other}")
          )
          (clue, accepted, stage.assign.toList, stage.reads.toList) shouldBe
            (clue, step.bool("accepted"), step.ints("assign"), reads)
        }
    }
  }

end ExchangeConformanceTest
