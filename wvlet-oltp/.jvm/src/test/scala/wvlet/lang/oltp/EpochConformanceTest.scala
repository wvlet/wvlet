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
package wvlet.lang.oltp

import wvlet.lang.lstore.MemoryObjectStore
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.json.JSON
import wvlet.uni.json.JSON.JSONArray
import wvlet.uni.json.JSON.JSONObject
import wvlet.uni.json.JSON.JSONValue
import wvlet.uni.test.UniTest

import scala.collection.mutable
import scala.io.Source
import scala.util.Using

/**
  * Replays the `epochs` runs of `oltp-traces.json` (`cd formal && lake exe oltp-traces`, from
  * `Epoch.step`) against three [[LogNode]]s on disk, called directly and over HTTP, an
  * [[EpochWriter]] per epoch, and epoch claims in a [[LogArchive]]: each step must apply exactly
  * when the model's does, a recovery must start from the model's log, and each node and writer must
  * end with the model's state, also after the nodes reopen from disk.
  */
class EpochConformanceTest extends UniTest:
  private val cases: List[JSONValue] =
    val text =
      Using.resource(
        Source.fromInputStream(getClass.getResourceAsStream("/wvlet/lang/oltp/oltp-traces.json"))
      )(_.mkString)
    arr(field(JSON.parse(text), "epochs"))

  private def field(v: JSONValue, name: String): JSONValue =
    v match
      case JSONObject(entries) =>
        entries
          .collectFirst { case (`name`, x) =>
            x
          }
          .getOrElse(fail(s"No ${name} in ${v.toJSON}"))
      case other =>
        fail(s"Expected a JSON object: ${other.toJSON}")

  private def arr(v: JSONValue): List[JSONValue] =
    v match
      case JSONArray(elems) =>
        elems.toList
      case other =>
        fail(s"Expected a JSON array: ${other.toJSON}")

  private def num(v: JSONValue): Long       = v.toJSON.toLong
  private def nums(v: JSONValue): Seq[Long] = arr(v).map(num)

  /** The same JSON text for equal values, whatever the spacing */
  private def norm(json: String): String = JSON.parse(json).toJSON

  private def entry(r: TxnRecord): Long = r.writes.head.key.utf8.toLong

  private def logJson(rs: Seq[TxnRecord]): String = rs.map(entry).mkString("[", ",", "]")

  private def nodeJson(n: LogNode): String =
    s"""{"promised":${n.promised},"epoch":${n.epoch},"log":${logJson(n.readFrom(1))}}"""

  for
    c        <- cases
    overHttp <- Seq(false, true)
  do
    val name = field(c, "name").toJSON
    val via  =
      if overHttp then
        " over HTTP"
      else
        ""
    test(s"should replay the epoch trace ${name}${via}") {
      val root    = OltpTestDirs.newDir("epochs")
      var nodes   = (0 until 3).map(i => LogNode(i, root / s"node-${i}"))
      val servers =
        if overHttp then
          nodes.map(n => LogNodeServer.start(n))
        else
          IndexedSeq.empty
      val remotes = servers
        .zipWithIndex
        .map((s, i) => RemoteLogNode(i, s"http://127.0.0.1:${s.localPort}"))
      val clients: IndexedSeq[LogNodeClient] =
        if overHttp then
          remotes
        else
          nodes
      val archive = LogArchive(MemoryObjectStore(), ObjectUri("test", "log"))
      val writers = mutable.Map[Long, EpochWriter](0L -> EpochWriter.first(clients))

      val steps    = arr(field(c, "steps"))
      val expected = arr(field(c, "results"))
      steps
        .zip(expected)
        .zipWithIndex
        .foreach { case ((step, want), k) =>
          val (op, args) =
            step match
              case JSONObject(Seq((op, args))) =>
                (op, args)
              case other =>
                fail(s"Unexpected step ${other.toJSON}")
          val actual: String =
            op match
              case "start" =>
                val e  = num(args)
                val ok = archive.claim(e, s"writer-${e}")
                if ok then
                  writers(e) = EpochWriter(e, clients)
                s"""{"applied":${ok}}"""
              case "seal" =>
                val Seq(e, i) = nums(args)
                s"""{"applied":${writers.get(e).exists(_.seal(i.toInt))}}"""
              case "recover" =>
                val a = arr(args)
                writers.get(num(a(0))).flatMap(_.recover(nums(a(1)).map(_.toInt))) match
                  case Some(r) =>
                    s"""{"applied":true,"log":${logJson(r.records)}}"""
                  case None =>
                    """{"applied":false}"""
              case "append" =>
                val a  = arr(args)
                val ok = writers
                  .get(num(a(0)))
                  .exists { w =>
                    val records = nums(a(1))
                      .zipWithIndex
                      .map { case (x, j) =>
                        TxnRecord(w.length + j + 1, IndexedSeq(Write(Bytes(x.toString), None)))
                      }
                    w.append(records.toIndexedSeq)
                  }
                s"""{"applied":${ok}}"""
              case "deliver" =>
                val Seq(e, i, n) = nums(args)
                s"""{"applied":${writers.get(e).exists(_.deliver(i.toInt, n))}}"""
              case "ack" =>
                val a  = arr(args)
                val ok = writers.get(num(a(0))).exists(_.ack(num(a(1)), nums(a(2)).map(_.toInt)))
                s"""{"applied":${ok}}"""
              case other =>
                fail(s"Unknown step ${other}")
          debug(s"${k}: ${step.toJSON} -> ${actual}")
          norm(actual) shouldBe norm(want.toJSON)
        }

      def checkNodes(): Unit = nodes
        .map(nodeJson)
        .zip(arr(field(c, "nodes")))
        .foreach { case (a, b) =>
          norm(a) shouldBe norm(b.toJSON)
        }

      checkNodes()
      val logs = writers
        .toSeq
        .sortBy(_._1)
        .collect {
          case (e, w) if w.hasLog =>
            s"[${e},${logJson(w.tailFrom(1))}]"
        }
        .mkString("[", ",", "]")
      norm(logs) shouldBe norm(field(c, "logs").toJSON)

      // Every answer was synced, so the nodes reopen in the same state
      remotes.foreach(_.close())
      servers.foreach(_.stop())
      nodes.foreach(_.close())
      nodes = (0 until 3).map(i => LogNode(i, root / s"node-${i}"))
      checkNodes()
      nodes.foreach(_.close())
    }
  end for

end EpochConformanceTest
