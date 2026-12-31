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
import wvlet.uni.http.HttpServer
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
  * [[EpochWriter]] per epoch, and epoch claims in a [[LogArchive]]. The model's node 3 k + i is
  * node i with its k-th disk, an empty folder at first. Each step must apply exactly when the
  * model's does, a recovery must start from the model's log, and each node and writer must end with
  * the model's state, also after the nodes reopen from disk.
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

  test("should have the traces of the model") {
    cases.size >= 14 shouldBe true
  }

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
      val root                     = OltpTestDirs.newDir("epochs")
      def open(disk: Int): LogNode = LogNode(
        disk % 3,
        root / s"disk-${disk}",
        newDisk = () => s"d${disk}"
      )
      var nodes   = mutable.TreeMap.empty[Int, LogNode]
      val servers = mutable.ArrayBuffer.empty[HttpServer]
      val remotes = mutable.Map.empty[Int, RemoteLogNode]

      def clientOf(disk: Int): LogNodeClient =
        val node = nodes.getOrElseUpdate(disk, open(disk))
        if overHttp then
          remotes.getOrElseUpdate(
            disk, {
              servers += LogNodeServer.start(node)
              RemoteLogNode(disk % 3, s"http://127.0.0.1:${servers.last.localPort}")
            }
          )
        else
          node

      // The disk that each node has at the moment
      val current              = Array(0, 1, 2)
      def use(disk: Long): Int =
        val i = (disk % 3).toInt
        current(i) = disk.toInt
        i
      val clients: IndexedSeq[LogNodeClient] = (0 until 3).map { i =>
        new LogNodeClient:
          private def now                                                = clientOf(current(i))
          override def id: Int                                           = i
          override def info(by: Option[LogEpoch])                        = now.info(by)
          override def seal(to: LogEpoch)                                = now.seal(to)
          override def read(to: LogEpoch, version: Long, maxBytes: Long) = now.read(
            to,
            version,
            maxBytes
          )
          override def deliver(to: LogEpoch, part: LogPart)        = now.deliver(to, part)
          override def truncateBefore(to: LogEpoch, version: Long) = now.truncateBefore(to, version)
      }
      val archive = LogArchive(MemoryObjectStore(), ObjectUri("test", "log"))
      val first   = EpochClaim("test", "writer-0", "0", IndexedSeq("d0", "d1", "d2"))
      val writers = mutable.Map[Long, EpochWriter](
        0L -> EpochWriter.first(clients, first.group, first.members)
      )
      // The last claim of each writer
      val claims = mutable.Map(0L -> 0L)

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
                val e      = num(args)
                val before =
                  if archive.latestEpoch == 0 then
                    first
                  else
                    archive.claimOf(archive.latestEpoch)
                val ok = archive.claim(e, before.copy(token = s"${e}"))
                if ok then
                  writers(e) = EpochWriter(e, clients, first.group, before.members)
                  claims(e) = e
                s"""{"applied":${ok}}"""
              case "admit" =>
                val a       = arr(args)
                val e       = num(a(0))
                val members = nums(a(1)).map(d => s"d${d}")
                val w       = writers(e)
                val ok      = w
                  .admission()
                  .exists { next =>
                    next shouldBe members.toIndexedSeq
                    val claimed = archive.claim(
                      claims(e) + 1,
                      EpochClaim(first.group, "", s"${e}", next)
                    )
                    w.admitted(claimed)
                    if claimed then
                      claims(e) += 1
                    claimed
                  }
                s"""{"applied":${ok}}"""
              case "seal" =>
                val Seq(e, i) = nums(args)
                s"""{"applied":${writers.get(e).exists(_.seal(use(i)))}}"""
              case "recover" =>
                val a = arr(args)
                writers.get(num(a(0))).flatMap(_.recover(nums(a(1)).map(use))) match
                  case Some(_) =>
                    s"""{"applied":true,"log":${logJson(writers(num(a(0))).tailFrom(1))}}"""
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
                s"""{"applied":${writers.get(e).exists(_.deliver(use(i), n))}}"""
              case "ack" =>
                val a  = arr(args)
                val ok = writers
                  .get(num(a(0)))
                  .exists(_.ack(num(a(1)), nums(a(2)).map(d => (d % 3).toInt)))
                s"""{"applied":${ok}}"""
              case other =>
                fail(s"Unknown step ${other}")
          debug(s"${k}: ${step.toJSON} -> ${actual}")
          norm(actual) shouldBe norm(want.toJSON)
        }

      def checkNodes(): Unit = arr(field(c, "nodes"))
        .zipWithIndex
        .foreach { (want, disk) =>
          norm(nodeJson(nodes.getOrElseUpdate(disk, open(disk)))) shouldBe norm(want.toJSON)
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
      remotes.values.foreach(_.close())
      servers.foreach(_.stop())
      nodes.values.foreach(_.close())
      nodes = mutable.TreeMap.empty
      checkNodes()
      nodes.values.foreach(_.close())
    }
  end for

end EpochConformanceTest
