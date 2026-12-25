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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.lstore.MemoryObjectStore
import wvlet.uni.cloud.storage.ObjectUri
import wvlet.uni.json.JSON.JSONBoolean
import wvlet.uni.json.JSON.JSONNull
import wvlet.uni.json.JSON.JSONString
import wvlet.uni.json.JSON.JSONValue
import wvlet.uni.test.UniTest

/**
  * Replays the `replicas` traces of the Lean model (`formal/WvletFormal/Oltp/Replica.lean`) against
  * [[ClientReplica]]: the replica starts from a checkpoint published to an object store, takes the
  * traced tail batches and checkpoint switches, and must apply or reject each as the model does and
  * answer each read with the model's value, or fail it as expired or not yet applied.
  *
  * A traced checkpoint at F with horizon h is published as two runs, as the store leaves them after
  * a compaction at h and a flush: the versions up to h compacted, then the versions h + 1..F.
  * Blocks hold a few entries, so reads cross blocks.
  */
class OltpReplicaConformanceTest extends UniTest:
  import OltpConformance.*

  private val cases = arr(fixture("replicas"))

  test("should have traces") {
    (cases.size > 20) shouldBe true
  }

  test("should apply tail batches and checkpoints and read as the model does") {
    cases.foreach(c => replay(obj(c)))
  }

  private def replay(c: Map[String, JSONValue]): Unit =
    val name = str(c("name"))
    val log  =
      arr(c("log"))
        .zipWithIndex
        .map { (ws, i) =>
          TxnRecord(
            i + 1L,
            arr(ws)
              .map { w =>
                arr(w) match
                  case List(k, _: JSONNull) =>
                    Write(key(num(k)), None)
                  case List(k, v) =>
                    Write(key(num(k)), Some(key(num(v))))
                  case other =>
                    throw AssertionError(s"${name}: bad write ${other}")
              }
              .toIndexedSeq
          )
        }
        .toIndexedSeq
    val checkpoints = CheckpointStore(
      MemoryObjectStore(),
      ObjectUri("test", name.hashCode.toString)
    )
    def publish(f: Long, h: Long): Checkpoint =
      val entries =
        (from: Long, until: Long) =>
          val m = Memtable()
          log
            .filter(r => r.version >= from && r.version <= until)
            .foreach(r => r.writes.foreach(w => m.put(w.key, r.version, w.value)))
          m.entries
      val compacted = LsmStore.compactEntries(entries(1, h), h).toIndexedSeq
      val flushed   = entries(h + 1, f).toIndexedSeq
      val runs      = Seq(flushed -> f, compacted -> h).collect {
        case (es, maxV) if es.nonEmpty =>
          checkpoints.publishRun(es.iterator, maxV, blockBytes = 40)
      }
      val cp = Checkpoint(f, h, runs.toIndexedSeq)
      checkpoints.publish(cp)
      cp

    val List(f0, h0) = arr(c("checkpoint")).map(num)
    val replica      = ClientReplica(checkpoints, publish(f0, h0))

    def read(v: Long, k: Long): String =
      try
        replica.get(key(k), v).map(x => Bytes.readLong(x, 0).toString).getOrElse("null")
      catch
        case e: WvletLangException if e.statusCode == StatusCode.VERSION_EXPIRED =>
          "expired"
        case e: WvletLangException if e.statusCode == StatusCode.INVALID_ARGUMENT =>
          "pending"

    val steps    = arr(c("steps")).map(obj)
    val expected = arr(c("results")).map(obj)
    steps
      .zip(expected)
      .zipWithIndex
      .foreach { case ((s, e), i) =>
        val at                                = s"${name}, step ${i}"
        def nums(field: String): (Long, Long) =
          val List(a, b) = arr(s(field)).map(num)
          (a, b)
        def expectRead(actual: String): Unit =
          val want =
            e.get("read") match
              case Some(JSONString(r)) =>
                r
              case _ =>
                e("value") match
                  case _: JSONNull =>
                    "null"
                  case v =>
                    num(v).toString
          s"${at}: ${actual}" shouldBe s"${at}: ${want}"
        if s.contains("tail") then
          val (first, last) = nums("tail")
          val ok            = replica.offer(log.slice(first.toInt - 1, last.toInt))
          s"${at}: ${ok} ${replica.appliedVersion}" shouldBe
            s"${at}: ${(e("applied") == JSONBoolean(true))} ${num(e("version"))}"
        else if s.contains("switch") then
          val (f, h) = nums("switch")
          val ok     = replica.switchTo(publish(f, h))
          s"${at}: ${ok} ${replica.appliedVersion}" shouldBe
            s"${at}: ${(e("applied") == JSONBoolean(true))} ${num(e("version"))}"
        else if s.contains("read") then
          val (v, k) = nums("read")
          expectRead(read(v, k))
        else
          val (t, k) = nums("readSince")
          if replica.waitFor(t, 0) then
            expectRead(read(replica.appliedVersion, k))
          else
            expectRead("pending")
      }

  end replay

end OltpReplicaConformanceTest
