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

import wvlet.lang.test.LeanFixture.*
import wvlet.uni.json.JSON.JSONNull
import wvlet.uni.json.JSON.JSONValue
import wvlet.uni.test.UniTest

/**
  * Replays the `compactions` traces of the Lean model (`formal/WvletFormal/Oltp/Compaction.lean`)
  * against [[LsmStore]], in memory and in files: after each flush or merge, every read at or above
  * the highest horizon must return the model's value.
  */
class OltpCompactionConformanceTest extends UniTest:
  import OltpConformance.*

  private val cases = fixture.objects("compactions")

  test("should have traces") {
    (cases.size > 50) shouldBe true
  }

  test("should read as the model does after merges in memory") {
    cases.foreach(replay(_, LsmStore.inMemory()))
  }

  test("should read as the model does after merges of files") {
    cases.foreach(replay(_, LsmStore.open(OltpTestDirs.newDir("merge"), maxFileBytes = 1)))
  }

  private def optNum(v: JSONValue): Option[Long] =
    v match
      case _: JSONNull =>
        None
      case n =>
        Some(long(n))

  private def replay(c: Map[String, JSONValue], lsm: LsmStore): Unit =
    val name = str(c("name"))
    val log  = arr(c("log"))
      .zipWithIndex
      .map { (ws, i) =>
        val writes = arr(ws).map { w =>
          val List(k, v) = arr(w)
          Write(key(long(k)), optNum(v).map(key))
        }
        TxnRecord(i + 1L, writes.toIndexedSeq)
      }
    try arr(c("steps"))
        .map(obj)
        .zip(arr(c("results")).map(obj))
        .zipWithIndex
        .foreach { case ((step, result), i) =>
          step.get("flush") match
            case Some(upTo) =>
              lsm.apply(log.filter(r => r.version > lsm.flushedVersion && r.version <= long(upTo)))
              lsm.freezeIfAbove(0)
              lsm.flushOldest()
            case None =>
              // The model counts from the oldest run, the store from the newest
              val List(h, from, n) = arr(step("merge")).map(long)
              val end              = lsm.current.runs.size - from.toInt
              lsm.merge(end - n.toInt until end, h)
          val at = s"${name}, step ${i}"
          s"${at}: ${lsm.current.runs.size} runs" shouldBe s"${at}: ${long(result("runs"))} runs"
          arr(result("reads")).foreach { r =>
            val v :: values = arr(r): @unchecked
            val expected    = values.map(optNum)
            val actual      = (1L to expected.size.toLong)
              .map(k => lsm.get(key(k), long(v)).map(Bytes.readLong(_, 0)))
              .toList
            s"${at} at ${long(v)}: ${actual}" shouldBe s"${at} at ${long(v)}: ${expected}"
          }
        }
    finally lsm.close()

  end replay

end OltpCompactionConformanceTest
