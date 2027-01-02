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

import wvlet.lang.api.WvletLangException
import wvlet.lang.lstore.MemoryObjectStore
import wvlet.lang.lstore.ObjectLogStorage
import wvlet.lang.test.LeanFixture
import wvlet.lang.test.LeanFixture.*
import wvlet.uni.json.JSON.*
import wvlet.uni.test.UniTest

import scala.collection.mutable

/**
  * Replays the `objectLogs` runs of `oltp-traces.json` (`cd formal && lake exe oltp-traces`, from
  * `ObjectLog.step`) against an [[ObjectCommitLog]] per writer over one object store: each step
  * must commit exactly when the model's does, and leave the model's versions in the log.
  */
class ObjectLogConformanceTest extends UniTest:
  private def nums(v: JSONValue): Seq[Long] = arr(v).map(long)

  private val cases: List[Map[String, JSONValue]] = LeanFixture
    .load(getClass, "/wvlet/lang/oltp/oltp-traces.json")
    .objects("objectLogs")

  test("should have the traces of the model") {
    cases.size shouldBe 25
  }

  for c <- cases do
    val name = c("name").toJSON
    test(s"should replay the object log trace ${name}") {
      val storage = ObjectLogStorage(MemoryObjectStore(), "s3://b/log/v1")
      val logs    = mutable.Map.empty[Long, ObjectCommitLog]
      val opened  = mutable.Map.empty[Long, Option[TxnRecord]]
      // The writer of the last step, which has caught up with the log
      var last         = 0L
      var checkpointed = false
      c.list("steps")
        .zip(c.list("results"))
        .zipWithIndex
        .foreach { case ((step, want), k) =>
          val (applied, writer) =
            step match
              case JSONObject(Seq(("claim", w))) =>
                val id = w.toJSON.toLong
                logs(id) = ObjectCommitLog.open(storage, "test/1", s"writer-${id}")
                // The log opens from the checkpoint, when there is one
                opened(id) = logs(id).checkpoint
                opened(id).isDefined shouldBe checkpointed
                (true, id)
              case JSONObject(Seq(("checkpoint", _))) =>
                checkpointed = true
                (logs(last).checkpointNow(), last)
              case JSONObject(Seq(("append", args))) =>
                val Seq(w, v, x) = nums(args)
                val ok           =
                  try
                    logs(w).append(
                      IndexedSeq(
                        TxnRecord(v, IndexedSeq(Write(Bytes(x.toString), Some(Bytes.empty))))
                      )
                    )
                    true
                  catch
                    case _: WvletLangException =>
                      false
                (ok, w)
              case other =>
                fail(s"Unexpected step ${other.toJSON}")
          // A writer has caught up with the log after each of its steps
          last = writer
          val log      = logs(writer)
          val rows     = opened(writer).toSeq.flatMap(_.writes) ++ log.readFrom(1).flatMap(_.writes)
          val expected = nums(obj(want)("versions"))
          (k, applied, rows.map(_.key.utf8.toLong).toSet, log.lastVersion) shouldBe
            (k, obj(want).bool("applied"), expected.toSet, expected.size.toLong)
          if opened(writer).isEmpty then
            rows.map(_.key.utf8.toLong) shouldBe expected
        }
    }

  end for

end ObjectLogConformanceTest
