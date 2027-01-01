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
package wvlet.lang.oltp.mirror

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.oltp.*
import wvlet.lang.engine.catalog.lstore.OltpMirror
import wvlet.lang.test.LeanFixture.*
import wvlet.uni.json.JSON.*
import wvlet.uni.test.UniTest

/**
  * Replays the `mirror` traces of the Lean model (`formal/WvletFormal/Oltp/Mirror.lean`, exported
  * by `lake exe oltp-traces`) through the subscriber: the trace's write sets commit to an OLTP
  * store (split into two mirrored tables by key parity), and each batch and re-seed must land or be
  * rejected as the model decides, leaving the model's rows in L-Store
  */
class MirrorSubscriberConformanceTest extends UniTest:
  import MirrorFixture.*
  import OltpConformance.*

  private val cases = fixture.objects("mirror")

  test("should have traces") {
    (cases.size > 50) shouldBe true
  }

  test("should apply or reject every traced batch as the model does") {
    cases.foreach { c =>
      val name  = str(c("name"))
      val store = OltpStore.inMemory()
      val w     = newWarehouse("conformance")
      val sub   = MirrorSubscriber(store, w, config)
      try
        arr(c("log")).foreach(ws => commit(store, writesOf(ws)))
        sub.reseed(0) shouldBe true
        arr(c("attempts"))
          .map(obj)
          .zip(arr(c("results")).map(obj))
          .zipWithIndex
          .foreach { case ((a, e), i) =>
            val landed =
              a.get("batch") match
                case Some(ft) =>
                  val List(f, t) = arr(ft).map(long)
                  sub.applyBatch(f, t)
                case None =>
                  sub.reseed(long(a("reseed")))
            val at       = s"${name} #${i}"
            val expected = arr(e("rows")).map(r => arr(r).map(long)).map(r => r(0) -> r(1))
            (at, landed) shouldBe (at, e("applied") == JSONBoolean(true))
            w.refresh()
            (at, sub.version) shouldBe (at, Some(long(e("cursor"))))
            (at, rows(w)) shouldBe (at, expected)
          }
      finally
        store.close()
      end try
    }
  }

  test("should follow or refuse the copies of a store as the model does") {
    val marked = fixture.objects("mirrorMarks")
    (marked.size > 30) shouldBe true
    marked.foreach { c =>
      val name   = str(c("name"))
      val w      = newWarehouse("conformance-marks")
      val stores = arr(c("stores")).map { log =>
        val records =
          arr(log)
            .map(arr)
            .foldLeft((IndexedSeq.empty[TxnRecord], 0L)) { case ((rs, last), entry) =>
              val mark   = long(entry(0))
              val writes =
                arr(entry(1))
                  .map(arr)
                  .map(kv =>
                    Write(
                      keyOf(long(kv(0))),
                      kv(1) match
                        case _: JSONNull =>
                          None
                        case v =>
                          Some(Bytes.ofLong(long(v)))
                    )
                  )
                  .toIndexedSeq
              val v   = rs.size + 1L
              val row =
                if mark == last then
                  IndexedSeq.empty
                else
                  IndexedSeq(HistoryMarks.write(v, mark))
              (rs :+ TxnRecord(v, row ++ writes), mark)
            }
            ._1
        val commits = MemoryCommitLog()
        commits.append(records)
        OltpStore(OltpConfig(), commits, LsmStore.inMemory())
      }
      try
        val attempts = arr(c("attempts")).map(obj).zip(arr(c("results")).map(obj)).zipWithIndex
        attempts.foreach { case ((a, e), i) =>
          val sub    = MirrorSubscriber(stores(long(a("store")).toInt), w, config)
          val landed =
            try
              (a.get("batch"), a.get("base")) match
                // What a subscriber read before another one's cut; the subscriber always reads
                // the mirror's own, so only L-Store's test replays these
                case (_, Some(_)) if e("applied") == JSONBoolean(false) =>
                  false
                case (Some(ft), _) =>
                  val List(f, t) = arr(ft).map(long)
                  sub.applyBatch(f, t)
                case (None, _) =>
                  sub.rebuildAt(long(a("rebuild")))
                  true
            catch
              case x: WvletLangException if x.statusCode == StatusCode.UNEXPECTED_STATE =>
                false
          w.refresh()
          val at    = s"${name} #${i}"
          val marks = Seq("even", "odd").map(t =>
            OltpMirror.markOf(w.catalog.latest.tableNamed(t).get._2.properties)
          )
          (at, landed) shouldBe (at, e("applied") == JSONBoolean(true))
          (at, sub.version) shouldBe (at, Some(long(e("cursor"))))
          (at, marks.distinct) shouldBe (at, Seq(long(e("mark"))))
          (at, rows(w)) shouldBe
            (at, arr(e("rows")).map(r => arr(r).map(long)).map(r => r(0) -> r(1)))
        }
      finally
        stores.foreach(_.close())
      end try
    }
  }

end MirrorSubscriberConformanceTest
