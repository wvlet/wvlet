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
import wvlet.lang.engine.catalog.ParquetSource
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.lstore.FileId
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.oltp.Bytes
import wvlet.lang.oltp.OltpConformance
import wvlet.lang.oltp.OltpStore
import wvlet.uni.json.JSON.*
import wvlet.uni.test.UniTest

import scala.collection.mutable

/**
  * Replays the `mirrorFiles` traces of the Lean model (`Mirror.lstep`, exported by `lake exe
  * oltp-traces`), except those read through the change feed, through the subscriber and L-Store:
  * the trace's write sets commit to an OLTP store mirrored as one table; merge-on-read and
  * copy-on-write cuts and re-seeds go through [[MirrorSubscriber]], compactions from a base through
  * [[LogWarehouse.rewriteFilesAt]] read at the version after that many attempts, and retirements of
  * delete files through the same call without files. Each attempt must land or be rejected as the
  * model decides, leaving the model's cursor, rows, data files `[id, since]`, and delete files
  * `[seq, keys]`, with the model's seqs mapped to the L-Store commits that made them. A compaction
  * whose rows the delete files all hide writes no file, where the model adds an empty one; that
  * file is left out of the comparison.
  */
class MirrorFilesConformanceTest extends UniTest:
  import MirrorFixture.*
  import OltpConformance.*

  private val cases = arr(fixture("mirrorFiles"))
    .map(obj)
    .filterNot(c => arr(c("attempts")).exists(a => obj(a).contains("feed")))

  private val table  = even.withName("t")
  private val single = MirrorConfig("src", Seq(table)).noCompactAt()

  private def put(store: OltpStore, writes: Seq[(Long, Option[Long])]): Unit =
    val tx = store.begin()
    if writes.isEmpty then
      tx.put(otherKey(0), Bytes.ofLong(0))
    writes.foreach {
      case (k, Some(v)) =>
        tx.put(table.prefix ++ Bytes.ofLong(k), Bytes.ofLong(v))
      case (k, None) =>
        tx.delete(table.prefix ++ Bytes.ofLong(k))
    }
    tx.commit()

  private def tableRows(w: LogWarehouse): Seq[(Long, Long)] =
    w.refresh()
    w.table("t")
      .scan(ScanSpec())
      .flatMap(b =>
        (0 until b.size).map(i =>
          b.column(0).get(i).asInstanceOf[Long] -> b.column(1).get(i).asInstanceOf[Long]
        )
      )
      .toSeq
      .sorted

  private def deleteKeys(w: LogWarehouse, path: String): Seq[Long] =
    ParquetSource("d", s"${w.root.stripSuffix("/")}/${path}")
      .scan(ScanSpec())
      .flatMap(b => (0 until b.size).map(i => b.column(0).get(i).asInstanceOf[Long]))
      .toSeq
      .distinct
      .sorted

  test("should have traces of every kind of attempt") {
    val kinds = cases.flatMap(c => arr(c("attempts")).flatMap(a => obj(a).keys)).toSet
    kinds shouldBe Set("mor", "cow", "reseed", "compact", "retire")
  }

  test("should commit or reject every traced attempt as the model does") {
    cases.foreach { c =>
      val name  = str(c("name"))
      val store = OltpStore.inMemory()
      val w     = newWarehouse("files-conformance")
      val mor   = MirrorSubscriber(store, w, single)
      val cow   = MirrorSubscriber(store, w, single.withCopyOnWrite())
      try
        arr(c("log")).foreach { ws =>
          put(
            store,
            arr(ws)
              .map(arr)
              .map {
                case List(k, _: JSONNull) =>
                  num(k) -> None
                case List(k, v) =>
                  num(k) -> Some(num(v))
                case other =>
                  fail(s"Unexpected write: ${other}")
              }
          )
        }
        mor.reseed(0) shouldBe true
        val tableId = w.catalog.latest.tableNamed("t").get._1
        // The model's seq of each L-Store commit that made one, and the version after each attempt
        val modelSeq                       = mutable.Map.empty[Long, Long]
        var seq                            = 0L
        val versions                       = mutable.ArrayBuffer(w.catalog.head)
        val empty                          = mutable.Set.empty[Long]
        def realSeq(m: Long): Option[Long] = modelSeq.collectFirst {
          case (r, s) if s == m =>
            r
        }
        def deletesOf(seqs: Seq[Long]): Seq[FileId] =
          val real = seqs.flatMap(realSeq).toSet
          w.catalog.latest.deleteFiles(tableId).map(_._1).filter(f => real.contains(f.seq))
        def rewrite(base: Long, files: Seq[FileId], retire: Seq[FileId]): Boolean =
          try
            w.rewriteFilesAt("t", base, files, retire)
            true
          catch
            case e: WvletLangException if e.statusCode == StatusCode.COMMIT_CONFLICT =>
              false
        arr(c("attempts"))
          .map(obj)
          .zip(arr(c("results")).map(obj))
          .zipWithIndex
          .foreach { case ((a, e), i) =>
            val at               = s"${name} #${i}"
            val before           = w.catalog.head
            val (landed, newSeq) =
              a.keys.head match
                case "mor" =>
                  val List(f, t) = arr(a("mor")).map(num)
                  (mor.applyBatch(f, t), true)
                case "cow" =>
                  val List(f, t) = arr(a("cow")).map(num)
                  (cow.applyBatch(f, t), true)
                case "reseed" =>
                  (mor.reseed(num(a("reseed"))), true)
                case "compact" =>
                  val op   = obj(a("compact"))
                  val base = versions(num(op("base")).toInt)
                  val ids  = arr(op("files")).map(num).flatMap(realSeq).toSet
                  val src  = w.catalog.at(base).files(tableId).map(_._1).filter(f => ids(f.seq))
                  (rewrite(base, src, deletesOf(arr(op("retire")).map(num))), true)
                case "retire" =>
                  (rewrite(w.catalog.head, Nil, deletesOf(arr(a("retire")).map(num))), false)
                case other =>
                  fail(s"Unexpected attempt: ${other}")
            (at, landed) shouldBe (at, e("applied") == JSONBoolean(true))
            w.refresh()
            val head = w.catalog.head
            if landed && newSeq then
              seq += 1
              if head > before then
                modelSeq(head) = seq
              // A compaction whose rows were all hidden wrote no file at its seq
              if a.contains("compact") && !w.catalog.latest.files(tableId).exists(_._1.seq == head)
              then
                empty += seq
            versions += head
            def model(r: Long): Long = modelSeq.getOrElse(r, fail(s"${at}: seq ${r} isn't mapped"))
            val expectedFiles        =
              arr(e("files"))
                .map(f => arr(f).map(num))
                .collect {
                  case List(id, since) if !empty(id) =>
                    (id, since)
                }
                .sorted
            val files =
              w.catalog
                .latest
                .files(tableId)
                .map((f, p) => (model(f.seq), model(p.sinceOf(f))))
                .sorted
            val expectedDeletes =
              arr(e("deletes"))
                .map(arr)
                .map { case List(s, ks) =>
                  num(s) -> arr(ks).map(num).sorted
                }
                .sorted
            val deletes =
              w.catalog
                .latest
                .deleteFiles(tableId)
                .map((f, p) => model(f.seq) -> deleteKeys(w, p.file.path))
                .sorted
            (at, mor.version) shouldBe (at, Some(num(e("cursor"))))
            (at, tableRows(w)) shouldBe
              (at, arr(e("rows")).map(r => arr(r).map(num)).map(r => r(0) -> r(1)).sorted)
            (at, files) shouldBe (at, expectedFiles)
            (at, deletes) shouldBe (at, expectedDeletes)
          }
      finally
        store.close()
      end try
    }
  }

end MirrorFilesConformanceTest
