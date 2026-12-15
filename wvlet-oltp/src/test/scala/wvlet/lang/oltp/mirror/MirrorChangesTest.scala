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

import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.oltp.OltpStore
import wvlet.uni.test.UniTest

import scala.util.Random

/**
  * `changes` of a mirrored table, cut by cut: the mirror's merge-on-read cuts add delete files, and
  * its compactions apply and retire them, yet each cut's changes are exactly the OLTP store's own
  * changes between the two source versions, with updates paired by the delete files' key
  */
class MirrorChangesTest extends UniTest:
  import MirrorFixture.*

  // (k, v, change) of table `even` from warehouse version `from` to `to`
  private def changes(w: LogWarehouse, from: Long, to: Long, net: Boolean) =
    w.changesTable("even", from, to, net, Nil, "c")
      .scan(ScanSpec(columns = Some(Seq("k", "v", "_change"))))
      .flatMap(b =>
        (0 until b.size).map(i =>
          (
            b.column(0).get(i).asInstanceOf[Long],
            b.column(1).get(i).asInstanceOf[Long],
            b.column(2).get(i).asInstanceOf[String]
          )
        )
      )
      .toSeq

  private def evenRows(store: OltpStore, version: Long): Map[Long, Long] =
    storeRows(store, version).filter(_._1 % 2 == 0).toMap

  // The store's changes of the even keys between two versions, as `changes` labels them
  private def expected(before: Map[Long, Long], after: Map[Long, Long]) =
    (before.keySet ++ after.keySet)
      .toSeq
      .flatMap { k =>
        (before.get(k), after.get(k)) match
          case (Some(a), Some(b)) if a != b =>
            Seq((k, a, "update_before"), (k, b, "update_after"))
          case (Some(a), None) =>
            Seq((k, a, "delete"))
          case (None, Some(b)) =>
            Seq((k, b, "insert"))
          case _ =>
            Nil
      }
      .sorted

  private def weights(cs: Seq[(Long, Long, String)]): Map[(Long, Long), Int] = cs
    .groupMapReduce(c => (c._1, c._2))(c =>
      if c._3 == "insert" || c._3 == "update_after" then
        1
      else
        -1
    )(_ + _)
    .filter(_._2 != 0)

  test("should read each cut's changes as the store's own, with merge-on-read and compactions") {
    Seq(false, true).foreach { cow =>
      (1 to 3).foreach { seed =>
        val rnd   = Random(seed)
        val store = OltpStore.inMemory()
        val w     = newWarehouse(s"changes-${seed}")
        // Compact often, so ranges cross compactions that apply and retire delete files
        val sub = MirrorSubscriber(store, w, config.withCopyOnWrite(cow))
        try
          commit(store, (0L until 16L).map(k => k -> Some(k)))
          def cutNow(): (Map[Long, Long], Long) =
            sub.cut()
            w.refresh()
            (evenRows(store, sub.version.get), w.catalog.head)
          var cuts = Seq(cutNow())
          (1 to 10).foreach { _ =>
            (1 to 1 + rnd.nextInt(3)).foreach { _ =>
              commit(
                store,
                Seq.fill(1 + rnd.nextInt(4))(
                  rnd.nextInt(16).toLong ->
                    Option.when(rnd.nextInt(4) > 0)(rnd.nextInt(1000).toLong)
                )
              )
            }
            cuts :+= cutNow()
          }
          cuts
            .zip(cuts.tail)
            .foreach { case ((rows0, v0), (rows1, v1)) =>
              val want = expected(rows0, rows1)
              // The cut and the compactions after it: only the cut changes rows. A merge-on-read
              // cut pairs updates by its delete file's key; a copy-on-write one has no key
              val got = changes(w, v0, v1, net = false)
              if cow then
                weights(got) shouldBe weights(want)
              else
                got.sorted shouldBe want
              weights(changes(w, v0, v1, net = true)) shouldBe weights(want)
            }
          val (first, last) = (cuts.head, cuts.last)
          weights(changes(w, first._2, last._2, net = false)) shouldBe
            weights(expected(first._1, last._1))
        finally
          store.close()
        end try
      }
    }
  }

end MirrorChangesTest
