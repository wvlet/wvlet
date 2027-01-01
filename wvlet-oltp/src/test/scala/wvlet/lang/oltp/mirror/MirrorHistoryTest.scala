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
import wvlet.lang.api.search.TextAnalyzer
import wvlet.lang.engine.catalog.lstore.LogProtocol
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.engine.catalog.lstore.OltpMirror
import wvlet.lang.engine.catalog.lstore.TextIndexes
import wvlet.lang.engine.catalog.lstore.VectorIndexes
import wvlet.lang.engine.vector.Field
import wvlet.lang.engine.vector.PType
import wvlet.lang.engine.vector.Schema
import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.MemoryLogStorage
import wvlet.lang.lstore.index.VectorMetric
import wvlet.lang.oltp.*
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

import scala.collection.mutable
import scala.util.Random

/** Mirrors whose store is replaced by an older copy of itself (`History.lean`) */
class MirrorHistoryTest extends UniTest:
  import MirrorFixture.*

  /** A store that can be closed, copied, and opened again */
  private trait Place:
    def open(): OltpStore
    def copy(): Place

  private class Folder(dir: IOPath) extends Place:
    def open(): OltpStore = OltpStore.open(dir)
    def copy(): Place     =
      val to                                      = OltpTestDirs.newDir("history-copy")
      def copyAll(from: IOPath, to: IOPath): Unit =
        FileSystem.createDirectoryIfNotExists(to)
        FileSystem
          .list(from)
          .foreach { p =>
            if FileSystem.isDirectory(p) then
              copyAll(p, to / p.fileName)
            else
              FileSystem.writeBytes(to / p.fileName, OltpTestDirs.readFile(p))
          }
      copyAll(dir, to)
      Folder(to)

  private class Bucket(storage: LogStorage) extends Place:
    def open(): OltpStore = OltpStore(
      OltpConfig(),
      ObjectCommitLog.open(storage, "test/1"),
      LsmStore.inMemory()
    )

    def copy(): Place =
      val to = MemoryLogStorage()
      storage.list("").foreach(p => to.putIfAbsent(p, storage.read(p).get))
      Bucket(to)

  private def places: Seq[(String, () => Place)] = Seq(
    "a local log"              -> (() => Folder(OltpTestDirs.newDir("history"))),
    "a log on an object store" -> (() => Bucket(MemoryLogStorage()))
  )

  private def using[A](store: OltpStore)(body: OltpStore => A): A =
    try body(store)
    finally store.close()

  private def refused(body: => Any): String =
    val e = intercept[WvletLangException](body)
    e.statusCode shouldBe StatusCode.UNEXPECTED_STATE
    e.getMessage shouldContain "Mirror 'src' can't follow this store"
    e.getMessage

  private def marksOf(w: LogWarehouse): Seq[Long] =
    w.refresh()
    Seq("even", "odd")
      .flatMap(w.catalog.latest.tableNamed(_))
      .map((_, row) => OltpMirror.markOf(row.properties))

  for (name, newPlace) <- places do
    test(s"should not follow an older copy with ${name}, until a rebuild") {
      // The copy has versions 1 and 2 of the mirror's 4, then commits more, up to each of these
      Seq(2L, 3L, 4L, 5L).foreach { last =>
        val w        = newWarehouse("copy")
        val original = newPlace()
        using(original.open()) { s =>
          commit(s, Seq(1L -> Some(10L), 2L -> Some(20L)))
          commit(s, Seq(3L -> Some(30L)))
        }
        val copy = original.copy()
        val kept =
          using(original.open()) { s =>
            commit(s, Seq(4L -> Some(40L)))
            commit(s, Seq(5L -> Some(50L)))
            MirrorSubscriber(s, w, config).cut() shouldBe Some(4L)
            rows(w)
          }
        using(copy.open()) { s =>
          (3L to last).foreach(v => commit(s, Seq((10 + v) -> Some(v))) shouldBe v)
          val sub    = MirrorSubscriber(s, w, config)
          val reason = refused(sub.resume())
          if last < 4 then
            reason shouldContain s"at version 4, ahead of the store at ${last}"
          else
            reason shouldContain "table even is at version 4 of another history"
          s.pinned shouldBe Map.empty
          refused(sub.cut()) shouldBe reason
          rows(w) shouldBe kept

          sub.rebuild() shouldBe last
          rows(w) shouldBe storeRows(s, last)
          s.pinned shouldBe Map(sub.pinName -> last)
          commit(s, Seq(1L -> None))
          sub.cut() shouldBe Some(last + 1)
          rows(w) shouldBe storeRows(s, last + 1)
        }
        // Now the original can't go on
        using(original.open()) { s =>
          commit(s, Seq(1L -> Some(1L)))
          commit(s, Seq(1L -> Some(2L)))
          refused(MirrorSubscriber(s, w, config).cut())
        }
      }
    }

    test(s"should follow a copy that has all of the mirror's versions, with ${name}") {
      val w        = newWarehouse("later-copy")
      val original = newPlace()
      val copy     = using(original.open()) { s =>
        commit(s, Seq(1L -> Some(10L)))
        MirrorSubscriber(s, w, config).cut() shouldBe Some(1L)
        commit(s, Seq(2L -> Some(20L)))
        original
      }.copy()
      using(copy.open()) { s =>
        commit(s, Seq(3L -> Some(30L)))
        val sub = MirrorSubscriber(s, w, config)
        sub.resume() shouldBe Some(1L)
        sub.cut() shouldBe Some(3L)
        rows(w) shouldBe storeRows(s, 3)
        marksOf(w) shouldBe Seq.fill(2)(s.markAt(3).get)
      }
      using(original.open()) { s =>
        commit(s, Seq(4L -> Some(40L)))
        val sub = MirrorSubscriber(s, w, config)
        refused(sub.cut()) shouldNotContain "split"
      }
    }

  end for

  test("should name the version after which the histories split") {
    val w     = newWarehouse("split")
    val place = Folder(OltpTestDirs.newDir("history"))
    using(place.open()) { s =>
      commit(s, Seq(1L -> Some(10L)))
      val copy = place.copy()
      commit(s, Seq(2L -> Some(20L)))
      MirrorSubscriber(s, w, config).cut() shouldBe Some(2L)
      using(copy.open()) { c =>
        (3L to 5L).foreach(k => commit(c, Seq(k -> Some(k))))
        refused(MirrorSubscriber(c, w, config).cut()) shouldContain "split from it after version 1,"
      }
    }
  }

  test("should compare every table that is mirrored, also when one is new to the mirror") {
    val w     = newWarehouse("new-table")
    val place = Folder(OltpTestDirs.newDir("history"))
    val copy  = place.copy()
    using(place.open()) { s =>
      commit(s, Seq(2L -> Some(20L)))
      MirrorSubscriber(s, w, config.withTables(Seq(even))).cut() shouldBe Some(1L)
    }
    using(copy.open()) { s =>
      commit(s, Seq(2L -> Some(99L)))
      commit(s, Seq(1L -> Some(99L)))
      val sub = MirrorSubscriber(s, w, config)
      sub.version shouldBe None
      refused(sub.resume())
      refused(sub.cut())
    }
    using(place.open()) { s =>
      commit(s, Seq(1L -> Some(10L)))
      val sub = MirrorSubscriber(s, w, config)
      sub.cut() shouldBe Some(2L)
      rows(w) shouldBe storeRows(s, 2)
      marksOf(w) shouldBe Seq.fill(2)(s.markAt(2).get)
    }
  }

  test("should let only one of two live copies land on the version both read") {
    val place = Folder(OltpTestDirs.newDir("history"))
    val w     = newWarehouse("live")
    using(place.open()) { a =>
      commit(a, Seq(1L -> Some(10L), 2L -> Some(20L)))
      MirrorSubscriber(a, w, config).cut() shouldBe Some(1L)
      using(place.copy().open()) { b =>
        commit(a, Seq(1L -> Some(11L)))
        commit(b, Seq(2L -> Some(22L)))
        commit(b, Seq(2L -> Some(23L)))
        // The cut of a lands after b compared the mirror with its store, while b builds its cut
        val other  = MirrorSubscriber(a, w.sibling(), config)
        var landed = Option.empty[Long]
        val racing = even.copy(decodeRow =
          (pk, v) =>
            if landed.isEmpty then
              landed = other.cut()
            even.decodeRow(pk, v)
        )
        val subB = MirrorSubscriber(b, w, config.withTables(Seq(racing, odd)))
        subB.applyBatch(1, 3) shouldBe false
        landed shouldBe Some(2L)
        refused(subB.cut())
        rows(w) shouldBe storeRows(a, 2)
      }
    }
  }

  test("should write the mark of each step's own version in a catch-up") {
    val w     = newWarehouse("steps")
    val place = Folder(OltpTestDirs.newDir("history"))
    using(place.open()) { s =>
      commit(s, Seq(1L -> Some(10L), 2L -> Some(20L)))
      MirrorSubscriber(s, w, config).cut() shouldBe Some(1L)
      commit(s, Seq(1L -> Some(11L)))
    }
    using(place.open()) { s =>
      (3L to 6L).foreach(k => commit(s, Seq(k -> Some(k))))
      val sub = MirrorSubscriber(s, w, config)
      sub.applyBatch(1, 2) shouldBe true
      s.markAt(2) shouldBe s.markAt(1)
      marksOf(w) shouldBe Seq.fill(2)(s.markAt(1).get)
      // Another subscriber goes on from the step
      MirrorSubscriber(s, w, config.withMaxCatchUpVersions(1)).cut() shouldBe Some(6L)
      rows(w) shouldBe storeRows(s, 6)
      marksOf(w) shouldBe Seq.fill(2)(s.markAt(6).get)
    }
  }

  // The log of a store from before marks
  private def unmarked(records: (Long, Long)*): MemoryCommitLog =
    val log = MemoryCommitLog()
    log.append(
      records
        .zipWithIndex
        .map { case ((k, v), i) =>
          TxnRecord(i + 1, IndexedSeq(Write(keyOf(k), Some(Bytes.ofLong(v)))))
        }
        .toIndexedSeq
    )
    log

  test("should go on with a store and a mirror from before marks, and mark both") {
    val w        = newWarehouse("upgrade")
    val log      = unmarked(1L -> 10L, 2L -> 20L)
    def features = LogProtocol.read(w.catalog.storage).writerFeatures.keySet
    using(OltpStore(OltpConfig(), log, LsmStore.inMemory())) { s =>
      s.markAt(2) shouldBe Some(0L)
      val sub = MirrorSubscriber(s, w, config)
      sub.cut() shouldBe Some(2L)
      w.catalog
        .latest
        .tableNamed("even")
        .get
        ._2
        .properties
        .contains(OltpMirror.markProperty) shouldBe false
      features shouldBe Set.empty
      sub.resume() shouldBe Some(2L)
      commit(s, Seq(1L -> Some(11L))) shouldBe 3L
      sub.cut() shouldBe Some(3L)
      rows(w) shouldBe storeRows(s, 3)
      marksOf(w) shouldBe Seq.fill(2)(s.markAt(3).get)
      (s.markAt(3).get > 0) shouldBe true
      features shouldBe Set(LogProtocol.OltpMirrorMarks.name)
    }
  }

  test("should keep a table's properties and text index in a rebuild") {
    val schema = Schema(IndexedSeq(Field("k", PType.Int64), Field("body", PType.Str)))
    val docs   = MirrorTable(
      "docs",
      even.prefix,
      schema,
      "k",
      pk => Bytes.readLong(pk, 0),
      (pk, v) => IndexedSeq(Bytes.readLong(pk, 0), s"w${Bytes.readLong(v, 0)}")
    )
    val c = config.withTables(Seq(docs))
    val w = newWarehouse("rebuild")
    w.create("docs", schema, Map("retention.days" -> "3"), replace = false)
    w.createTextIndex("docs", Seq("body"), TextAnalyzer.default)
    using(OltpStore.inMemory()) { s =>
      commit(s, Seq(2L -> Some(20L)))
      MirrorSubscriber(s, w, c).cut() shouldBe Some(1L)
    }
    val (id, before) = w.catalog.latest.tableNamed("docs").get
    TextIndexes.declared(before.properties).size shouldBe 1
    using(OltpStore.inMemory()) { s =>
      commit(s, Seq(4L -> Some(40L)))
      val sub = MirrorSubscriber(s, w, c)
      refused(sub.cut())
      sub.rebuild() shouldBe 1L
      val (newId, after) = w.catalog.latest.tableNamed("docs").get
      newId shouldNotBe id
      after.properties - OltpMirror.markProperty shouldBe
        before.properties - OltpMirror.markProperty
      sub.close()
    }
  }

  test("should keep the indexes of the columns that remain in a rebuild") {
    val before = Schema(
      IndexedSeq(
        Field("old", PType.Str),
        Field("k", PType.Int64),
        Field("vec", PType.ListT(PType.Float64))
      )
    )
    def table(s: Schema) = MirrorTable(
      "docs",
      even.prefix,
      s,
      "k",
      pk => Bytes.readLong(pk, 0),
      (pk, v) =>
        s.fields
          .map {
            _.name match
              case "k" =>
                Bytes.readLong(pk, 0)
              case "vec" =>
                IndexedSeq(1.0, 2.0)
              case _ =>
                "text"
          }
    )
    val w = newWarehouse("rebuild-indexes")
    w.create("docs", before, Map.empty, replace = false)
    w.createTextIndex("docs", Seq("old"), TextAnalyzer.default)
    w.createVectorIndex("docs", "vec", VectorMetric.Cosine)
    using(OltpStore.inMemory()) { s =>
      commit(s, Seq(2L -> Some(20L)))
      MirrorSubscriber(s, w, config.withTables(Seq(table(before)))).cut() shouldBe Some(1L)
    }
    using(OltpStore.inMemory()) { s =>
      commit(s, Seq(4L -> Some(40L)))
      // The table no longer has the column of the text index, which moves the other column's id
      val after = Schema(before.fields.tail)
      MirrorSubscriber(s, w, config.withTables(Seq(table(after)))).rebuild() shouldBe 1L
      val view      = w.catalog.latest
      val (id, row) = view.tableNamed("docs").get
      TextIndexes.declared(row.properties) shouldBe Nil
      val indexes = VectorIndexes.declared(row.properties)
      indexes.size shouldBe 1
      val index = indexes.head
      index.metric shouldBe VectorMetric.Cosine
      view.schema(id).find(_._1 == index.columnId).map(_._2.name) shouldBe Some("vec")
    }
  }

  test("should refuse to rebuild a table that isn't a mirror of the source") {
    using(OltpStore.inMemory()) { s =>
      commit(s, Seq(1L -> Some(10L)))
      val w = newWarehouse("not-mine")
      MirrorSubscriber(s, w, config.withSourceId("other")).cut()
      val before = rows(w)
      val head   = w.catalog.head
      intercept[WvletLangException](MirrorSubscriber(s, w, config).rebuild()).statusCode shouldBe
        StatusCode.INVALID_ARGUMENT
      w.catalog.head shouldBe head
      rows(w) shouldBe before
      val plain = newWarehouse("plain")
      plain.create("even", schema, Map.empty, replace = false)
      intercept[WvletLangException](MirrorSubscriber(s, plain, config).rebuild())
        .statusCode shouldBe StatusCode.INVALID_ARGUMENT
      s.pinned.contains(MirrorSubscriber(s, plain, config).pinName) shouldBe false
    }
  }

  test("should never mix the histories of copies that share a mirror") {
    var refusals = 0
    var cuts     = 0
    (0 until 10).foreach { seed =>
      val rng = Random(seed)
      val w   = newWarehouse("random")
      // The log of each store ever opened, and the open stores
      val logs                         = mutable.ArrayBuffer(MemoryCommitLog())
      val stores                       = mutable.ArrayBuffer.empty[OltpStore]
      def openOn(log: MemoryCommitLog) = stores += OltpStore(OltpConfig(), log, LsmStore.inMemory())
      openOn(logs(0))
      // The commits of each store, and those that the mirror holds
      def history(i: Int) = stores(i).changes(0, stores(i).currentVersion)
      var held            = IndexedSeq.empty[TxnRecord]
      try (0 until 30).foreach { step =>
          val i  = rng.nextInt(stores.size)
          val s  = stores(i)
          val at = s"seed ${seed}, step ${step}, store ${i}"
          rng.nextInt(10) match
            case 0 if stores.size < 5 =>
              // A copy at any version, opened while the others go on
              val log = MemoryCommitLog()
              val n   = rng.nextInt(s.currentVersion.toInt + 1)
              log.append(logs(i).readFrom(1).take(n).toIndexedSeq)
              logs += log
              openOn(log)
            case 1 | 2 | 3 | 4 =>
              commit(
                s,
                Seq(rng.nextInt(8).toLong -> Option.when(rng.nextInt(4) > 0)(rng.nextLong(9)))
              )
            case 5 if rng.nextInt(4) == 0 && s.currentVersion > 0 =>
              MirrorSubscriber(s, w, config).rebuild()
              held = history(i)
              (at, rows(w)) shouldBe (at, storeRows(s, s.currentVersion))
            case _ =>
              val shared = history(i).startsWith(held)
              val before = rows(w)
              try
                MirrorSubscriber(s, w, config).cut()
                cuts += 1
                (at, shared) shouldBe (at, true)
                held = history(i)
                (at, rows(w)) shouldBe (at, storeRows(s, s.currentVersion))
              catch
                case e: WvletLangException if e.statusCode == StatusCode.UNEXPECTED_STATE =>
                  refusals += 1
                  (at, rows(w)) shouldBe (at, before)
                  // Two stores may commit the same by chance, but a store alone is never refused
                  (at, stores.size > 1) shouldBe (at, true)
          end match
        }
      finally stores.foreach(_.close())
      end try
    }
    (refusals > 5) shouldBe true
    (cuts > 25) shouldBe true
  }

end MirrorHistoryTest
