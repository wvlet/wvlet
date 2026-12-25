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
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.engine.catalog.lstore.TextIndexes
import wvlet.lang.engine.exec.*
import wvlet.lang.engine.expr.ColRef
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.vector.Field
import wvlet.lang.engine.vector.PType
import wvlet.lang.engine.vector.Schema
import wvlet.lang.lstore.index.IndexFiles
import wvlet.lang.lstore.index.TextIndexSettings
import wvlet.lang.oltp.Bytes
import wvlet.lang.oltp.OltpStore
import wvlet.uni.test.UniTest

import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import scala.util.Random

/** The text index of mirrored tables: cuts keep it, and the work after a cut builds its segments */
class MirrorTextIndexTest extends UniTest:
  import MirrorFixture.commit
  import MirrorFixture.newWarehouse

  private val schema = Schema(IndexedSeq(Field("k", PType.Int64), Field("body", PType.Str)))

  // The even keys of MirrorFixture, with their values as text
  private val docs = MirrorTable(
    "docs",
    MirrorFixture.even.prefix,
    schema,
    "k",
    pk => Bytes.readLong(pk, 0),
    (pk, v) => IndexedSeq(Bytes.readLong(pk, 0), s"w${Bytes.readLong(v, 0) % 7} all")
  )

  private val config = MirrorConfig("src", Seq(docs)).noCompactAt()

  /** A warehouse whose table `docs` has a text index, before anything mirrors it */
  private def indexed(name: String): LogWarehouse =
    val w = newWarehouse(name)
    w.create("docs", schema, Map.empty, replace = false)
    w.createTextIndex("docs", Seq("body"), TextAnalyzer.default)
    w

  /** The live files of `docs` without a segment */
  private def lacking(w: LogWarehouse): Seq[String] =
    val v        = w.catalog.latest
    val (id, r)  = v.tableNamed("docs").get
    val settings = TextIndexes.declared(r.properties).get
    v.files(id)
      .map(_._2.file.path)
      .filter(p => w.catalog.database.info(IndexFiles.pathOf(p, settings).get).isEmpty)

  // Mirrors a new store into an indexed table, and closes both
  private def mirrored(name: String, config: MirrorConfig)(
      body: (OltpStore, LogWarehouse, MirrorSubscriber) => Unit
  ): Unit =
    val store = OltpStore.inMemory()
    val w     = indexed(name)
    val sub   = MirrorSubscriber(store, w, config)
    try
      body(store, w, sub)
    finally
      sub.close()
      store.close()

  private def rowsOf(op: Operator): Seq[Seq[Any]] = op
    .drain()
    .flatMap(b => (0 until b.size).map(r => b.columns.map(_.get(r)).toSeq))

  /**
    * Checks a search through the index against the scan of the same version of the table. False
    * when no file has a segment yet, so there is nothing to search through
    */
  private def checkSearch(table: TableSource, query: String, top: Option[Long]): Boolean =
    val spec    = SearchSpec(query, IndexedSeq("body"), TextAnalyzer.default)
    val texts   = IndexedSeq(ColRef(1, PType.Str, "body"))
    val scan    = ScanOp(table, table.schema, None, None)
    val out     = Schema(table.schema.fields :+ Field("score", PType.Float64))
    val sum     = SearchStatisticsSum(spec)
    val matches = SearchMatchOp(scan, spec, texts, sum, Array(0, 1), false)
    val scanned = rowsOf(SearchScoreOp(matches, spec, sum, out, top))
    val op      = SearchIndexOp.of(scan, spec, texts, out, parallel = false, top)
    op.foreach { o =>
      (query, top, rowsOf(o.withChildren(o.children, TaskRunner.default))) shouldBe
        (query, top, scanned)
    }
    op.isDefined

  test("should build the segments of a cut's files, for every kind of cut") {
    for
      cow        <- Seq(false, true)
      background <- Seq(false, true)
    do
      val c = config
        .withCopyOnWrite(cow)
        .withBackgroundCompaction(background)
        .withMaxCatchUpVersions(2)
      mirrored("text-cuts", c) { (store, w, sub) =>
        // The first full copy
        commit(store, (0L until 20L).map(k => k -> Some(k)))
        sub.cut() shouldBe Some(1L)
        sub.awaitCompaction()
        lacking(w) shouldBe Nil
        // A cut of updates, a delete, and a new row
        commit(store, Seq(2L -> Some(21L), 4L -> None, 30L -> Some(3L)))
        sub.cut() shouldBe Some(2L)
        sub.awaitCompaction()
        lacking(w) shouldBe Nil
        // A catch-up in four commits
        (3L to 9L).foreach(v => commit(store, Seq(v * 2 -> Some(v), 40L + v * 2 -> Some(v))))
        val head = w.catalog.head
        sub.cut() shouldBe Some(9L)
        w.catalog.head shouldBe head + 4
        sub.awaitCompaction()
        lacking(w) shouldBe Nil
        // A full replace
        commit(store, Seq(6L -> Some(60L)))
        sub.reseed(10L) shouldBe true
        // The declaration is still there, and the new file has no segment yet
        lacking(w).size shouldBe 1
        commit(store, Seq(8L -> Some(80L)))
        sub.cut() shouldBe Some(11L)
        sub.awaitCompaction()
        lacking(w) shouldBe Nil
        w.buildIndex(TextIndexes, "docs").built shouldBe 0
      }
  }

  test("should build the segments of the commits that landed before a catch-up failed") {
    val s   = ArchivedStore("text-partial")
    val w   = indexed("text-partial")
    val sub = MirrorSubscriber(s.store, w, config.withMaxCatchUpVersions(2))
    try
      commit(s.store, Seq(2L -> Some(20L)))
      commit(s.store, Seq(4L -> Some(40L)))
      sub.cut() shouldBe Some(2L)
      s.store.dropPin(sub.pinName)
      (3L to 9L).foreach(v => commit(s.store, Seq(v * 2 -> Some(v))))
      s.archiveThrough(8)
      // The step to 4 and 6 land, the one to 8 fails
      s.keepArchived(_ != 7)
      intercept[WvletLangException](sub.cut()).statusCode shouldBe StatusCode.CORRUPTED_LOG_RECORD
      sub.version shouldBe Some(6L)
      sub.awaitCompaction()
      lacking(w) shouldBe Nil
    finally
      sub.close()
      s.close()
  }

  test("should build the segments of a compaction and of the cut it leaves out") {
    mirrored("text-compact", config.withCompactAt(0.0)) { (store, w, sub) =>
      commit(store, (0L until 20L).map(k => k -> Some(k)))
      sub.cut()
      commit(store, Seq(2L -> Some(21L)))
      sub.cut()
      sub.awaitCompaction()
      val v = w.catalog.latest
      v.deleteFiles(v.tableNamed("docs").get._1) shouldBe Nil
      lacking(w) shouldBe Nil
    }
  }

  test("should share one build between the cuts that land during another") {
    val store   = OltpStore.inMemory()
    val w       = indexed("text-share")
    val started = CountDownLatch(1)
    val release = CountDownLatch(1)
    val runs    = AtomicInteger(0)
    val sub     =
      new MirrorSubscriber(store, w, config):
        override private[mirror] def buildIndexes(w: LogWarehouse): Unit =
          runs.incrementAndGet()
          started.countDown()
          release.await(1, TimeUnit.MINUTES)
          super.buildIndexes(w)
    try
      commit(store, (0L until 20L).map(k => k -> Some(k)))
      sub.cut() shouldBe Some(1L)
      started.await(1, TimeUnit.MINUTES) shouldBe true
      // The build holds, and cuts still land
      (2L to 9L).foreach { v =>
        commit(store, Seq(v * 2 -> Some(v)))
        sub.cut() shouldBe Some(v)
      }
      lacking(w).size shouldBe 9
      release.countDown()
      sub.awaitCompaction()
      runs.get() shouldBe 2
      lacking(w) shouldBe Nil
    finally
      release.countDown()
      sub.close()
      store.close()
  }

  test(
    "should finish the running build before close returns, and leave the rest to the next start"
  ) {
    val store   = OltpStore.inMemory()
    val w       = indexed("text-close")
    val started = CountDownLatch(1)
    val sub     =
      new MirrorSubscriber(store, w, config):
        override private[mirror] def buildIndexes(w: LogWarehouse): Unit =
          started.countDown()
          Thread.sleep(200)
          super.buildIndexes(w)
    try
      commit(store, (0L until 20L).map(k => k -> Some(k)))
      sub.cut() shouldBe Some(1L)
      started.await(1, TimeUnit.MINUTES) shouldBe true
      sub.close()
      lacking(w) shouldBe Nil
      commit(store, Seq(2L -> Some(21L)))
      sub.cut() shouldBe Some(2L)
      lacking(w).size shouldBe 1
      val next = MirrorSubscriber(store, w, config)
      try
        // Nothing new to cut
        next.cut() shouldBe None
        next.awaitCompaction()
        lacking(w) shouldBe Nil
      finally
        next.close()
    finally
      sub.close()
      store.close()
  }

  test("should build nothing with log_text_index_build off") {
    val store = OltpStore.inMemory()
    val w     = indexed("text-off")
    val sub   =
      new MirrorSubscriber(store, w, config.withCompactAt(0.0).withBackgroundCompaction(false)):
        override private[mirror] def optimizer: OptimizerOptions = OptimizerOptions().withDisabled(
          Optimization.LogTextIndexBuild
        )
    try
      commit(store, (0L until 20L).map(k => k -> Some(k)))
      sub.cut() shouldBe Some(1L)
      commit(store, Seq(2L -> Some(21L)))
      sub.cut() shouldBe Some(2L)
      val v = w.catalog.latest
      lacking(w).size shouldBe v.files(v.tableNamed("docs").get._1).size
    finally
      sub.close()
      store.close()
  }

  test("should keep cutting when builds fail") {
    val store    = OltpStore.inMemory()
    val w        = newWarehouse("text-fail")
    val settings = TextIndexSettings.of(Seq(1), TextAnalyzer.default)
    w.create(
      "docs",
      schema,
      Map(TextIndexes.property -> TextIndexes.encode(settings)),
      replace = false
    )
    // A file where the folder of the segments would be
    w.catalog.database.put(IndexFiles.Folder.stripSuffix("/"), Array[Byte](1))
    val sub = MirrorSubscriber(store, w, config)
    try
      (1L to 3L).foreach { v =>
        commit(store, Seq(v * 2 -> Some(v)))
        sub.cut() shouldBe Some(v)
        sub.awaitCompaction()
      }
      rowsOf(ScanOp(w.table("docs"), schema, None, None)).size shouldBe 3
      intercept[Exception](w.buildNewIndex(TextIndexes, "docs"))
    finally
      sub.close()
      store.close()
  }

  test("should start no thread without an index and compactions") {
    val store = OltpStore.inMemory()
    val w     = newWarehouse("text-none")
    val sub   = MirrorSubscriber(store, w, config)
    try
      commit(store, (0L until 20L).map(k => k -> Some(k)))
      sub.cut() shouldBe Some(1L)
      sub.isBackgroundStarted shouldBe false
    finally
      sub.close()
      store.close()
  }

  // The `oltp_mirror` rule of the commit log: a mirrored table's properties are its subscriber's
  test("should refuse to declare or drop an index on a mirrored table") {
    mirrored("text-declare", config) { (store, w, sub) =>
      commit(store, (0L until 20L).map(k => k -> Some(k)))
      sub.cut() shouldBe Some(1L)
      val e = intercept[WvletLangException](
        w.createTextIndex("docs", Seq("body"), TextAnalyzer.all.last)
      )
      e.statusCode shouldBe StatusCode.COMMIT_CONFLICT
      e.getMessage shouldContain "only its subscriber writes it"
      intercept[WvletLangException](w.dropIndex(TextIndexes, "docs")).statusCode shouldBe
        StatusCode.COMMIT_CONFLICT
      // Building the declared one is no commit
      w.buildIndex(TextIndexes, "docs", rebuild = true).built shouldBe 1
    }
  }

  test("should search as the scan does while cuts, builds, and compactions overlap") {
    Seq(false, true).foreach { cow =>
      val random  = Random(7)
      var indexed = 0
      mirrored("text-race", config.withCopyOnWrite(cow).withCompactAt(0.1)) { (store, w, sub) =>
        commit(store, (0L until 200L).map(k => k -> Some(k)))
        sub.cut() shouldBe Some(1L)
        (2L to 40L).foreach { v =>
          commit(
            store,
            Seq.fill(6)(
              random.nextInt(200).toLong ->
                Option.when(random.nextInt(4) > 0)(random.nextInt(1000).toLong)
            )
          )
          sub.cut() shouldBe Some(v)
          w.refresh()
          val table = w.table("docs")
          indexed +=
            Seq(
              checkSearch(table, s"w${random.nextInt(7)}", None),
              checkSearch(table, s"w${random.nextInt(7)} OR all", Some(5L))
            ).count(identity)
        }
        sub.awaitCompaction()
        lacking(w) shouldBe Nil
        w.checkNow().issues shouldBe Nil
        w.refresh()
        checkSearch(w.table("docs"), "all", Some(10L)) shouldBe true
        // Most of the searches in between had some segments to use
        (indexed > 0) shouldBe true
      }
    }
  }

end MirrorTextIndexTest
