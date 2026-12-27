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
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.catalog.lstore.CatalogCodec
import wvlet.lang.engine.catalog.lstore.CatalogOp
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.engine.catalog.lstore.TableIndex
import wvlet.lang.engine.catalog.lstore.TextIndexes
import wvlet.lang.engine.catalog.lstore.VectorIndexes
import wvlet.lang.engine.exec.*
import wvlet.lang.engine.expr.ColRef
import wvlet.lang.engine.vector.Field
import wvlet.lang.engine.vector.FlatDoubleList
import wvlet.lang.engine.vector.PType
import wvlet.lang.engine.vector.Schema
import wvlet.lang.lstore.index.IndexFiles
import wvlet.lang.lstore.index.VectorIndexSettings
import wvlet.lang.lstore.index.VectorMetric
import wvlet.lang.model.plan.NearestMetric
import wvlet.lang.oltp.Bytes
import wvlet.lang.oltp.OltpStore
import wvlet.uni.test.UniTest

import scala.util.Random

/** The vector index that a mirror's configuration declares, alone and next to a text index */
class MirrorVectorIndexTest extends UniTest:
  import MirrorFixture.commit
  import MirrorFixture.newWarehouse

  private val dimension = 4
  private val vectors   = PType.ListT(PType.Float64)
  private val schema    = Schema(
    IndexedSeq(
      Field("k", PType.Int64),
      Field("body", PType.Str),
      Field("vec", vectors),
      Field("other", vectors)
    )
  )

  private def vectorOf(seed: Long): IndexedSeq[Double] =
    val random = Random(seed)
    IndexedSeq.fill(dimension)(random.nextGaussian())

  // The even keys of MirrorFixture, with their values as a text and vectors
  private val docs = MirrorTable(
    "docs",
    MirrorFixture.even.prefix,
    schema,
    "k",
    pk => Bytes.readLong(pk, 0),
    (pk, v) =>
      val value = Bytes.readLong(v, 0)
      IndexedSeq(Bytes.readLong(pk, 0), s"w${value % 7} all", vectorOf(value), vectorOf(-1 - value))
  )

  private val config    = MirrorConfig("src", Seq(docs)).noCompactAt()
  private val vecIndex  = MirrorVectorIndex("vec")
  private val bodyIndex = MirrorTextIndex(Seq("body"))

  private def withIndex(i: MirrorVectorIndex*): MirrorConfig = config.withTables(
    Seq(docs.withVectorIndexes(i))
  )

  private def propertiesOf(w: LogWarehouse): Map[String, String] =
    w.catalog.latest.tableNamed("docs").get._2.properties

  private def declared(w: LogWarehouse): Seq[VectorIndexSettings] = VectorIndexes.declared(
    propertiesOf(w)
  )

  // The name and the metric of each indexed column
  private def indexed(w: LogWarehouse): Seq[(String, VectorMetric)] =
    val v       = w.catalog.latest
    val columns = v.schema(v.tableId("docs").get).toMap
    declared(w).map(s => columns(s.columnId).name -> s.metric)

  /** The live files of `docs` without a segment of its index of `kind` */
  private def lacking(w: LogWarehouse, kind: TableIndex = VectorIndexes): Seq[String] =
    val v        = w.catalog.latest
    val (id, r)  = v.tableNamed("docs").get
    val settings = kind.declared(r.properties)
    settings.nonEmpty shouldBe true
    v.files(id)
      .map(_._2.file.path)
      .flatMap(p => settings.map(IndexFiles.pathOf(p, _).get))
      .filter(w.catalog.database.info(_).isEmpty)

  /** How many operations of the commits after `from` write the property of the index of `kind` */
  private def declarationsSince(
      w: LogWarehouse,
      from: Long,
      kind: TableIndex = VectorIndexes
  ): Int = w
    .catalog
    .batches(from + 1, w.catalog.head)
    .flatMap(_._2.transactions)
    .flatMap(_.operations.map(CatalogCodec.decode))
    .count {
      case CatalogOp.SetProperties(_, props) =>
        props.contains(kind.property)
      case _ =>
        false
    }

  // Runs one subscriber after another over a store and a warehouse without the table
  private def withStore(name: String)(body: (OltpStore, LogWarehouse) => Unit): Unit =
    val store = OltpStore.inMemory()
    try body(store, newWarehouse(name))
    finally store.close()

  private def subscribed[A](store: OltpStore, w: LogWarehouse, c: MirrorConfig)(
      body: MirrorSubscriber => A
  ): A =
    val sub = MirrorSubscriber(store, w, c)
    try
      val r = body(sub)
      sub.awaitCompaction()
      r
    finally
      sub.close()

  private def rowsOf(op: Operator): Seq[Seq[Any]] = op
    .drain()
    .flatMap(b => (0 until b.size).map(r => b.columns.map(_.get(r)).toSeq))

  /**
    * Checks that a search through the index that visits every cluster returns the rows of the exact
    * scan. False when no file has a segment yet
    */
  private def checkNearest(
      table: TableSource,
      seed: Long,
      k: Int,
      column: String = "vec",
      metric: VectorMetric = VectorMetric.Cosine
  ): Boolean =
    val scan     = ScanOp(table, table.schema, None, None)
    val vector   = table.schema.names.indexOf(column)
    val columns  = Array(0, 1)
    val distance = Field("distance", PType.Float64)
    val spec     = NearestSpec(
      FlatDoubleList(vectorOf(seed).toArray, 0, dimension),
      NearestMetric.of(metric.name).get,
      k
    )
    def exact(source: TableSource): NearestOp = NearestOp(
      scan.withSource(source),
      spec,
      ColRef(vector, vectors, column),
      columns,
      false,
      distance
    )
    def first(op: Operator): Seq[Seq[Any]] =
      val last = ColRef(op.schema.size - 1, PType.Float64, "distance")
      rowsOf(SortOp(op, Seq(SortKey(last, ascending = true, nullsFirst = false)), Some(k)))
    val op =
      NearestIndexOp.of(scan, None, vector, columns, spec, distance, Some(NearestEffort.All))(exact)
    op.foreach { o =>
      val found = first(o.withChildren(o.children, TaskRunner.default))
      found.isEmpty shouldBe false
      (seed, k, found) shouldBe (seed, k, first(exact(table)))
    }
    op.isDefined

  end checkNearest

  test("should declare the configured index with the first copy") {
    withStore("vector-first") { (store, w) =>
      commit(store, (0L until 60L).map(k => k -> Some(k)))
      subscribed(store, w, withIndex(vecIndex)) { sub =>
        sub.cut() shouldBe Some(1L)
        w.catalog.head shouldBe 1L
        sub.awaitCompaction()
        indexed(w) shouldBe Seq("vec" -> VectorMetric.Cosine)
        lacking(w) shouldBe Nil
        w.refresh()
        checkNearest(w.table("docs"), 100, 5) shouldBe true
        // An unchanged setting is not written again
        val from = w.catalog.head
        commit(store, Seq(2L -> Some(21L)))
        sub.cut() shouldBe Some(2L)
        commit(store, Nil)
        sub.cut() shouldBe Some(3L)
        commit(store, Seq(4L -> None))
        sub.reseed(4L) shouldBe true
        declarationsSince(w, 0) shouldBe 1
        declarationsSince(w, from) shouldBe 0
      }
    }
  }

  test("should declare the configured index on a table already mirrored, with its next cut") {
    for
      cow        <- Seq(false, true)
      background <- Seq(false, true)
    do
      withStore("vector-later") { (store, w) =>
        val base = config
          .withCopyOnWrite(cow)
          .withBackgroundCompaction(background)
          .withMaxCatchUpVersions(2)
        subscribed(store, w, base) { sub =>
          (1L to 4L).foreach { v =>
            commit(store, (0L until 10L).map(k => (v * 20 + k * 2) -> Some(k)))
            sub.cut() shouldBe Some(v)
          }
        }
        declared(w) shouldBe Nil
        subscribed(store, w, base.withTables(Seq(docs.withVectorIndexes(Seq(vecIndex))))) { sub =>
          // Nothing new to copy: the setting waits
          sub.cut() shouldBe None
          declared(w) shouldBe Nil
          intercept[WvletLangException](w.buildIndex(VectorIndexes, "docs"))
            .getMessage shouldContain "with the next changes the mirror copies"
          // A catch-up in three commits, whose first one declares it
          (5L to 10L).foreach(v => commit(store, Seq(v * 20 -> Some(v), 22L -> Some(v))))
          val head = w.catalog.head
          sub.cut() shouldBe Some(10L)
          w.catalog.head shouldBe head + 3
          declarationsSince(w, head) shouldBe 1
          sub.awaitCompaction()
          // The files from before the declaration have segments too
          lacking(w) shouldBe Nil
          w.refresh()
          checkNearest(w.table("docs"), 100, 7) shouldBe true
        }
      }
  }

  test("should declare the configured index with a cut that changes other rows only") {
    withStore("vector-other") { (store, w) =>
      commit(store, Seq(2L -> Some(2L)))
      subscribed(store, w, config)(_.cut()) shouldBe Some(1L)
      commit(store, Nil)
      subscribed(store, w, withIndex(vecIndex))(_.cut()) shouldBe Some(2L)
      lacking(w) shouldBe Nil
    }
  }

  test("should declare the configured index with a full replace of the table") {
    withStore("vector-replace") { (store, w) =>
      commit(store, Seq(2L -> Some(2L)))
      subscribed(store, w, config)(_.cut()) shouldBe Some(1L)
      commit(store, Seq(4L -> Some(4L)))
      subscribed(store, w, withIndex(vecIndex))(_.reseed(2L)) shouldBe true
      declared(w).size shouldBe 1
    }
  }

  test("should change, keep, and remove an index as configured") {
    withStore("vector-change") { (store, w) =>
      var v                                                                    = 0L
      def cut(c: MirrorConfig, expected: Option[(String, VectorMetric)]): Unit =
        v += 1
        commit(store, Seq(v * 2 -> Some(v)))
        subscribed(store, w, c)(_.cut()) shouldBe Some(v)
        indexed(w) shouldBe expected.toSeq
        expected.foreach { (column, metric) =>
          lacking(w) shouldBe Nil
          w.refresh()
          checkNearest(w.table("docs"), v, 3, column, metric) shouldBe true
        }
      cut(withIndex(vecIndex), Some("vec" -> VectorMetric.Cosine))
      // Another metric, then another column
      val euclidean = vecIndex.withMetric(VectorMetric.Euclidean)
      cut(withIndex(euclidean), Some("vec" -> VectorMetric.Euclidean))
      val other = Some("other" -> VectorMetric.Euclidean)
      cut(withIndex(euclidean.withColumn("other")), other)
      // Without the setting, the index stays
      cut(config, other)
      val from = w.catalog.head
      cut(withIndex(), None)
      cut(withIndex(), None)
      declarationsSince(w, from) shouldBe 1
      // And back
      cut(withIndex(vecIndex), Some("vec" -> VectorMetric.Cosine))
    }
  }

  test("should declare several indexes, and drop those that the setting no longer names") {
    withStore("vector-several") { (store, w) =>
      val all = Seq(
        vecIndex,
        vecIndex.withMetric(VectorMetric.Euclidean),
        MirrorVectorIndex("other")
      )
      var v                                                        = 0L
      def cut(c: MirrorConfig, expected: MirrorVectorIndex*): Unit =
        v += 1
        commit(store, Seq(v * 2 -> Some(v)))
        subscribed(store, w, c)(_.cut()) shouldBe Some(v)
        indexed(w) shouldBe expected.map(i => i.column -> i.metric)
        lacking(w) shouldBe Nil
        w.refresh()
        expected.foreach(i => checkNearest(w.table("docs"), v, 3, i.column, i.metric) shouldBe true)
      cut(withIndex(all*), all*)
      val from = w.catalog.head
      // Without a setting, in another order, and with one of them twice, nothing changes
      cut(config, all*)
      cut(withIndex(all.reverse*), all*)
      cut(withIndex(all :+ all.head*), all*)
      declarationsSince(w, from) shouldBe 0
      cut(withIndex(all.tail*), all.tail*)
      declarationsSince(w, from) shouldBe 1
      // A rebuild keeps those of the old table
      subscribed(store, w, config)(_.rebuild())
      indexed(w) shouldBe all.tail.map(i => i.column -> i.metric)
      cut(withIndex(all.last), all.last)
    }
  }

  test("should keep an index declared before the first copy without a setting") {
    withStore("vector-before") { (store, w) =>
      w.create("docs", schema, Map.empty, replace = false)
      w.createVectorIndex("docs", "vec", VectorMetric.InnerProduct)
      commit(store, (0L until 20L).map(k => k -> Some(k)))
      subscribed(store, w, config)(_.cut()) shouldBe Some(1L)
      indexed(w) shouldBe Seq("vec" -> VectorMetric.InnerProduct)
      lacking(w) shouldBe Nil
    }
  }

  test("should declare, change, and remove a text and a vector index in one cut") {
    withStore("vector-text") { (store, w) =>
      val both                      = docs.withTextIndex(bodyIndex).withVectorIndexes(Seq(vecIndex))
      var v                         = 0L
      def cut(t: MirrorTable): Unit =
        v += 1
        commit(store, Seq(v * 2 -> Some(v)))
        val from = w.catalog.head
        subscribed(store, w, config.withTables(Seq(t)))(_.cut()) shouldBe Some(v)
        w.catalog.head shouldBe from + 1
      def text = TextIndexes.declared(propertiesOf(w)).map(_.analyzer)
      cut(docs)
      cut(both)
      text shouldBe Seq(TextAnalyzer.default)
      indexed(w) shouldBe Seq("vec" -> VectorMetric.Cosine)
      lacking(w) shouldBe Nil
      lacking(w, TextIndexes) shouldBe Nil
      w.refresh()
      checkNearest(w.table("docs"), 100, 2) shouldBe true
      // An unchanged pair is not written again
      val from = w.catalog.head
      cut(both)
      declarationsSince(w, from) shouldBe 0
      declarationsSince(w, from, TextIndexes) shouldBe 0
      // Both change, and then only the vector index goes
      val porter = TextAnalyzer.of("words+porter")
      cut(
        both
          .withTextIndex(bodyIndex.withTokenizer(porter))
          .withVectorIndexes(Seq(vecIndex.withMetric(VectorMetric.Euclidean)))
      )
      text shouldBe Seq(porter)
      indexed(w) shouldBe Seq("vec" -> VectorMetric.Euclidean)
      lacking(w) shouldBe Nil
      lacking(w, TextIndexes) shouldBe Nil
      cut(docs.withVectorIndexes(MirrorVectorIndex.none))
      text shouldBe Seq(porter)
      declared(w) shouldBe Nil
      // And one is removed in the cut that declares the other
      cut(docs.withTextIndex(MirrorTextIndex.none).withVectorIndexes(Seq(vecIndex)))
      text shouldBe Nil
      indexed(w) shouldBe Seq("vec" -> VectorMetric.Cosine)
    }
  }

  test("should prefer the setting to the old table's index in a rebuild") {
    val porter = TextAnalyzer.of("words+porter")
    val before = docs.withTextIndex(bodyIndex).withVectorIndexes(Seq(vecIndex))
    // The table's new configuration, and the indexes it has after the rebuild
    val cases = Seq(
      (docs, Some(TextAnalyzer.default), Some("vec" -> VectorMetric.Cosine)),
      (
        docs.withVectorIndexes(Seq(MirrorVectorIndex("other", VectorMetric.Euclidean))),
        Some(TextAnalyzer.default),
        Some("other" -> VectorMetric.Euclidean)
      ),
      (docs.withVectorIndexes(MirrorVectorIndex.none), Some(TextAnalyzer.default), None),
      (
        docs
          .withTextIndex(bodyIndex.withTokenizer(porter))
          .withVectorIndexes(Seq(vecIndex.withMetric(VectorMetric.InnerProduct))),
        Some(porter),
        Some("vec" -> VectorMetric.InnerProduct)
      )
    )
    cases.foreach { (after, text, vector) =>
      val w = newWarehouse("vector-rebuild")
      Seq(before -> 20L, after -> 40L)
        .zipWithIndex
        .foreach { case ((t, value), i) =>
          // The second store has another history than the mirror
          val store = OltpStore.inMemory()
          try
            commit(store, (1L to 10L).map(k => k * 2 -> Some(value + k)))
            subscribed(store, w, config.withTables(Seq(t))) { sub =>
              if i == 0 then
                sub.cut() shouldBe Some(1L)
              else
                sub.mismatch.isDefined shouldBe true
                sub.rebuild() shouldBe 1L
            }
          finally
            store.close()
        }
      TextIndexes.declared(propertiesOf(w)).map(_.analyzer) shouldBe text.toSeq
      indexed(w) shouldBe vector.toSeq
      lacking(w, TextIndexes) shouldBe Nil
      vector.foreach { (column, metric) =>
        lacking(w) shouldBe Nil
        w.refresh()
        checkNearest(w.table("docs"), 100, 5, column, metric) shouldBe true
      }
    }
  }

  test("should refuse to declare or drop an index on a mirrored table") {
    withStore("vector-declare") { (store, w) =>
      commit(store, (0L until 20L).map(k => k -> Some(k)))
      def refused(body: => Any): Unit =
        val head = w.catalog.head
        val e    = intercept[WvletLangException](body)
        e.statusCode shouldBe StatusCode.COMMIT_CONFLICT
        e.getMessage shouldContain "set its vector index in the mirror's configuration"
        w.catalog.head shouldBe head
      subscribed(store, w, config)(_.cut()) shouldBe Some(1L)
      refused(w.createVectorIndex("docs", "vec", VectorMetric.Cosine))
      commit(store, Seq(2L -> Some(21L)))
      subscribed(store, w, withIndex(vecIndex))(_.cut()) shouldBe Some(2L)
      refused(w.createVectorIndex("docs", "vec", VectorMetric.Euclidean))
      refused(w.dropIndex(VectorIndexes, "docs"))
      // The commit rule itself refuses it, whoever sets the property
      intercept[WvletLangException](w.setProperties("docs", Map(VectorIndexes.property -> "")))
        .getMessage shouldContain "only its subscriber writes it"
      // Building the declared one is no commit
      (w.buildIndex(VectorIndexes, "docs", rebuild = true).built > 0) shouldBe true
    }
  }

  test("should refuse an index of an unknown column and of one without vectors before a commit") {
    val unknown = intercept[WvletLangException](
      docs.withVectorIndexes(Seq(MirrorVectorIndex("title")))
    )
    unknown.statusCode shouldBe StatusCode.COLUMN_NOT_FOUND
    unknown.getMessage shouldContain "Vector index column title"
    unknown.getMessage shouldContain "docs"
    Seq("k", "body").foreach { c =>
      val e = intercept[WvletLangException](docs.withVectorIndexes(Seq(MirrorVectorIndex(c))))
      e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
      e.getMessage shouldContain s"${c} of mirrored table docs"
    }
    val texts = docs.withSchema(
      Schema(schema.fields.init :+ Field("other", PType.ListT(PType.Str)))
    )
    intercept[WvletLangException](texts.withVectorIndexes(Seq(MirrorVectorIndex("other"))))
      .statusCode shouldBe StatusCode.INVALID_ARGUMENT
    // The table in L-Store may have other columns than the configuration says
    withStore("vector-columns") { (store, w) =>
      commit(store, Seq(2L -> Some(2L)))
      subscribed(store, w, config)(_.cut()) shouldBe Some(1L)
      commit(store, Nil)
      val head                                                   = w.catalog.head
      def refused(s: Schema, column: String): WvletLangException =
        val t = docs.withSchema(s).withVectorIndexes(Seq(MirrorVectorIndex(column)))
        intercept[WvletLangException](subscribed(store, w, config.withTables(Seq(t)))(_.cut()))
      val missing = refused(Schema(schema.fields :+ Field("title", vectors)), "title")
      missing.statusCode shouldBe StatusCode.COLUMN_NOT_FOUND
      missing.getMessage shouldContain "Table docs has no column title"
      val text = refused(Schema(schema.fields.updated(1, Field("body", vectors))), "body")
      text.statusCode shouldBe StatusCode.INVALID_ARGUMENT
      text.getMessage shouldContain "A vector index needs a column of lists of numbers"
      w.catalog.head shouldBe head
    }
  }

  test("should search as the scan does while cuts, builds, and compactions overlap") {
    Seq(false, true).foreach { cow =>
      val random   = Random(7)
      var searches = 0
      withStore("vector-race") { (store, w) =>
        val c = withIndex(vecIndex).withCopyOnWrite(cow).withCompactAt(0.1)
        subscribed(store, w, c) { sub =>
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
            if checkNearest(w.table("docs"), random.nextInt(1000), 1 + random.nextInt(8)) then
              searches += 1
          }
          sub.awaitCompaction()
          lacking(w) shouldBe Nil
          w.checkNow().issues shouldBe Nil
          w.refresh()
          checkNearest(w.table("docs"), 100, 10) shouldBe true
          // Most of the searches in between had some segments to use
          (searches > 0) shouldBe true
        }
      }
    }
  }

end MirrorVectorIndexTest
