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
package wvlet.lang.engine.catalog.lstore

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.api.search.PostingsCursor
import wvlet.lang.api.search.TextAnalyzer
import wvlet.lang.engine.TableWriter
import wvlet.lang.engine.TableWriter.AlterOp
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.catalog.ParquetSource
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.TableAlteration
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.exec.*
import wvlet.lang.engine.expr.ColRef
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.vector.*
import wvlet.lang.lstore.LogStorage
import wvlet.lang.lstore.index.IndexFiles
import wvlet.lang.lstore.index.TextIndexSettings
import wvlet.lang.lstore.index.TextSegment
import wvlet.uni.test.UniTest

import scala.util.Random

/**
  * The files of text indexes over the life of a table: each one always holds the words of its data
  * file, is there as long as the file is, and goes after it
  */
class TextIndexesTest extends UniTest:
  import TableIndexHistory.*

  private val schema = Schema(
    IndexedSeq(Field("id", PType.Int64), Field("title", PType.Str), Field("body", PType.Str))
  )

  // The words of each column of a data file by its column id, read without L-Store. The texts are
  // lower-case words with spaces between them
  private def wordsOf(w: LogWarehouse, path: String): Map[Int, IndexedSeq[IndexedSeq[String]]] =
    val source  = ParquetSource("f", s"${w.root}/${path}")
    val columns =
      source.parquetSchema.fields.zipWithIndex.map((f, i) => f.fieldId.get - 1 -> i).toMap
    val batches = source.scan(ScanSpec()).toIndexedSeq
    columns
      .filter((_, i) => source.schema(i).ptype == PType.Str)
      .map { (id, i) =>
        id ->
          batches.flatMap(b =>
            (0 until b.size).map(r =>
              Option(b.column(i).get(r)).fold(IndexedSeq.empty[String])(
                _.toString.split(' ').filter(_.nonEmpty).toIndexedSeq
              )
            )
          )
      }

  /** Checks every index file against its data file, and returns the data files that have one */
  private def checkFiles(w: LogWarehouse, at: String): Set[String] =
    val storage = w.catalog.database
    indexFiles(w)
      .flatMap { path =>
        val (data, suffix) = IndexFiles.parse(path).get
        // The data file of an index may have expired; the next garbage collection deletes both
        Option.when(storage.info(data).isDefined) {
          val segment = TextSegment.read(storage, path).get
          segment.settings.suffix shouldBe suffix
          val words = wordsOf(w, data)
          segment
            .settings
            .columnIds
            .zipWithIndex
            .foreach { (id, field) =>
              val expected = words.getOrElse(
                id,
                IndexedSeq.fill(segment.rowCount.toInt)(IndexedSeq.empty)
              )
              (at, segment.rowCount) shouldBe (at, expected.size.toLong)
              segment
                .chunks
                .foreach { chunk =>
                  val rows   = expected.drop(chunk.firstRow.toInt).take(chunk.rowCount)
                  val source = chunk.source(IndexedSeq(field))
                  (at, rows.indices.map(source.length(0, _))) shouldBe (at, rows.map(_.size))
                  (rows.flatten.distinct :+ "missing").foreach { word =>
                    val cursor = source.postings(0, word, false)
                    val found  =
                      Iterator
                        .iterate(cursor.advance(0))(r => cursor.advance(r + 1))
                        .takeWhile(_ != PostingsCursor.End)
                        .map(r => r -> (0 until cursor.frequency).map(cursor.position))
                        .toSeq
                    val wanted = rows
                      .indices
                      .map(r => r -> rows(r).indices.filter(rows(r)(_) == word))
                      .filter(_._2.nonEmpty)
                    (at, word, found) shouldBe (at, word, wanted)
                  }
                }
            }
          data
        }
      }
      .toSet

  end checkFiles

  private val words = IndexedSeq.tabulate(30)(i => s"w${i}")

  private def rowsOf(op: Operator): Seq[Seq[Any]] = op
    .drain()
    .flatMap(b => (0 until b.size).map(r => b.columns.map(_.get(r)).toSeq))

  /**
    * The rows of a search through the index, checked to equal those of the scan. None without a
    * segment
    */
  private def search(
      table: TableSource,
      columns: Seq[String],
      query: String,
      analyzer: TextAnalyzer,
      top: Option[Long] = None
  ): Option[Seq[Seq[Any]]] =
    val scan   = ScanOp(table, table.schema, None, None)
    val spec   = SearchSpec(query, columns.toIndexedSeq, analyzer)
    val texts  = columns.map(c => ColRef(table.schema.names.indexOf(c), PType.Str, c)).toIndexedSeq
    val schema = Schema(table.schema.fields :+ Field("score", PType.Float64))
    SearchIndexOp
      .of(scan, spec, texts, schema, parallel = false, top)
      .map { op =>
        val sum     = SearchStatisticsSum(spec)
        val matches = SearchMatchOp(
          scan,
          spec,
          texts,
          sum,
          table.schema.fields.indices.toArray,
          false
        )
        val expected = rowsOf(SearchScoreOp(matches, spec, sum, schema, top))
        val found    = rowsOf(op.withChildren(op.children, TaskRunner.default))
        (query, top, found) shouldBe (query, top, expected)
        found
      }

  private class TextHistory(seed: Int) extends TableIndexHistory(TextIndexes, schema, seed):
    protected def isIndexable(f: Field): Boolean   = f.ptype == PType.Str
    protected def addedColumn(name: String): Field = Field(name, PType.Str)

    protected def value(f: Field): Any =
      if random.nextInt(6) == 0 then
        null
      else
        Seq.fill(random.nextInt(6))(words(random.nextInt(words.size))).mkString(" ")

    protected def create(table: String, columns: Seq[String]): Unit = w.createTextIndex(
      table,
      random.shuffle(columns).take(1 + random.nextInt(columns.size)),
      // The words of the texts are their own stems
      TextAnalyzer.all(random.nextInt(2))
    )

    private def query(): String =
      def word() = words(random.nextInt(words.size))
      random.nextInt(8) match
        case 0 | 1 =>
          word()
        case 2 =>
          s"${word()} ${word()}"
        case 3 =>
          s"${word()} OR ${word()} OR ${word()}"
        case 4 =>
          s"\"${word()} ${word()}\""
        case 5 =>
          s"${word()} NOT ${word()}"
        case 6 =>
          "w1*"
        case _ =>
          s"\"${word()} w*\" OR (${word()} ${word()})"

    /** Searches a table at the latest or an older version, and returns how many used the index */
    def searches(): Int =
      val table = tables.toSeq.sorted.apply(random.nextInt(tables.size))
      val v     = w.catalog.latest
      val id    = v.tableId(table).get
      TextIndexes
        .of(v.table(id).get.properties, v.schema(id))
        .map { settings =>
          val columns = v
            .schema(id)
            .collect {
              case (c, column) if settings.columnIds.contains(c) =>
                column.name
            }
          if random.nextBoolean() then
            OpenedSegments.clear()
          (0 until 4).count { _ =>
            val top = Option.when(random.nextBoolean())(1L + random.nextInt(6))
            search(
              w.table(table),
              random.shuffle(columns).take(1 + random.nextInt(columns.size)),
              query(),
              settings.analyzer,
              top
            ).isDefined
          }
        }
        .sum

  end TextHistory

  test("should keep every index file right over random histories") {
    val searched = java.util.concurrent.atomic.AtomicInteger()
    val seeds    = TableIndexHistory.seeds
    val built    =
      TableIndexHistory.replay(seeds)(TextHistory(_)) { (h, at) =>
        val files = checkFiles(h.w, at)
        searched.addAndGet(h.searches())
        files
      }
    (built > 50 * seeds.size) shouldBe true
    (searched.get > 20 * seeds.size) shouldBe true
  }

  private def indexed(): LogWarehouse =
    val w = newWarehouse()
    w.replace("t", schema, batch(schema, Seq(Seq(1L, "a b", "c"), Seq(2L, null, "a"))))
    w.refresh()
    w.createTextIndex("t", Seq("title", "BODY"), TextAnalyzer.default)
    w.refresh()
    w

  test("should declare an index by column id, and build it once per file") {
    val w = indexed()
    indexFiles(w).size shouldBe 1
    w.alter("t", Seq(TableAlteration.RenameColumn("title", "name")), () => Nil, false)
    w.refresh()
    val again = w.buildIndex(TextIndexes, "t")
    (again.indexes.flatMap(_.columns), again.files, again.built) shouldBe
      (Seq("name", "body"), 1, 0)
    w.append("t", w.table("t").schema, batch(schema, Seq(Seq(3L, "d", "e"))))
    w.buildNewIndex(TextIndexes, "t") shouldBe 1
    w.buildNewIndex(TextIndexes, "t") shouldBe 0
    w.dropIndex(TextIndexes, "t") shouldBe true
    w.dropIndex(TextIndexes, "t") shouldBe false
    w.buildNewIndex(TextIndexes, "t") shouldBe 0
    val e = intercept[WvletLangException](w.buildIndex(TextIndexes, "t"))
    e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    e.getMessage shouldContain "create_text_index"
  }

  test("should build after a write only with log_text_index_build") {
    val w                     = indexed()
    def write(e: WvletEngine) =
      w.append("t", schema, batch(schema, Seq(Seq(3L, "d", "e"))))
      w.refresh()
      e.catalog.register(w.table("t"))
      TableWriter(e, Some(w)).alterTable("t", Seq(AlterOp.SetDefault("id", 0L, PType.Int64)))
      indexFiles(w).size
    write(
      WvletEngine().withOptimizer(OptimizerOptions().withDisabled(Optimization.LogTextIndexBuild))
    ) shouldBe 1
    write(WvletEngine()) shouldBe 3
  }

  test("should build every file of a rewrite that makes more than a lookup asks for") {
    val w = indexed()
    val n = 2 * LogWarehouse.IndexLookback + 10
    for k <- 1 to 2 * n do
      w.append("t", schema, batch(schema, Seq(Seq(k.toLong, "d", "e"))))
    val bytes = w.catalog.latest.files(w.catalog.latest.tableId("t").get).map(_._2.file.bytes).max
    val r     = w.rewriteFiles("t", RewriteOptions().withTargetBytes(2 * bytes + bytes / 2))
    (r.filesAfter >= n) shouldBe true
    w.buildIndex(TextIndexes, "t").built shouldBe 0
  }

  test("should build after a rewrite only with log_text_index_build") {
    val w = indexed()
    w.append("t", schema, batch(schema, Seq(Seq(3L, "d", "e"))))
    val off = OptimizerOptions().withDisabled(Optimization.LogTextIndexBuild)
    w.rewriteFiles("t", optimizer = off).filesAfter shouldBe 1
    w.buildIndex(TextIndexes, "t").built shouldBe 1
    w.append("t", schema, batch(schema, Seq(Seq(4L, "d", "e"))))
    w.rewriteAllFiles(optimizer = off).tables.map(_.filesAfter) shouldBe Seq(1)
    w.buildIndex(TextIndexes, "t").built shouldBe 1
  }

  test("should keep a rewrite whose index build fails") {
    val w        = newWarehouse()
    val settings = TextIndexSettings.of(Seq(1), TextAnalyzer.default)
    w.replace("t", schema, batch(schema, Seq(Seq(1L, "a", "b"))))
    w.append("t", schema, batch(schema, Seq(Seq(2L, "c", "d"))))
    w.refresh()
    w.alter(
      "t",
      Seq(TableAlteration.SetProperty(TextIndexes.property, TextIndexes.encode(settings))),
      () => Nil,
      rewriteFiles = false
    )
    // A file where the folder of the segments would be
    w.catalog.database.put(IndexFiles.Folder.stripSuffix("/"), Array[Byte](1))
    val r = w.rewriteFiles("t")
    (r.version.isDefined, r.filesAfter) shouldBe (true, 1)
    intercept[Exception](w.buildNewIndex(TextIndexes, "t"))
  }

  test("should refuse columns that aren't text or don't exist") {
    val w = indexed()
    intercept[WvletLangException](w.createTextIndex("t", Seq("id"), TextAnalyzer.default))
      .statusCode shouldBe StatusCode.INVALID_ARGUMENT
    intercept[WvletLangException](w.createTextIndex("t", Seq("nope"), TextAnalyzer.default))
      .statusCode shouldBe StatusCode.COLUMN_NOT_FOUND
  }

  test("should delete the files of an old declaration after the grace period") {
    val w   = indexed()
    val old = indexFiles(w).toSet
    w.createTextIndex("t", Seq("body"), TextAnalyzer.default)
    w.catalog.removeOrphans()
    (old -- indexFiles(w)) shouldBe Set.empty
    // An index of another kind, which a newer build wrote
    val other = s"${old.head.substring(0, old.head.lastIndexOf('.'))}.vector-1"
    w.catalog.database.put(other, Array[Byte](1))
    val later = System.currentTimeMillis() + 2 * LogStorage.GraceMillis
    w.catalog.removeOrphans(now = later)
    indexFiles(w).toSet.intersect(old) shouldBe Set.empty
    indexFiles(w).size shouldBe 2
    w.checkNow().issues shouldBe Nil
    // Every kind goes with its data file
    val storage = w.catalog.database
    val late    = indexFiles(w).map(p => p -> storage.read(p).get)
    w.drop("t")
    w.catalog.expire(Some(RetentionPolicy(0, 1, 0)), later)
    indexFiles(w) shouldBe Nil
    // A build that was suspended writes after that, and the next pass deletes what it wrote
    late.foreach(storage.put(_, _))
    w.checkNow().issues shouldBe Nil
    w.catalog.removeOrphans()
    indexFiles(w) shouldBe Nil
  }

  test("should keep segments while a table declares an index of a newer build") {
    val w      = indexed()
    val before = indexFiles(w)
    w.alter(
      "t",
      Seq(
        TableAlteration.SetProperty(TextIndexes.property, """{"columns":[1],"tokenizer":"newer"}""")
      ),
      () => Nil,
      rewriteFiles = false
    )
    w.refresh()
    w.catalog.removeOrphans(now = System.currentTimeMillis() + 2 * LogStorage.GraceMillis)
    indexFiles(w) shouldBe before
  }

  test("should build new files' segments whether or not a root covers them") {
    val w = indexed()
    for k <- 3 to 6 do
      w.append("t", schema, batch(schema, Seq(Seq(k.toLong, "d", "e"))))
      if k % 2 == 0 then
        w.catalog.compact()
      w.refresh()
      w.buildNewIndex(TextIndexes, "t") shouldBe 1
    w.buildIndex(TextIndexes, "t").built shouldBe 0
  }

  test("should build the other files when one fails") {
    val w = indexed()
    for k <- 3 to 8 do
      w.append("t", schema, batch(schema, Seq(Seq(k.toLong, "d", "e"))))
    val storage = w.catalog.database
    val broken  = liveFiles(w, "t")(3)
    val bytes   = storage.read(broken).get
    storage.put(broken, Array[Byte](1))
    val before = indexFiles(w).size
    intercept[Exception](w.buildNewIndex(TextIndexes, "t"))
    indexFiles(w).size shouldBe before + 5
    storage.put(broken, bytes)
    w.buildNewIndex(TextIndexes, "t") shouldBe 1
    w.buildIndex(TextIndexes, "t").built shouldBe 0
  }

  test("should stop building when file after file fails") {
    val w = indexed()
    for k <- 3 to 10 do
      w.append("t", schema, batch(schema, Seq(Seq(k.toLong, "d", "e"))))
    val storage = w.catalog.database
    // The oldest files without a segment
    val broken = liveFiles(w, "t")
      .slice(1, 1 + LogWarehouse.MaxIndexBuildFailures)
      .map(p => p -> storage.read(p).get)
    broken.foreach((p, _) => storage.put(p, Array[Byte](1)))
    val before = indexFiles(w).size
    intercept[Exception](w.buildNewIndex(TextIndexes, "t"))
    indexFiles(w).size shouldBe before
    broken.foreach(storage.put(_, _))
    w.buildNewIndex(TextIndexes, "t") shouldBe 8
    w.buildIndex(TextIndexes, "t").built shouldBe 0
  }

  test("should report a changed index file, and rebuild it") {
    val w       = indexed()
    val storage = w.catalog.database
    val path    = indexFiles(w).head
    val bytes   = storage.read(path).get
    bytes(20) = (bytes(20) ^ 1).toByte
    storage.put(path, bytes)
    w.checkNow().issues.map(i => (i.kind, i.path)) shouldBe Seq(("index", path))
    w.buildIndex(TextIndexes, "t").built shouldBe 0
    w.buildIndex(TextIndexes, "t", rebuild = true).built shouldBe 1
    w.checkNow().issues shouldBe Nil
  }

  test("should skip rows that can't be among the best, over many blocks and files") {
    val w            = newWarehouse()
    val random       = Random(7)
    def rows(n: Int) = batch(
      schema,
      Seq.fill(n) {
        val common =
          Seq.fill(1 + random.nextInt(12))(
            if random.nextInt(9) == 0 then
              "rare"
            else
              "common"
          )
        // Some keys are the same or null
        val key = Option.when(random.nextInt(40) > 0)(random.nextInt(3000).toLong)
        Seq(
          key.map(Long.box).orNull,
          common.mkString(" "),
          if random.nextInt(500) == 0 then
            "odd"
          else
            null
        )
      }
    )
    w.replace("t", schema, rows(5000))
    w.append("t", schema, rows(3000))
    w.refresh()
    w.createTextIndex("t", Seq("title", "body"), TextAnalyzer.default)
    w.append("t", schema, rows(1000))
    w.append("t", schema, rows(2000))
    w.refresh()
    w.buildNewIndex(TextIndexes, "t") shouldBe 2
    w.catalog.database.delete(indexFiles(w).last)
    OpenedSegments.clear()
    for
      q <- Seq(
        "common",
        "rare",
        "odd",
        "rare OR odd",
        "common rare",
        "\"rare rare\"",
        "rar*",
        "common NOT odd",
        "title: rare",
        "missing"
      )
      top <- Seq(None, Some(1L), Some(10L), Some(100000L))
    do
      search(w.table("t"), Seq("title", "body"), q, TextAnalyzer.default, top).isDefined shouldBe
        true
    // Not these columns, or not this tokenizer
    search(w.table("t"), Seq("title"), "rare", TextAnalyzer.of("trigrams")) shouldBe None
  }

  test("should read rows of several row groups and pages without an integer column") {
    val s = Schema(
      IndexedSeq(
        Field("name", PType.Str),
        Field("body", PType.Str),
        Field("price", PType.Float64),
        Field("filler", PType.Str),
        Field("tags", PType.ListT(PType.Str))
      )
    )
    val random                          = Random(11)
    def orNull(n: Int)(value: Any): Any =
      if random.nextInt(n) == 0 then
        null
      else
        value
    def rows(from: Int, n: Int) = batch(
      s,
      (from until from + n).map { i =>
        val body =
          if i % 1009 == 0 then
            s"odd ${words(i % 30)}"
          else
            s"${words(random.nextInt(30))} ${words(random.nextInt(30))}"
        Seq(
          s"n${i}",
          orNull(7)(body),
          orNull(3)(i * 0.5),
          filler(random),
          orNull(5)(Seq(s"t${i}", null))
        )
      }
    )
    val w = newWarehouseOfSmallRowGroups()
    w.replace("t", s, rows(0, 30000))
    w.refresh()
    rowGroupsOf(w, "t").forall(_ > 1) shouldBe true
    w.createTextIndex("t", Seq("body"), TextAnalyzer.default)
    w.refresh()
    def searches(): Unit =
      for
        q   <- Seq("odd", "w1 w2", "w3", "w1*")
        top <- Seq(None, Some(1L), Some(10L))
      do
        search(w.table("t"), Seq("body"), q, TextAnalyzer.default, top).isDefined shouldBe true
    searches()
    // Replaces rows of every row group, some of which match
    val changed = rows(0, 30000).map(_.gather(Array.range(0, 30000, 1009), 30))
    w.upsertByKey("t", s, Seq("name"), changed.map(_.select(Array(0))), changed)
    w.refresh()
    w.table("t").isInstanceOf[DeletedLogTable] shouldBe true
    searches()
  }

  test("should scan a file whose segment is damaged or gone") {
    val w = indexed()
    w.append("t", schema, batch(schema, Seq(Seq(3L, "a", "c c"), Seq(4L, "z", null))))
    w.refresh()
    w.buildNewIndex(TextIndexes, "t") shouldBe 1
    val storage = w.catalog.database
    val paths   = indexFiles(w)
    val files   = paths.map(p => storage.read(p).get)
    for
      p  <- paths.indices
      at <- 4 until files(p).length
    do
      files(p)(at) = (files(p)(at) ^ 0x10).toByte
      storage.put(paths(p), files(p))
      files(p)(at) = (files(p)(at) ^ 0x10).toByte
      OpenedSegments.clear()
      search(w.table("t"), Seq("title", "body"), "\"c c\" OR a", TextAnalyzer.default).map(
        _.map(_.head)
      ) shouldBe Some(Seq(1L, 2L, 3L))
      storage.put(paths(p), files(p))
    // Opened, and deleted before it is read
    OpenedSegments.clear()
    val table = w.table("t")
    val scan  = ScanOp(table, table.schema, None, None)
    val spec  = SearchSpec("a", IndexedSeq("title"), TextAnalyzer.default)
    val op    =
      SearchIndexOp
        .of(
          scan,
          spec,
          IndexedSeq(ColRef(1, PType.Str, "title")),
          Schema(table.schema.fields :+ Field("score", PType.Float64)),
          false,
          None
        )
        .get
    paths.foreach(storage.delete)
    rowsOf(op).map(_.head) shouldBe Seq(1L, 3L)
    // The failure had it look for the files again
    search(table, Seq("title"), "a", TextAnalyzer.default) shouldBe None
  }

  test("should ignore a declaration it doesn't know") {
    val ok = """{"columns":[1],"tokenizer":"words"}"""
    TextIndexes.declared(Map(TextIndexes.property -> ok)).size shouldBe 1
    Seq(
      "",
      "x",
      "[]",
      s"[${ok}]",
      """{"columns":[],"tokenizer":"words"}""",
      """{"columns":["a"],"tokenizer":"words"}""",
      """{"columns":[1],"tokenizer":"newer"}"""
    ).foreach(v => TextIndexes.declared(Map(TextIndexes.property -> v)) shouldBe Nil)
  }

end TextIndexesTest
