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
  private val schema = Schema(
    IndexedSeq(Field("id", PType.Int64), Field("title", PType.Str), Field("body", PType.Str))
  )

  private def newWarehouse(): LogWarehouse = LogWarehouse(
    s"target/engine-lstore-index/${System.nanoTime()}-${Random.nextInt(1000000)}"
  )

  private def batch(schema: Schema, rows: Seq[Seq[Any]]): Seq[Batch] = Seq(
    Batch(
      schema
        .fields
        .indices
        .map(i => Vec.fromValues(schema.fields(i).ptype, rows.map(_(i))))
        .toArray,
      rows.size
    )
  )

  private def indexFiles(w: LogWarehouse): Seq[String] = w
    .catalog
    .database
    .list(IndexFiles.Folder, limit = Int.MaxValue)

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

  // Every live data file of a table on the current branch
  private def liveFiles(w: LogWarehouse, table: String): Seq[String] =
    val v = w.catalog.latest
    v.files(v.tableId(table).get).map(_._2.file.path)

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

  private class History(seed: Int):
    val random      = Random(seed)
    val w           = newWarehouse()
    private var ids = 0L
    var tables      = Set("t")

    private def text(): String =
      if random.nextInt(6) == 0 then
        null
      else
        Seq.fill(random.nextInt(6))(words(random.nextInt(words.size))).mkString(" ")

    // Rows for the columns that the table has now
    private def rows(table: String, n: Int): (Schema, Seq[Batch]) =
      val s = Schema(w.table(table).schema.fields.map(f => Field(f.name, f.ptype)))
      s ->
        batch(
          s,
          Seq.fill(n) {
            ids += 1
            s.fields
              .map(f =>
                if f.ptype == PType.Int64 then
                  random.nextLong(ids) + 1
                else
                  text()
              )
          }
        )

    w.replace("t", schema, batch(schema, Seq(Seq(1L, "w1 w2", null))))
    w.refresh()

    def step(n: Int): Unit =
      val table   = tables.toSeq.sorted.apply(random.nextInt(tables.size))
      val current = w.table(table).schema
      val texts   = current.fields.filter(_.ptype == PType.Str).map(_.name)
      random.nextInt(15) match
        case 0 | 1 | 2 =>
          val (s, b) = rows(table, 1 + random.nextInt(40))
          w.append(table, s, b)
        case 3 | 4 =>
          val (s, b) = rows(table, 1 + random.nextInt(5))
          val keys   = b.map(_.select(Array(s.names.indexOf("id"))))
          w.upsertByKey(table, s, Seq("id"), keys, b)
        case 5 =>
          val (s, b) = rows(table, 5)
          w.replace(table, s, b)
        case 6 =>
          w.rewriteFiles(table)
        case 7 =>
          val v = w.catalog.latest
          val c = v.change(v.tableId(table).get).map(_.lastFileChangeSeq).getOrElse(v.seq)
          try
            w.restoreTable(table, Some(c - 1 - random.nextInt(3)), None)
          catch
            // The table didn't exist yet, or the version has expired
            case e: WvletLangException =>
              Set(
                StatusCode.VERSION_EXPIRED,
                StatusCode.TABLE_NOT_FOUND,
                StatusCode.INVALID_ARGUMENT
              ).contains(e.statusCode) shouldBe true
        case 8 if tables.size < 3 =>
          val name = s"c${n}"
          w.cloneTable(name, table, None)
          tables += name
        case 9 =>
          val change =
            if random.nextBoolean() then
              TableAlteration.RenameColumn(texts.head, s"r${n}")
            else if texts.size > 1 then
              TableAlteration.DropColumn(texts(random.nextInt(texts.size)))
            else
              TableAlteration.AddColumn(Field(s"a${n}", PType.Str))
          w.alter(table, Seq(change), () => Nil, rewriteFiles = false)
        case 10 | 11 =>
          w.createTextIndex(
            table,
            random.shuffle(texts).take(1 + random.nextInt(texts.size)),
            // The words of the texts are their own stems
            TextAnalyzer.all(random.nextInt(2))
          )
        case 12 =>
          w.dropIndex(TextIndexes, table)
        case 13 =>
          val id = w.catalog.latest.tableId(table).get
          val v  = w.catalog.latest
          if TextIndexes.of(v.table(id).get.properties, v.schema(id)).isDefined then
            w.buildIndex(TextIndexes, table, rebuild = random.nextInt(3) == 0)
        case _ =>
          w.buildNewIndex(TextIndexes, table)
      end match
      w.refresh()

    end step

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
            TextIndexLookup.clear()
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
        .getOrElse(0)

    /** The live files of all branches */
    def live: Set[String] = (w.catalog.branches.map(_.name) :+ "main")
      .flatMap { b =>
        val v = w.catalog.onBranch(b).latest
        v.tables.flatMap((id, _) => v.files(id)).map(_._2.file.path)
      }
      .toSet

  end History

  test("should keep every index file right over random histories") {
    val searched = java.util.concurrent.atomic.AtomicInteger()
    val total    = java.util.concurrent.atomic.AtomicInteger()
    val seeds    = TextIndexesTest.seeds
    TaskRunner.inParallel(TaskRunner.default, seeds.size) { i =>
      val seed  = seeds(i)
      var built = 0
      val h     = History(seed)
      val w     = h.w
      for n <- 1 to 40 do
        val at = s"seed ${seed}, step ${n}"
        if n == 20 then
          w.catalog.createBranch("dev")
        if n > 20 && h.random.nextInt(6) == 0 then
          w.useBranch(
            if w.branch == "main" then
              "dev"
            else
              "main"
          )
          w.refresh()
          h.tables = w.catalog.latest.tables.map(_._2.name).toSet
        h.step(n)
        val before = checkFiles(w, at)
        searched.addAndGet(h.searches())
        if h.random.nextInt(8) == 0 then
          val soon = h.random.nextBoolean()
          val now  =
            System.currentTimeMillis() + (
              if soon then
                1000L
              else
                2 * LogStorage.GraceMillis
            )
          w.catalog.expire(Some(RetentionPolicy(0, 1 + h.random.nextInt(2), 0)), now)
          w.refresh()
          val storage = w.catalog.database
          val after   = indexFiles(w).flatMap(IndexFiles.parse(_).map(_._1)).toSet
          (at, after.filter(storage.info(_).isEmpty)) shouldBe (at, Set.empty)
          // Declarations only matter after the grace period
          if soon then
            (at, (before & h.live) -- after) shouldBe (at, Set.empty)
        built += before.size
        val v = w.catalog.latest
        h.tables
          .foreach { t =>
            val id = v.tableId(t).get
            TextIndexes
              .of(v.table(id).get.properties, v.schema(id))
              .foreach { settings =>
                if h.random.nextInt(4) == 0 then
                  w.buildIndex(TextIndexes, t)
                  val named = indexFiles(w).toSet
                  liveFiles(w, t)
                    .flatMap(IndexFiles.pathOf(_, settings))
                    .filterNot(named.contains) shouldBe Nil
                  w.buildIndex(TextIndexes, t).built shouldBe 0
              }
          }
      end for
      w.checkNow().issues shouldBe Nil
      total.addAndGet(built)
    }
    (total.get > 50 * seeds.size) shouldBe true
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
    (again.columns, again.files, again.built) shouldBe (Seq("name", "body"), 1, 0)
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
        // Some keys are the same or null, which a lookup of rows by key has to tell apart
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
    TextIndexLookup.clear()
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
      TextIndexLookup.clear()
      search(w.table("t"), Seq("title", "body"), "\"c c\" OR a", TextAnalyzer.default).map(
        _.map(_.head)
      ) shouldBe Some(Seq(1L, 2L, 3L))
      storage.put(paths(p), files(p))
    // Opened, and deleted before it is read
    TextIndexLookup.clear()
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
    TextIndexes.declared(Map(TextIndexes.property -> ok)).isDefined shouldBe true
    Seq(
      "",
      "x",
      "[]",
      """{"columns":[],"tokenizer":"words"}""",
      """{"columns":["a"],"tokenizer":"words"}""",
      """{"columns":[1],"tokenizer":"newer"}"""
    ).foreach(v => TextIndexes.declared(Map(TextIndexes.property -> v)) shouldBe None)
  }

end TextIndexesTest

object TextIndexesTest:
  /** The histories a run replays: 16, or those of `LSTORE_INDEX_SEEDS`, such as `0-499` */
  def seeds: IndexedSeq[Int] =
    sys.env.get("LSTORE_INDEX_SEEDS").map(_.split("-").map(_.toInt)) match
      case Some(bounds) =>
        bounds.head to bounds.last
      case None =>
        0 until 16
