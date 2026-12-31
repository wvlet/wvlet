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
import wvlet.lang.engine.TableWriter
import wvlet.lang.engine.TableWriter.AlterOp
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.catalog.ParquetSource
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.TableAlteration
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.exec.*
import wvlet.lang.engine.expr.*
import wvlet.lang.engine.vector.*
import wvlet.lang.lstore.index.*
import wvlet.lang.model.plan.NearestMetric
import wvlet.uni.test.UniTest

import java.math.BigDecimal as JBigDecimal

/**
  * The files of vector indexes over the life of a table: each one always holds the vectors of its
  * data file, is there as long as the file is, and goes after it
  */
class VectorIndexesTest extends UniTest:
  import TableIndexHistory.*

  private val vectors = PType.ListT(PType.Float64)
  private val schema  = Schema(
    IndexedSeq(Field("id", PType.Int64), Field("v", vectors), Field("u", vectors))
  )

  private val dimension = 6

  private def rowsOf(op: Operator): Seq[Seq[Any]] = op
    .drain()
    .flatMap(b => (0 until b.size).map(r => b.columns.map(_.get(r)).toSeq))

  // The first k rows by distance, as the plan sorts them, or the error
  private def firstRows(op: Operator, k: Int): Either[String, Seq[Seq[Any]]] =
    val last = ColRef(op.schema.size - 1, PType.Float64, "distance")
    try
      Right(rowsOf(SortOp(op, Seq(SortKey(last, ascending = true, nullsFirst = false)), Some(k))))
    catch
      case e: WvletLangException =>
        Left(e.statusCode.name)

  /**
    * Searches a table through its index and by a scan. With all clusters the rows are the same, and
    * with a part of them they are among the rows that a scan ranks, as many as it returns, at the
    * same distances. Returns the rows found or the error of both, or None without a segment
    */
  private def search(
      table: TableSource,
      column: String,
      query: Seq[Double],
      metric: VectorMetric,
      k: Int,
      cond: Option[VExpr],
      effort: NearestEffort,
      at: String
  ): Option[Either[String, Seq[Seq[Any]]]] =
    val scan     = ScanOp(table, table.schema, None, None)
    val vector   = table.schema.names.indexOf(column)
    val columns  = table.schema.fields.indices.toArray
    val distance = Field("distance", PType.Float64)
    val spec     = NearestSpec(
      FlatDoubleList(query.toArray, 0, query.size),
      NearestMetric.of(metric.name).get,
      k
    )
    def exact(source: TableSource, k: Int): NearestOp =
      val rows = scan.withSource(source)
      NearestOp(
        cond.fold[Operator](rows)(FilterOp(rows, _)),
        spec.copy(k = k),
        ColRef(vector, vectors, column),
        columns,
        false,
        distance
      )
    def scanned(k: Int) = firstRows(exact(table, k), k)
    NearestIndexOp
      .of(scan, cond, vector, columns, spec, distance, Some(effort))(exact(_, k))
      .map { op =>
        val found = firstRows(op.withChildren(op.children, TaskRunner.default), k)
        val about = s"${at}: ${metric.name}, k=${k}, ${cond}, ${effort}"
        if effort == NearestEffort.All then
          // Not by ==, as a distance may be NaN
          (about, found.toString) shouldBe (about, scanned(k).toString)
        else
          val all = scanned(Int.MaxValue / 4)
          (about, found.map(_.size)) shouldBe (about, all.map(_.size.min(k)))
          val ranked  = all.getOrElse(Nil).map(_.toString)
          val missing = found.getOrElse(Nil).map(_.toString).diff(ranked)
          (about, missing) shouldBe (about, Nil)
        found
      }

  end search

  private class VectorHistory(seed: Int) extends TableIndexHistory(VectorIndexes, schema, seed):
    // Searches fail for vectors of another length, so most histories have none
    private val hasOthers = seed % 4 == 0

    protected def isIndexable(f: Field): Boolean   = f.ptype == vectors
    protected def addedColumn(name: String): Field = Field(name, vectors)

    protected def value(f: Field): Any =
      random.nextInt(20) match
        case 0 | 1 =>
          null
        case 2 =>
          Seq.fill(dimension)(0.0)
        case 3 if hasOthers =>
          Seq.fill(random.nextInt(3))(1.0)
        case 4 if hasOthers =>
          Seq.fill(dimension - 1)(1.0) :+ null
        case _ =>
          Seq.fill(dimension)(random.nextGaussian())

    protected def create(table: String, columns: Seq[String]): Unit = w.createVectorIndex(
      table,
      columns(random.nextInt(columns.size)),
      VectorMetric.values(random.nextInt(VectorMetric.values.length))
    )

    // Now and then one of several
    override protected def drop(table: String): Unit =
      val v        = w.catalog.latest
      val id       = v.tableId(table).get
      val names    = v.schema(id).toMap
      val settings = VectorIndexes.of(v.table(id).get.properties, v.schema(id))
      if settings.size < 2 || random.nextInt(3) == 0 then
        super.drop(table)
      else
        val gone = settings(random.nextInt(settings.size))
        w.dropVectorIndex(table, Some(names(gone.columnId).name), Some(gone.metric)) shouldBe true

    /**
      * Searches a table by the metric of each of its indexes, and returns how many searches found
      * rows by one
      */
    def searches(at: String): Int =
      val table = tables.toSeq.sorted.apply(random.nextInt(tables.size))
      val v     = w.catalog.latest
      val id    = v.tableId(table).get
      VectorIndexes
        .of(v.table(id).get.properties, v.schema(id))
        .flatMap(s => v.schema(id).toMap.get(s.columnId).map(c => s -> c.name))
        .map { (settings, column) =>
          if random.nextBoolean() then
            OpenedSegments.clear()
          (0 until 4).count { _ =>
            val source = w.table(table)
            val key    = ColRef(source.schema.names.indexOf("id"), PType.Int64, "id")
            val cond   =
              Option.when(random.nextBoolean())(
                Compare(CmpOp.Lt, key, Const(random.nextLong(100), PType.Int64))
              )
            val k      = 1 + random.nextInt(8)
            val effort =
              if random.nextBoolean() then
                NearestEffort.All
              else
                NearestEffort(random.nextDouble(), k, k, k)
            search(
              source,
              column,
              Seq.fill(dimension)(random.nextGaussian()),
              settings.metric,
              k,
              cond,
              effort,
              at
            ).exists(_.isRight)
          }
        }
        .sum

    end searches

  end VectorHistory

  // The vectors of each column of a data file by its column id, read without L-Store
  private def vectorsOf(w: LogWarehouse, path: String): Map[Int, IndexedSeq[Option[Seq[Any]]]] =
    val source  = ParquetSource("f", s"${w.root}/${path}")
    val batches = source.scan(ScanSpec()).toIndexedSeq
    source
      .parquetSchema
      .fields
      .zipWithIndex
      .filter((_, i) => source.schema(i).ptype.isInstanceOf[PType.ListT])
      .map { (f, i) =>
        (f.fieldId.get - 1) ->
          batches.flatMap(b =>
            (0 until b.size).map(r => Option(b.column(i).get(r)).map(_.asInstanceOf[Seq[Any]]))
          )
      }
      .toMap

  private def score(a: Seq[Double], b: Seq[Double], metric: VectorMetric): Double =
    def dot(x: Seq[Double], y: Seq[Double]) = x.lazyZip(y).map(_ * _).sum
    metric match
      case VectorMetric.Cosine =>
        dot(a, b) / math.sqrt(dot(a, a) * dot(b, b))
      case VectorMetric.Euclidean =>
        -a.lazyZip(b).map((x, y) => (x - y) * (x - y)).sum
      case VectorMetric.InnerProduct =>
        dot(a, b)

  /** Checks every index file against its data file, and returns the data files that have one */
  private def checkFiles(w: LogWarehouse, at: String): Set[String] =
    val storage = w.catalog.database
    indexFiles(w)
      .flatMap { path =>
        val (data, suffix) = IndexFiles.parse(path).get
        // The data file of an index may have expired; the next garbage collection deletes both
        Option.when(storage.info(data).isDefined) {
          val segment = VectorSegment.read(storage, path).get
          segment.settings.suffix shouldBe suffix
          val expected = vectorsOf(w, data).getOrElse(
            segment.settings.columnId,
            IndexedSeq.fill(segment.rowCount.toInt)(None)
          )
          (at, segment.rowCount) shouldBe (at, expected.size.toLong)
          segment.chunks.foreach(c => checkChunk(c, segment.settings.metric, expected, at))
          data
        }
      }
      .toSet

  // Every row with a vector is there once, with the vector of the data file
  private def checkChunk(
      chunk: VectorChunk,
      metric: VectorMetric,
      all: IndexedSeq[Option[Seq[Any]]],
      at: String
  ): Unit =
    val rows   = all.drop(chunk.firstRow.toInt).take(chunk.rowCount)
    val target = Array.tabulate(chunk.dimension)(i => 0.3 * i - 0.5)
    val query  = VectorQuery.of(target, metric)
    val ranked = (0 until chunk.clusterCount).flatMap { c =>
      val cluster = chunk.cluster(c)
      cluster
        .rows
        .zipWithIndex
        .map { (row, i) =>
          val v     = rows(row).get.map(_.asInstanceOf[Double])
          val exact = score(v, target.toSeq, metric)
          // 8 bits per number, of numbers up to about 4
          val isNear = math.abs(cluster.score(query.get, i) - exact) < 0.3
          (at, row, isNear) shouldBe (at, row, true)
          row
        }
    }
    val (exact, others) = rows
      .indices
      .filter(rows(_).isDefined)
      .partition { r =>
        val v = rows(r).get
        v.contains(null) || v.size != chunk.dimension || v.isEmpty
      }
    val (last, clustered) = others.partition(r =>
      metric == VectorMetric.Cosine && rows(r).get.forall(_ == 0.0)
    )
    (at, chunk.exactRows.toSeq, chunk.lastRows.toSeq, ranked.sorted) shouldBe
      (at, exact, last, clustered)

  end checkChunk

  test("should keep every index file right over random histories") {
    val searched = java.util.concurrent.atomic.AtomicInteger()
    val built    =
      replay(seeds)(VectorHistory(_)) { (h, at) =>
        val files = checkFiles(h.w, at)
        searched.addAndGet(h.searches(at))
        files
      }
    (built > 50 * seeds.size) shouldBe true
    (searched.get > 20 * seeds.size) shouldBe true
  }

  test("should not filter deleted rows, for which the filter may fail") {
    val w = newWarehouse()
    val s = Schema(
      IndexedSeq(Field("id", PType.Int64), Field("code", PType.Str), Field("v", vectors))
    )
    val rows = Seq(
      Seq(1L, "7", Seq(1.0, 0.0)),
      Seq(2L, "none", Seq(0.0, 1.0)),
      Seq(3L, "9", Seq(1.0, 1.0))
    )
    w.replace("t", s, batch(s, rows))
    w.refresh()
    w.createVectorIndex("t", "v", VectorMetric.Cosine)
    w.refresh()
    val query = Seq(0.0, 1.0)
    val cond  = Compare(
      CmpOp.Lt,
      CastExpr(ColRef(1, PType.Str, "code"), PType.Int64),
      Const(100L, PType.Int64)
    )
    def found() =
      search(
        w.table("t"),
        "v",
        query,
        VectorMetric.Cosine,
        2,
        Some(cond),
        NearestEffort.All,
        "cast"
      ).get
    // Both fail while the row is there
    found().isLeft shouldBe true
    val updated = batch(s, Seq(Seq(2L, "8", Seq(0.0, 2.0))))
    w.upsertByKey("t", s, Seq("id"), updated.map(_.select(Array(0))), updated)
    w.refresh()
    w.table("t").isInstanceOf[DeletedLogTable] shouldBe true
    found().map(_.size) shouldBe Right(2)
  }

  test("should read the candidates of several row groups") {
    val s = Schema(
      IndexedSeq(Field("id", PType.Int64), Field("name", PType.Str), Field("v", vectors))
    )
    val random                       = scala.util.Random(5)
    def rows(ids: Range): Seq[Batch] = batch(
      s,
      ids.map(i =>
        Seq(
          i.toLong,
          if i % 5 == 0 then
            null
          else
            filler(random)
          ,
          if i % 11 == 0 then
            null
          else
            Seq.fill(dimension)(random.nextGaussian())
        )
      )
    )
    val w = newWarehouseOfSmallRowGroups()
    w.replace("t", s, rows(0 until 30000))
    w.refresh()
    rowGroupsOf(w, "t").forall(_ > 1) shouldBe true
    w.createVectorIndex("t", "v", VectorMetric.Euclidean)
    w.refresh()
    def searches(): Unit =
      val id = ColRef(0, PType.Int64, "id")
      for
        cond   <- Seq(None, Some(Compare(CmpOp.Lt, id, Const(20000L, PType.Int64))))
        effort <- Seq(NearestEffort.All, NearestEffort(0.2, 10, 10, 10))
      do
        val query = Seq.fill(dimension)(random.nextGaussian())
        search(w.table("t"), "v", query, VectorMetric.Euclidean, 10, cond, effort, "row groups")
          .exists(_.isRight) shouldBe true
    searches()
    val changed = rows(0 until 30000 by 97)
    w.upsertByKey("t", s, Seq("id"), changed.map(_.select(Array(0))), changed)
    w.refresh()
    w.table("t").isInstanceOf[DeletedLogTable] shouldBe true
    searches()
  }

  private def rowsOf(n: Int, from: Int = 0): Seq[Batch] = batch(
    schema,
    (from until from + n).map(i => Seq(i.toLong, Seq(1.0, i.toDouble, 0.5), null))
  )

  private def indexed(): LogWarehouse =
    val w = newWarehouse()
    w.replace("t", schema, rowsOf(20))
    w.refresh()
    w.createVectorIndex("t", "V", VectorMetric.Cosine)
    w.refresh()
    w

  test("should declare an index by column id, and build it once per file") {
    val w = indexed()
    indexFiles(w).size shouldBe 1
    w.alter("t", Seq(TableAlteration.RenameColumn("v", "embedding")), () => Nil, false)
    w.refresh()
    val again = w.buildIndex(VectorIndexes, "t")
    (again.indexes.flatMap(_.columns), again.files, again.built) shouldBe (Seq("embedding"), 1, 0)
    w.append("t", w.table("t").schema, rowsOf(1, 20))
    w.buildNewIndex(VectorIndexes, "t") shouldBe 1
    w.buildNewIndex(VectorIndexes, "t") shouldBe 0
    // Another metric needs other segments
    w.createVectorIndex("t", "embedding", VectorMetric.Euclidean).built shouldBe 2
    w.dropIndex(VectorIndexes, "t") shouldBe true
    w.buildNewIndex(VectorIndexes, "t") shouldBe 0
    val e = intercept[WvletLangException](w.buildIndex(VectorIndexes, "t"))
    e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    e.getMessage shouldContain "create_vector_index"
  }

  test("should declare several indexes, and drop them one by one") {
    val w = newWarehouse()
    val s = Schema(schema.fields.take(2) :+ Field("u", vectors))
    w.replace(
      "t",
      s,
      batch(s, (0 until 9).map(i => Seq(i.toLong, Seq(1.0, i.toDouble), Seq(i - 4.0))))
    )
    w.refresh()
    def property = w.catalog.latest.tableNamed("t").get._2.properties("index.vector")
    def isUsed(column: String, metric: VectorMetric): Boolean =
      w.refresh()
      VectorIndexLookup.filesOf(w.table("t"), column, metric).isDefined
    w.createVectorIndex("t", "v", VectorMetric.Cosine).built shouldBe 1
    val one = property
    one shouldBe """{"columns":[1],"metric":"cosine"}"""
    val second = w.createVectorIndex("t", "u", VectorMetric.Euclidean)
    // The result is about the new index only
    (second.indexes.map(_.columns), second.built) shouldBe (Seq(Seq("u")), 1)
    w.createVectorIndex("t", "v", VectorMetric.InnerProduct)
    property shouldBe
      s"""[${one},{"columns":[2],"metric":"euclidean"},{"columns":[1],"metric":"inner_product"}]"""
    val three = property
    w.createVectorIndex("t", "U", VectorMetric.Euclidean).built shouldBe 0
    property shouldBe three
    isUsed("v", VectorMetric.Cosine) shouldBe true
    isUsed("v", VectorMetric.InnerProduct) shouldBe true
    isUsed("u", VectorMetric.Euclidean) shouldBe true
    isUsed("u", VectorMetric.Cosine) shouldBe false

    w.append("t", s, batch(s, Seq(Seq(9L, Seq(1.0, 1.0), Seq(2.0)))))
    w.buildIndexesOfNewFiles("t", OptimizerOptions())
    indexFiles(w).size shouldBe 6
    val all = w.buildIndex(VectorIndexes, "t", rebuild = true)
    (all.indexes.size, all.files, all.built) shouldBe (3, 2, 6)
    all.toJSON shouldContain
      "\"indexes\":[{\"columns\":[\"v\"],\"metric\":\"cosine\",\"files_built\":2"

    // A dropped column takes no other index with it
    w.dropVectorIndex("t", Some("u"), Some(VectorMetric.Cosine)) shouldBe false
    w.dropVectorIndex("t", None, Some(VectorMetric.InnerProduct)) shouldBe true
    w.dropVectorIndex("t", Some("v"), None) shouldBe true
    property shouldBe """{"columns":[2],"metric":"euclidean"}"""
    isUsed("v", VectorMetric.Cosine) shouldBe false
    isUsed("u", VectorMetric.Euclidean) shouldBe true
    intercept[WvletLangException](w.dropVectorIndex("t", Some("nope"), None)).statusCode shouldBe
      StatusCode.COLUMN_NOT_FOUND
    w.dropVectorIndex("t", Some("u"), None) shouldBe true
    property shouldBe ""
    w.dropVectorIndex("t", None, None) shouldBe false
  }

  test("should not lose an index that another writer declares at the same time") {
    val w = newWarehouse()
    w.replace("t", schema, rowsOf(2))
    val other                               = LogWarehouse(w.root)
    def columnsOf: Seq[(Int, VectorMetric)] = VectorIndexes
      .declared(w.catalog.latest.tableNamed("t").get._2.properties)
      .map(s => s.columnId -> s.metric)
    def race(first: => Unit, second: => Unit): Unit =
      w.beginTransaction()
      first
      second
      intercept[WvletLangException](w.endTransaction(publish = true)).statusCode shouldBe
        StatusCode.COMMIT_CONFLICT
    race(
      w.declareVectorIndex("t", "v", VectorMetric.Cosine),
      other.declareVectorIndex("t", "u", VectorMetric.Cosine)
    )
    columnsOf.size shouldBe 1
    w.refresh()
    w.declareVectorIndex("t", "v", VectorMetric.Cosine)
    columnsOf.size shouldBe 2
    // A commit to the table that leaves the declaration alone is no conflict
    w.beginTransaction()
    w.declareVectorIndex("t", "v", VectorMetric.Euclidean)
    other.append("t", schema, rowsOf(1, 5))
    w.endTransaction(publish = true)
    columnsOf.size shouldBe 3
  }

  test("should build one index when the files that another lacks fail") {
    val w = newWarehouse()
    w.replace("t", schema, rowsOf(2))
    (1 until LogWarehouse.MaxIndexBuildFailures).foreach(i =>
      w.append("t", schema, rowsOf(1, i + 1))
    )
    w.refresh()
    w.createVectorIndex("t", "u", VectorMetric.Cosine)
    w.declareVectorIndexes("t", Seq("v" -> VectorMetric.Cosine, "u" -> VectorMetric.Cosine))
    val storage = w.catalog.database
    val broken  = liveFiles(w, "t").map(p => p -> storage.read(p).get)
    broken.foreach((p, _) => storage.put(p, Array[Byte](1)))
    w.append("t", schema, rowsOf(1, 9))
    val before = indexFiles(w).size
    intercept[Exception](w.buildNewIndex(VectorIndexes, "t"))
    indexFiles(w).size shouldBe before + 1
    broken.foreach(storage.put(_, _))
    w.buildNewIndex(VectorIndexes, "t") shouldBe broken.size + 1
    w.buildIndex(VectorIndexes, "t").built shouldBe 0
  }

  test("should build after a write only with log_vector_index_build") {
    val w                     = indexed()
    def write(e: WvletEngine) =
      w.append("t", schema, rowsOf(1, 20))
      w.refresh()
      e.catalog.register(w.table("t"))
      TableWriter(e, Some(w)).alterTable("t", Seq(AlterOp.SetDefault("id", 0L, PType.Int64)))
      indexFiles(w).size
    write(
      WvletEngine().withOptimizer(OptimizerOptions().withDisabled(Optimization.LogVectorIndexBuild))
    ) shouldBe 1
    write(WvletEngine()) shouldBe 3
  }

  test("should keep a text index and a vector index of one table apart") {
    val w     = newWarehouse()
    val mixed = Schema(IndexedSeq(Field("title", PType.Str), Field("v", vectors)))
    w.replace("t", mixed, batch(mixed, Seq(Seq("a b", Seq(1.0, 2.0)))))
    w.refresh()
    w.createTextIndex("t", Seq("title"), wvlet.lang.api.search.TextAnalyzer.default)
    w.createVectorIndex("t", "v", VectorMetric.InnerProduct)
    w.refresh()
    indexFiles(w).size shouldBe 2
    w.append("t", mixed, batch(mixed, Seq(Seq("c", Seq(3.0, 4.0)))))
    w.buildIndexesOfNewFiles("t", OptimizerOptions())
    indexFiles(w).size shouldBe 4
    w.dropIndex(TextIndexes, "t")
    w.refresh()
    w.buildIndex(VectorIndexes, "t").built shouldBe 0
    w.checkNow().issues shouldBe Nil
  }

  test("should index lists of any numbers") {
    Seq[(PType, Any => Any)](
      PType.Int32         -> (x => x.asInstanceOf[Double].toInt),
      PType.Int64         -> (x => x.asInstanceOf[Double].toLong),
      PType.Decimal(9, 2) -> (x => JBigDecimal.valueOf(x.asInstanceOf[Double]).setScale(2))
    ).foreach { (element, of) =>
      val w = newWarehouse()
      val s = Schema(IndexedSeq(Field("v", PType.ListT(element))))
      val b = batch(s, Seq(Seq(3.0, -4.0), Seq(0.0, 2.0)).map(v => Seq(v.map(of))))
      w.replace("t", s, b)
      w.refresh()
      w.createVectorIndex("t", "v", VectorMetric.InnerProduct).built shouldBe 1
      val chunk = VectorSegment.read(w.catalog.database, indexFiles(w).head).get.chunks.head
      val query = VectorQuery.of(Array(1.0, 1.0), VectorMetric.InnerProduct).get
      (0 until chunk.clusterCount)
        .flatMap { c =>
          val cluster = chunk.cluster(c)
          cluster.rows.indices.map(i => cluster.rows(i) -> math.round(cluster.score(query, i)))
        }
        .sorted shouldBe Seq(0 -> -1L, 1 -> 2L)
    }
  }

  test("should refuse columns that don't hold vectors") {
    val w = newWarehouse()
    val s = Schema(IndexedSeq(Field("id", PType.Int64), Field("tags", PType.ListT(PType.Str))))
    w.replace("t", s, batch(s, Seq(Seq(1L, Seq("a")))))
    w.refresh()
    Seq("id", "tags").foreach { c =>
      val e = intercept[WvletLangException](w.createVectorIndex("t", c, VectorMetric.Cosine))
      e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
      e.getMessage shouldContain "lists of numbers"
    }
    intercept[WvletLangException](w.createVectorIndex("t", "nope", VectorMetric.Cosine))
      .statusCode shouldBe StatusCode.COLUMN_NOT_FOUND
  }

  test("should report a changed index file, and rebuild it") {
    val w       = indexed()
    val storage = w.catalog.database
    val path    = indexFiles(w).head
    val right   = storage.read(path).get
    val wrong   = right.clone()
    wrong(right.length / 2) = (wrong(right.length / 2) ^ 1).toByte
    storage.put(path, wrong)
    val issues = w.checkNow().issues
    issues.map(_.path) shouldBe Seq(path)
    issues.head.detail shouldContain "build_vector_index(rebuild: true)"
    w.buildIndex(VectorIndexes, "t", rebuild = true).built shouldBe 1
    storage.read(path).get.toSeq shouldBe right.toSeq
    w.checkNow().issues shouldBe Nil
  }

  test("should ignore a declaration it doesn't know") {
    val known = VectorIndexes.encode(VectorIndexSettings(2, VectorMetric.Euclidean))
    known shouldBe """{"columns":[2],"metric":"euclidean"}"""
    def declared(v: String) = VectorIndexes.declared(Map("index.vector" -> v))
    declared(known) shouldBe Seq(VectorIndexSettings(2, VectorMetric.Euclidean))
    Seq(
      "",
      "x",
      """{"columns":[2],"metric":"hamming"}""",
      """{"columns":[2,3],"metric":"cosine"}"""
    ).foreach { v =>
      declared(v) shouldBe Nil
      VectorIndexes.isUnknown(Map("index.vector" -> v)) shouldBe v.nonEmpty
    }
    // One in a list leaves the others usable, and stays when they change
    val newer = """{"columns":[3],"metric":"hamming","bits":1}"""
    val mixed = Map("index.vector" -> s"[${known},${newer}]")
    VectorIndexes.declared(mixed) shouldBe declared(known)
    VectorIndexes.isUnknown(mixed) shouldBe true
    VectorIndexes.undeclare(mixed)(_ => true) shouldBe newer
    val cosine = VectorIndexSettings(4, VectorMetric.Cosine)
    VectorIndexes.declare(mixed, cosine) shouldBe
      s"[${known},${newer},${VectorIndexes.encode(cosine)}]"
    VectorIndexes.declare(Map("index.vector" -> newer), cosine) shouldBe
      s"[${newer},${VectorIndexes.encode(cosine)}]"
  }

end VectorIndexesTest
