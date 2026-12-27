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
import wvlet.lang.compiler.*
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.engine.EngineTPCHBench
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.catalog.ColumnPartRange
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.vector.*
import wvlet.lang.lstore.LogValue.*
import wvlet.uni.cloud.parquet.ParquetFilter
import wvlet.uni.test.UniTest

/**
  * L-Store tables keep each data file's column statistics in the catalog (`log_catalog_pruning`): a
  * scan reads only the files that can match its filter, planning takes row counts and ranges from
  * the catalog, and a copy-on-write rewrite conflicts only with appends that can hold its rows
  */
class LogCatalogPruningTest extends UniTest:
  private def newWarehouse(): LogWarehouse = LogWarehouse(
    s"target/engine-lstore-pruning/${System.nanoTime()}-${scala.util.Random.nextInt(1000000)}"
  )

  private val schema = Schema(
    IndexedSeq(Field("id", PType.Int64), Field("name", PType.Str), Field("d", PType.Date))
  )

  private def rows(ids: Long*): Seq[Batch] = Seq(
    Batch(
      Array(
        Vec.fromValues(PType.Int64, ids),
        Vec.fromValues(
          PType.Str,
          ids.map(i =>
            if i % 2 == 0 then
              null
            else
              s"n${i}"
          )
        ),
        Vec.fromValues(PType.Date, ids.map(_.toInt))
      ),
      ids.size
    )
  )

  // Three files: ids 1-2, 5-6, and 10-11
  private def threeFiles(): LogWarehouse =
    val w = newWarehouse()
    w.replace("t", schema, rows(1, 2))
    w.append("t", schema, rows(5, 6))
    w.append("t", schema, rows(10, 11))
    w.refresh()
    w

  private def logTable(w: LogWarehouse): LogTable = w.table("t").asInstanceOf[LogTable]

  private def ids(t: TableSource): Seq[Long] =
    t.scan(ScanSpec())
      .flatMap(b => (0 until b.size).map(b.column(0).get(_).asInstanceOf[Long]))
      .toSeq
      .sorted

  test("record the min, max, and nulls of each column when writing a file") {
    val w     = threeFiles()
    val id    = w.catalog.latest.tableId("t").get
    val first = w.catalog.latest.files(id).head._2.file
    first.stats shouldBe
      Seq(
        ColumnStats(0, LongValue(1), LongValue(2), 0),
        ColumnStats(1, StringValue("n1"), StringValue("n1"), 1),
        ColumnStats(2, LongValue(1), LongValue(2), 0)
      )
    val view  = w.systemTable("partition_stats", w.catalog.head, "s").get
    val shown = view
      .scan(ScanSpec())
      .flatMap(b => (0 until b.size).map(b.row(_).toSeq))
      .toSeq
      .filter(_(3) == "d")
      .map(r => (r(4), r(5), r(6)))
      .sortBy(_._1.toString)
    shown shouldBe
      Seq(
        ("1970-01-02", "1970-01-03", 0L),
        ("1970-01-06", "1970-01-07", 0L),
        ("1970-01-11", "1970-01-12", 0L)
      )
  }

  test("plan a table from the catalog's statistics") {
    val t = logTable(threeFiles())
    t.estimatedRows shouldBe Some(6L)
    t.columnRange("id") shouldBe Some((1L, 11L))
    t.partRanges("id") shouldBe
      Some(
        IndexedSeq(ColumnPartRange(1, 2, 2), ColumnPartRange(5, 6, 2), ColumnPartRange(10, 11, 2))
      )
    t.noNulls("id") shouldBe true
    t.noNulls("name") shouldBe false
    t.schema.names shouldBe Seq("id", "name", "d")
  }

  test("read only the files whose statistics can match a filter") {
    val t  = logTable(threeFiles())
    val p5 = t.pruned(ParquetFilter.col("id") >= 5L)
    p5.asInstanceOf[LogTable].logFiles.size shouldBe 2
    ids(p5) shouldBe Seq(5L, 6L, 10L, 11L)
    // Pruning starts from every file of the version, and a repeated filter reuses the table
    p5.asInstanceOf[LogTable]
      .pruned(ParquetFilter.col("id") <= 2L)
      .asInstanceOf[LogTable]
      .logFiles
      .size shouldBe 1
    t.pruned(ParquetFilter.col("id") >= 5L) shouldBeTheSameInstanceAs p5
    t.pruned(ParquetFilter.col("id") >= 100L).isInstanceOf[EmptyLogTable] shouldBe true
    // Strings compare in order: "n11" < "n5", so only the file of n5 can match
    t.pruned(ParquetFilter.col("name") === "n5").asInstanceOf[LogTable].logFiles.size shouldBe 1
    t.pruned(ParquetFilter.IsNotNull("name")) shouldBeTheSameInstanceAs t
    // A filter on two columns of an or keeps every file
    t.pruned(
      ParquetFilter.col("id") >= 10L || ParquetFilter.col("name") === "x"
    ) shouldBeTheSameInstanceAs t
  }

  private val compiler = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))

  private def explainAndRows(e: WvletEngine, query: String): (String, Seq[Long]) =
    val unit      = CompilationUnit.fromWvletString(query)
    val r         = compiler.compileSingleUnit(unit)
    given Context = r.context
    val q   = GenSQL.expand(EngineTPCHBench.queryOf(unit).getOrElse(fail(query)), summon[Context])
    val res = e.execute(q)
    val out =
      res.batches.flatMap(b => (0 until b.size).map(b.column(0).get(_).asInstanceOf[Long])).sorted
    (e.explain(q), out)

  test("prune a query's scan by the catalog, and read every file with the toggle off") {
    val w       = threeFiles()
    val options = OptimizerOptions().withValidatePlans(true)
    val on      = WvletEngine().withOptimizer(options)
    on.catalog.register(w.table("t"))
    val off                = on.withOptimizer(options.withDisabled(Optimization.LogCatalogPruning))
    val q                  = "from t\nwhere id >= 10\nselect id"
    val (onPlan, onRows)   = explainAndRows(on, q)
    val (offPlan, offRows) = explainAndRows(off, q)
    onRows shouldBe Seq(10L, 11L)
    offRows shouldBe onRows
    onPlan shouldContain "catalog files: 1 of 3"
    offPlan.contains("catalog files") shouldBe false
  }

  test("let an append outside a rewrite's filter commit first, and conflict inside it") {
    val w      = newWarehouse()
    val second = LogWarehouse(w.root)
    w.replace("t", schema, rows(1, 2))
    val small      = Some(ParquetFilter.col("id") <= 2L)
    val (parts, _) = second.parts("t", schema, small)
    w.append("t", schema, rows(10))
    // ids 1-2 and 10 can't overlap: the delete of id = 2 commits after the append
    second.replaceFiles("t", schema, parts.map(_.filePath), rows(1), small)
    w.refresh()
    ids(w.table("t")) shouldBe Seq(1L, 10L)

    val (again, _) = second.parts("t", schema, small)
    again.size shouldBe 1
    w.append("t", schema, rows(2))
    val e = intercept[WvletLangException] {
      second.replaceFiles("t", schema, again.map(_.filePath), Nil, small)
    }
    e.statusCode shouldBe StatusCode.COMMIT_CONFLICT
  }

  test("list only the files a filter can match for a copy-on-write rewrite") {
    val w = threeFiles()
    w.parts("t", schema, Some(ParquetFilter.col("id") >= 6L))._1.size shouldBe 2
    w.parts("t", schema)._1.size shouldBe 3
  }

end LogCatalogPruningTest
