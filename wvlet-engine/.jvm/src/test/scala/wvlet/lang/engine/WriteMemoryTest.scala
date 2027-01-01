package wvlet.lang.engine

import wvlet.lang.api.Span.NoSpan
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.engine.TableWriter.AlterOp
import wvlet.lang.engine.TableWriter.ColumnSpec
import wvlet.lang.engine.TableWriter.TableSpec
import wvlet.lang.engine.catalog.DataFileWriter
import wvlet.lang.engine.catalog.ParquetSource
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.engine.exec.MemoryPool
import wvlet.lang.engine.incremental.ZSet
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.vector.*
import wvlet.lang.model.expr.*
import wvlet.lang.model.plan.*
import wvlet.uni.io.FileSystem
import wvlet.uni.io.IOPath
import wvlet.uni.test.UniTest

import java.nio.file.Files

/** The rows of a stored table that a write holds count against the memory limit of a query */
class WriteMemoryTest extends UniTest:
  private val FileRows = 4000
  private val NumFiles = 4
  // More than the rows of two files, and less than those of all
  private val Limit = 3L << 20

  private val spec = TableSpec(
    Seq(ColumnSpec("id", PType.Int64), ColumnSpec("part", PType.Int64), ColumnSpec("s", PType.Str)),
    uniqueKeys = Seq(Seq("id", "part"))
  )

  private def rowOf(id: Long): IndexedSeq[Any] = IndexedSeq(id, id % 2, s"${id}-" + "x" * 230)

  private def relation(query: String): (Relation, Context) =
    val unit     = CompilationUnit.fromWvletString(query)
    val compiler = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))
    val compiled = compiler.compileSingleUnit(unit)
    compiled.reportAllErrors
    given Context = compiled.context
    (GenSQL.expand(EngineTPCHBench.queryOf(unit).get, summon[Context]), summon[Context])

  private class Written(dir: String, limit: Long = Limit):
    val warehouse: LogWarehouse = new LogWarehouse(dir, LogWarehouse.openOrCreate(dir))
    private val free            = WvletEngine()
    val pool                    = MemoryPool()
    val unlimited               = TableWriter(free, _ => Some(warehouse))
    val limited                 = TableWriter(
      free.withMemoryPool(pool).withQueryMemoryLimit(limit),
      _ => Some(warehouse)
    )

    // Writes the files again where a change of the columns could keep them
    def rewriting = TableWriter(
      free
        .withMemoryPool(pool)
        .withQueryMemoryLimit(limit)
        .withOptimizer(OptimizerOptions().withDisabled(Optimization.LogMetadataSchemaChanges)),
      _ => Some(warehouse)
    )

    unlimited.createTable("t", spec)
    (0 until NumFiles).foreach { f =>
      val from = f.toLong * FileRows
      warehouse.append("t", spec.schema, Seq(batch(from until from + FileRows)))
    }

    refresh()

    def refresh(): Unit =
      warehouse.refresh()
      free.catalog.register(warehouse.table("t"))

    def rows: Int = warehouse.table("t").scan(ScanSpec(columns = Some(Seq("id")))).map(_.size).sum

  end Written

  private def batch(ids: Seq[Long]): Batch = ZSet.batchOf(spec.schema, ids.map(rowOf))

  private def withTable(limit: Long)(body: Written => Unit): Unit =
    val dir = Files.createTempDirectory("wvlet-write-memory")
    try body(Written(dir.resolve("db").toString, limit))
    finally FileSystem.deleteRecursively(IOPath.parse(dir.toString))

  /** `write` fails past the limit, leaves the table as it was, and runs without a limit */
  private def exceedsLimit(write: TableWriter => Unit): Unit =
    withTable(Limit) { t =>
      val e = intercept[WvletLangException](write(t.limited))
      e.statusCode shouldBe StatusCode.RESOURCE_EXHAUSTED
      t.rows shouldBe FileRows * NumFiles
      t.pool.reservedBytes shouldBe 0L
      t.pool.openQueries shouldBe 0
      write(t.unlimited)
    }

  private val one             = "from [[1, 1, 'new']] as v(id, part, s) select *"
  private val ofEveryFile     = (0 until NumFiles).map(_ * FileRows + 1)
  private def name(n: String) = UnquotedIdentifier(n, NoSpan)

  private def incoming(ids: Seq[Int]): (Relation, Context) = relation(
    s"from [${ids.map(i => s"[${i}, ${i % 2}, 'new']").mkString(", ")}] as v(id, part, s) select *"
  )

  test("should append to a table with a unique key that is larger than the limit") {
    withTable(Limit) { t =>
      val (row, ctx) = relation("from [[-1, 1, 'new']] as v(id, part, s) select *")
      t.limited.appendTo("t", row)(using ctx)
      t.rows shouldBe FileRows * NumFiles + 1
      // Only both columns together are unique
      val (other, ctx2) = relation("from [[1, 0, 'new']] as v(id, part, s) select *")
      t.limited.appendTo("t", other)(using ctx2)
      val (same, ctx3) = relation(one)
      intercept[WvletLangException](t.limited.appendTo("t", same)(using ctx3))
        .getMessage shouldContain "Duplicate value (1, 1) in t"
      t.rows shouldBe FileRows * NumFiles + 2
      t.pool.reservedBytes shouldBe 0L
    }
  }

  test("should rewrite one file of a table that is larger than the limit") {
    withTable(Limit) { t =>
      val (row, ctx) = relation(one)
      t.limited.appendTo("t", row, keys = Seq("id", "part"))(using ctx)
      t.rows shouldBe FileRows * NumFiles
    }
  }

  test("should fail an append by key that rewrites more rows than the limit") {
    val (rows, ctx) = incoming(ofEveryFile)
    exceedsLimit(_.appendTo("t", rows, keys = Seq("id", "part"))(using ctx))
  }

  test("should fail a merge that rewrites more rows than the limit") {
    val (rows, ctx) = incoming(ofEveryFile)
    val delete      = MergeClause(MergeKind.Matched, None, MergeAction.Delete, NoSpan)
    exceedsLimit(_.mergeInto("t", "t", rows, Seq("id", "part"), Seq(delete))(using ctx))
  }

  test("should fail a delete that rewrites more rows than the limit") {
    val (_, ctx) = relation(one)
    val cond     = ofEveryFile
      .map(i => Eq(name("id"), LongLiteral(i, i.toString, NoSpan), NoSpan): Expression)
      .reduce(Or(_, _, NoSpan))
    val input = Filter(TableRef(name("t"), NoSpan), cond, NoSpan)
    exceedsLimit(_.delete("t", input)(using ctx))
  }

  test("should fail a change of a column type that rewrites more rows than the limit") {
    exceedsLimit(_.alterTable("t", Seq(AlterOp.SetType("part", PType.Str))))
  }

  test("should count the rows once when a change of the columns reads them twice") {
    // The check of NOT NULL reads the rows, and so does the rewrite for the new column
    withTable(2 * Limit) { t =>
      t.rewriting
        .alterTable(
          "t",
          Seq(AlterOp.SetNotNull("s"), AlterOp.AddColumn(ColumnSpec("n", PType.Int64)))
        )
      t.rows shouldBe FileRows * NumFiles
    }
  }

  test("should count the queries of a write and the rows it holds as one query") {
    val pool    = MemoryPool()
    val ofWrite = pool.newQuery(limitBytes = 100L).forWrite
    ofWrite.reserve(60L)
    val query = ofWrite.queryOfWrite.get
    query.reserve(30L)
    pool.openQueries shouldBe 1
    // A query inside that one may fail without stopping the write
    query.queryOfWrite shouldBe None
    query.close()
    ofWrite.reservedBytes shouldBe 60L
    intercept[WvletLangException](ofWrite.queryOfWrite.get.reserve(50L)).statusCode shouldBe
      StatusCode.RESOURCE_EXHAUSTED
    ofWrite.close()
    pool.reservedBytes shouldBe 0L
  }

  test("should count only the rows of the files that an incremental change rewrites") {
    withTable(Limit) { t =>
      // The rows of the last file, after those of the others were read
      val last = (NumFiles.toLong * FileRows - 1 to NumFiles.toLong * FileRows - 1).map(rowOf)
      t.limited.applyChanges("t", spec.schema, Nil, last.map(_ -> 1L))
      t.rows shouldBe FileRows * NumFiles - 1
    }
    exceedsLimit(_.applyChanges("t", spec.schema, Nil, ofEveryFile.map(i => rowOf(i.toLong) -> 1L)))
  }

  test("should fail an append to a Parquet file with more rows than the limit") {
    withTable(Limit) { t =>
      val dir = Files.createTempDirectory("wvlet-write-memory-file")
      try
        val path = dir.resolve("t.parquet").toString
        DataFileWriter.write(path, spec.schema, Seq(batch(0L until NumFiles.toLong * FileRows)))
        val size       = Files.size(dir.resolve("t.parquet"))
        val (row, ctx) = relation(one)
        intercept[WvletLangException](t.limited.appendToFile(path, row)(using ctx))
          .statusCode shouldBe StatusCode.RESOURCE_EXHAUSTED
        Files.size(dir.resolve("t.parquet")) shouldBe size
        t.unlimited.appendToFile(path, row)(using ctx)
        ParquetSource("f", path).scan(ScanSpec()).map(_.size).sum shouldBe FileRows * NumFiles + 1
      finally
        FileSystem.deleteRecursively(IOPath.parse(dir.toString))
    }
  }

end WriteMemoryTest
