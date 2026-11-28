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
package wvlet.lang.engine

import wvlet.lang.compiler.*
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.engine.exec.*
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.model.plan.Relation
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.sql.DriverManager

/** Samples of a number of rows (`sample n`) over tables and a Parquet file of several row groups */
class EngineSampleRowsTest extends UniTest:
  private val conformance = EngineConformance.tpch(OptimizerOptions().withValidatePlans(true))
  private val engine      = conformance.engine
  private val compiler    = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))

  private val wholeScans = WvletEngine(
    engine.catalog,
    optimizer = OptimizerOptions().withDisabled(Optimization.SampleScanParts)
  )

  // 200K rows in 20 row groups
  private val dir  = Files.createTempDirectory("wvlet-sample")
  private val file = dir.resolve("ids.parquet").toString

  override def beforeAll: Unit =
    val c = DriverManager.getConnection("jdbc:duckdb:")
    try c
        .createStatement()
        .execute(
          s"copy (select i, 'name-' || (i % 1000) as name from range(200000) t(i)) to '${file}' (format parquet, row_group_size 10240)"
        )
    finally c.close()

  override def afterAll: Unit =
    conformance.close()
    Files.deleteIfExists(java.nio.file.Path.of(file))
    Files.deleteIfExists(dir)

  private def withQuery[A](query: String)(f: Context ?=> Relation => A): A =
    val unit      = CompilationUnit.fromWvletString(query)
    val r         = compiler.compileSingleUnit(unit)
    given Context = r.context
    val q         = EngineTPCHBench.queryOf(unit).getOrElse(fail(s"No query in ${query}"))
    f(GenSQL.expand(q, summon[Context]))

  private def rowsOf(query: String, e: WvletEngine = engine): Seq[Seq[Any]] =
    withQuery(query) { q =>
      e.execute(q).batches.flatMap(b => (0 until b.size).map(i => b.columns.map(_.get(i)).toSeq))
    }

  private def ids(query: String, e: WvletEngine = engine): Seq[Long] = rowsOf(query, e).map(
    _.head.toString.toLong
  )

  private def plan(query: String, e: WvletEngine = engine): Operator =
    withQuery(query)(e.physicalPlan(_))

  private def ops(op: Operator): Seq[Operator] = op +: (op.children ++ op.sharedInputs).flatMap(ops)

  private def sampleOf(op: Operator): SampleOp = ops(op)
    .collectFirst { case s: SampleOp =>
      s
    }
    .getOrElse(fail(s"No sample in ${op.explain()}"))

  test("should draw rows from the whole table") {
    val rows = ids(s"from '${file}' sample 100 select i")
    rows.size shouldBe 100
    rows shouldBe rows.distinct.sorted
    // The chance that one half holds fewer than 20 of 100 uniform rows is under 1e-9
    (rows.count(_ < 100000) >= 20) shouldBe true
    (rows.count(_ >= 100000) >= 20) shouldBe true
  }

  test("should sample with every method given a row count") {
    val rows = ids("from orders sample reservoir(7) select o_orderkey")
    rows.size shouldBe 7
    (rows == ids("from orders limit 7 select o_orderkey")) shouldBe false
    ids("from orders sample system(7) select o_orderkey").size shouldBe 7
    ids("from orders sample bernoulli(7) select o_orderkey").size shouldBe 7
  }

  test("should return the same rows in every run") {
    val query = s"from '${file}' where i % 3 = 0 sample 50"
    val rows  = rowsOf(query)
    rows.size shouldBe 50
    (0 until 5).foreach(_ => rowsOf(query) shouldBe rows)
  }

  test("should return a table of at most that many rows whole") {
    ids("from nation sample 25 select n_nationkey") shouldBe (0L until 25L)
    ids("from nation sample 1000 select n_nationkey") shouldBe (0L until 25L)
    ids("from nation sample 0 select n_nationkey") shouldBe Nil
    ids(s"from '${file}' sample 300000 select i").size shouldBe 200000
    ids(s"from '${file}' sample 0 select i") shouldBe Nil
  }

  test("should draw other rows in another sample of the query") {
    val rows = ids(s"""from { from '${file}' sample 20 select i }
         |concat { from '${file}' sample 20 select i }""".stripMargin)
    rows.size shouldBe 40
    (rows.distinct.size > 20) shouldBe true
  }

  test("should give every reader of a relation the same rows") {
    val both = rowsOf(s"""with s as { from '${file}' sample 20 select i }
         |from s as a
         |join s as b on a.i = b.i
         |select a.i as i""".stripMargin)
    both.size shouldBe 20
  }

  test("should filter and limit the sampled rows, not the rows sampled from") {
    val rows = ids(s"from '${file}' sample 50 select i")
    ids(s"from '${file}' sample 50 where i < 100000 select i") shouldBe rows.filter(_ < 100000)
    ids(s"from '${file}' sample 50 select i limit 10") shouldBe rows.take(10)
    rowsOf(s"from '${file}' sample 50 agg _.count as n").head.head.toString shouldBe "50"
  }

  test("should keep runtime join filters above a sample") {
    // The build keeps 1 of 1000 keys: a filter below the sample would leave it 50 such rows
    val n =
      rowsOf(s"""from { from '${file}' sample 50 } as s
         |join { from '${file}' where i < 200 } as b on s.i = b.i
         |select s.i as i""".stripMargin).size
    (n < 10) shouldBe true
  }

  test("should keep the rows' other columns together") {
    rowsOf(s"from '${file}' sample 500").foreach { r =>
      r(1).toString shouldBe s"name-${r(0).toString.toLong % 1000}"
    }
  }

  test("should read only the scan parts holding sampled rows, with the same rows") {
    Seq(
      s"from '${file}' sample 3",
      s"from '${file}' sample 5000",
      s"from '${file}' sample 3 select i",
      s"from '${file}' select name, i + 1 as j sample 10",
      s"from '${file}' sample 1000000",
      s"from '${file}' sample 0"
    ).foreach { query =>
      val op = plan(query)
      val b  =
        try op.drain()
        finally op.close()
      val s = sampleOf(op)
      s.readsParts shouldBe true
      rowsOf(query) shouldBe rowsOf(query, wholeScans)
      sampleOf(plan(query, wholeScans)).parts shouldBe None
    }
  }

  test("should read parts of only the row groups drawn from") {
    val op     = plan(s"from '${file}' sample 3")
    val source = sampleOf(op).parts.get.source
    source.open() shouldBe true
    val splits = source.scanSplits(source.scan.spec).get
    (splits.parts.size <= 3) shouldBe true
    splits.rows.sum shouldBe 3L
    splits.close()
    op.close()
  }

  test("should read every part of a filtered scan, in parallel") {
    val op = plan(s"from '${file}' where i >= 100000 sample 3")
    val s  = sampleOf(op)
    s.parts shouldBe None
    s.child shouldMatch { case _: MorselOp =>
    }
    op.close()
    ids(s"from '${file}' where i >= 100000 sample 1000000 select i").size shouldBe 100000
  }

  test("should return as many rows as DuckDB") {
    Seq("from lineitem sample 10", "from nation sample 100", "from orders sample reservoir(3)")
      .foreach { query =>
        val unit      = CompilationUnit.fromWvletString(query)
        val r         = compiler.compileSingleUnit(unit)
        given Context = r.context
        conformance.assertMatches(query, EngineTPCHBench.queryOf(unit).get, engine)
      }
  }

end EngineSampleRowsTest
