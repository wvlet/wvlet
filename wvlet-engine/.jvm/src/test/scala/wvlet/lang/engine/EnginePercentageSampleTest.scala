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

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.*
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.engine.exec.*
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.model.plan.Relation
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.sql.DriverManager

/** Percentage samples (`sample p%`) over tables and a Parquet file of several row groups */
class EnginePercentageSampleTest extends UniTest:
  private val conformance = EngineConformance.tpch(OptimizerOptions().withValidatePlans(true))
  private val engine      = conformance.engine
  private val compiler    = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))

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

  /** Whether n draws of probability p kept a plausible number of rows (within 6 sigma) */
  private def plausible(kept: Int, n: Int, p: Double): Boolean =
    math.abs(kept - n * p) <= 6 * math.sqrt(n * p * (1 - p))

  private val sampled = s"model m = { from '${file}' sample 10% select i }\n"

  test("should keep about the percentage of the rows, spread over the table") {
    Seq(1.0, 10.0, 50.5, 99.0).foreach { p =>
      val rows = ids(s"from '${file}' sample ${p}% select i")
      rows shouldBe rows.distinct.sorted
      plausible(rows.size, 200000, p / 100) shouldBe true
      plausible(rows.count(_ < 100000), 100000, p / 100) shouldBe true
    }
  }

  test("should keep no row at 0% and every row at 100%") {
    ids(s"from '${file}' sample 0% select i") shouldBe Nil
    ids(s"from '${file}' sample 100% select i").size shouldBe 200000
  }

  test("should return the same rows in every run, in parallel") {
    val query = s"from '${file}' where i % 3 = 0 sample 10%"
    val rows  = rowsOf(query)
    (0 until 5).foreach(_ => rowsOf(query) shouldBe rows)
    ops(plan(s"from '${file}' sample 10% agg _.count as n")).exists {
      case m: MorselOp =>
        ops(m.children.head).exists(_.isInstanceOf[PercentageSampleOp])
      case _ =>
        false
    } shouldBe true
  }

  test("should keep the same rows for every method") {
    val rows = ids(s"from '${file}' sample 10% select i")
    Seq("bernoulli", "system", "reservoir").foreach { m =>
      ids(s"from '${file}' sample ${m}(10%) select i") shouldBe rows
    }
    ids(s"from '${file}' sample 10.0% select i") shouldBe rows
  }

  test("should draw other rows in another sample of the query") {
    Seq(s"'${file}'", "orders").foreach { t =>
      val key =
        if t == "orders" then
          "o_orderkey"
        else
          "i"
      val all  = ids(s"from ${t} select ${key}").size
      val both = ids(s"""from { from ${t} sample 10% select ${key} as k } as a
           |join { from ${t} sample 10% select ${key} as k } as b on a.k = b.k
           |select a.k as k""".stripMargin)
      plausible(both.size, all, 0.01) shouldBe true
    }
  }

  test("should draw each input of a union on its own") {
    val rows = ids(s"from { from '${file}' concat { from '${file}' } } sample 10% select i")
    plausible(rows.size, 400000, 0.1) shouldBe true
    // Kept from both inputs
    plausible(rows.size - rows.distinct.size, 200000, 0.01) shouldBe true
  }

  test("should give every reader of a model or a CTE the same rows") {
    val n = ids(s"from '${file}' sample 10% select i").size
    ids(s"${sampled}from m as a join m as b on a.i = b.i select a.i as i").size shouldBe n
    ids(s"""with s as { from '${file}' sample 10% select i }
         |from s as a join s as b on a.i = b.i select a.i as i""".stripMargin).size shouldBe n
    // Readers of different shapes
    ids(s"""${sampled}from { from m select i + 0 as i } as a
         |join { from m group by i agg _.count as c } as b on a.i = b.i
         |select a.i as i""".stripMargin).size shouldBe n
  }

  test("should give a reader under an unnest the same rows") {
    val rows = ids(s"${sampled}from m select i")
    val un   = ids(s"${sampled}from m cross join unnest([1, 2]) as t(x) where x = 1 select i")
    un.sorted shouldBe rows
  }

  test("should give a reader under an as-of join the same rows") {
    val rows = ids(s"${sampled}from m select i")
    val asof =
      s"""${sampled}from m as a
         |asof join { from '${file}' where i = 0 select i as j } as b on a.i >= b.j
         |select a.i as i""".stripMargin
    ops(plan(asof)).exists(_.isInstanceOf[AsOfJoinOp]) shouldBe true
    ids(asof).sorted shouldBe rows
  }

  test("should sample above a join whose build spills") {
    val spilling = WvletEngine(engine.catalog, spillThreshold = Some(1L << 20))
    val before   = JoinSpill.splitTails.get()
    Seq("", "right ", "full ").foreach { kind =>
      val rows = ids(
        s"""from '${file}' as a ${kind}join { from '${file}' select i as j, name as m } as b
           |on a.i = b.j sample 10% select j""".stripMargin,
        spilling
      )
      rows.distinct.size shouldBe rows.size
      plausible(rows.size, 200000, 0.1) shouldBe true
    }
    (JoinSpill.splitTails.get() > before) shouldBe true
  }

  test("should give readers of one in-memory batch the same rows next to a large build") {
    val mem = "model s = { from lineitem sample 50% select l_orderkey as k, l_linenumber as l }\n"
    val n   = rowsOf(s"${mem}from s").size
    rowsOf(s"""${mem}from s as a join s as b on a.k = b.k and a.l = b.l
         |join { from '${file}' } as f on a.k % 7 = f.i
         |select a.k as k""".stripMargin).size shouldBe n
  }

  test("should sample the unmatched rows of outer joins") {
    val join =
      s"from { from nation } as n right join { from '${file}' } as f on n.n_nationkey = f.i"
    val query = s"${join} sample 10% select i"
    val rows  = ids(query)
    plausible(rows.size, 200000, 0.1) shouldBe true
    ids(query).sorted shouldBe rows.sorted
    val full =
      s"from { from '${file}' where i < 150000 select i } as a full join { from '${file}' where i >= 100000 select i as j } as b on a.i = b.j sample 10% agg _.count as n"
    plausible(ids(full).head.toInt, 200000, 0.1) shouldBe true
  }

  test("should sample above an aggregation") {
    val n = ids(s"from '${file}' group by i agg _.count as c sample 10% select i")
    plausible(n.size, 200000, 0.1) shouldBe true
  }

  test("should filter the sampled rows, not the rows sampled from") {
    val rows = ids(s"from '${file}' sample 10% select i")
    ids(s"from '${file}' sample 10% where i < 5000 select i") shouldBe rows.filter(_ < 5000)
    ids(s"from '${file}' sample 10% select i limit 10") shouldBe rows.take(10)
    rowsOf(s"from '${file}' sample 10%").foreach { r =>
      r(1).toString shouldBe s"name-${r(0).toString.toLong % 1000}"
    }
  }

  test("should reject a percentage outside 0 to 100") {
    Seq("150%", "100.5%").foreach { p =>
      val e = intercept[WvletLangException](ids(s"from '${file}' sample ${p} select i"))
      e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    }
  }

  private def sql(size: String): Int =
    val unit = CompilationUnit.fromSqlString(
      s"select l_orderkey from lineitem tablesample bernoulli (${size})"
    )
    val r         = compiler.compileSingleUnit(unit)
    given Context = r.context
    val q         = EngineTPCHBench.queryOf(unit).getOrElse(fail(s"No query for ${size}"))
    engine.execute(GenSQL.expand(q, summon[Context])).batches.map(_.size).sum

  test("should sample by a constant percentage expression") {
    val all = rowsOf("from lineitem").size
    plausible(sql("(50 + 25)"), all, 0.75) shouldBe true
    plausible(sql("(100 - 10)"), all, 0.9) shouldBe true
    plausible(sql("decimal '12'"), all, 0.12) shouldBe true
  }

  test("should reject percentage expressions that are not a constant of 0 to 100") {
    Seq("(50 + 75)", "(0 - 1)", "cast(null as double)", "random()", "(l_orderkey + 1)").foreach {
      size =>
        val e = intercept[WvletLangException](sql(size))
        e.statusCode shouldBe StatusCode.INVALID_ARGUMENT
    }
  }

end EnginePercentageSampleTest
