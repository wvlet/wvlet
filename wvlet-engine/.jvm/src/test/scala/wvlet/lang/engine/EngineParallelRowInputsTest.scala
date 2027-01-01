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
import wvlet.lang.engine.expr.ColRef
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.plan.Parallelizer
import wvlet.lang.engine.udf.UserFunction
import wvlet.lang.engine.udf.UserTableFunctionOp
import wvlet.lang.engine.vector.*
import wvlet.lang.model.plan.Relation
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.sql.DriverManager

/**
  * The inputs of an unnest and an ASOF join run in parallel and can spill (`parallel_row_inputs`)
  */
class EngineParallelRowInputsTest extends UniTest:
  private val conformance = EngineConformance.tpch(OptimizerOptions().withValidatePlans(true))
  private val engine      = conformance.engine
  private val compiler    = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))

  // 200K rows in 20 row groups
  private val dir  = Files.createTempDirectory("wvlet-row-inputs")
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

  private def morsels(op: Operator): Int = ops(op).count(_.isInstanceOf[MorselOp])

  private val off = WvletEngine(
    engine.catalog,
    optimizer = OptimizerOptions().withDisabled(Optimization.ParallelRowInputs)
  )

  private val queries = Seq(
    s"from '${file}' where i % 7 = 0 cross join unnest([i, i + 1]) as t(x) select x, name",
    s"from { from '${file}' group by name agg array_agg(i) as xs } cross join unnest(xs) as t(x) select x, name",
    s"""from '${file}' as a asof join { from '${file}' where i % 10 = 0 select i as j } as b
       |on a.i >= b.j select a.i as i, b.j as j""".stripMargin
  )

  test("should read the input in parallel, with the same rows") {
    queries.foreach { q =>
      (q, morsels(plan(q)) > 0, morsels(plan(q, off))) shouldBe (q, true, 0)
      rowsOf(q).sortBy(_.toString) shouldBe rowsOf(q, off).sortBy(_.toString)
    }
  }

  /** Runs each task when it is submitted, but plans as if tasks ran four at a time */
  private object FourAtATime extends TaskRunner:
    def parallelism: Int                               = 4
    def submit[A](task: () => A): TaskRunner.Handle[A] = TaskRunner.Sequential.submit(task)

  test("should read the input of a table function in parallel") {
    val twice =
      UserFunction.tableRows("twice", Seq("x" -> "long"), Seq("y" -> "long"))(args =>
        Seq(IndexedSeq(args(0)), IndexedSeq(args(0)))
      )
    val sequential = WvletEngine(
      engine.catalog,
      optimizer = OptimizerOptions().withDisabled(Optimization.Parallelize)
    )
    def call: Operator =
      val scan = plan(s"from '${file}' select i", sequential)
      UserTableFunctionOp(
        scan,
        twice,
        IndexedSeq(ColRef(0, scan.schema(0).ptype, "i")),
        Schema(scan.schema.fields :+ Field("y", PType.Int64))
      )
    def rows(op: Operator): Seq[Any] =
      try op.drain().flatMap(b => (0 until b.size).map(b.columns(1).get(_))).toSeq
      finally op.close()
    val parallel = Parallelizer(call, FourAtATime)
    morsels(parallel) shouldBe 1
    morsels(
      Parallelizer(
        call,
        FourAtATime,
        OptimizerOptions().withDisabled(Optimization.ParallelRowInputs)
      )
    ) shouldBe 0
    rows(parallel) shouldBe rows(call)
  }

  test("should keep the order of the input") {
    val q = queries.head
    rowsOf(q) shouldBe rowsOf(q, off)
  }

  test("should spill an aggregation below an unnest") {
    val q =
      s"from { from '${file}' group by i agg array_agg(name) as xs } cross join unnest(xs) as t(x) select i"
    val spilling = WvletEngine(engine.catalog, spillThreshold = Some(256L * 1024))
    val before   = AggSpill.filesWritten.get()
    ids(q, spilling).sorted shouldBe (0L until 200000L)
    (AggSpill.filesWritten.get() > before) shouldBe true
  }

end EngineParallelRowInputsTest
