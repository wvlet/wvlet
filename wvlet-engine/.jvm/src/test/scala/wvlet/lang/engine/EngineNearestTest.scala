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
import wvlet.lang.engine.catalog.lstore.LogWarehouse
import wvlet.lang.engine.distributed.ClusterAccelerator
import wvlet.lang.engine.distributed.ClusterOptions
import wvlet.lang.engine.distributed.LocalCluster
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.model.plan.Relation
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Paths
import java.sql.DriverManager

/**
  * `nearest` returns DuckDB's rows of a sort by distance over Parquet files of several row groups,
  * on one thread, in parallel, and on a cluster
  */
class EngineNearestTest extends UniTest:
  private val options  = OptimizerOptions().withValidatePlans(true)
  private val engine   = WvletEngine(optimizer = options)
  private val compiler = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))

  private val Dim = 8

  /**
    * Four files of 10000 rows in row groups of 2048. Coordinates are small integers, so that many
    * rows tie; some vectors are NULL and some all zeros. `n` is the order of the rows
    */
  private lazy val dir: String =
    val d = Paths.get("target/engine-test/nearest").toAbsolutePath
    Files.createDirectories(d)
    duckdb { rows =>
      for f <- 0 until 4 do
        val path = d.resolve(s"part-${f}.parquet")
        Files.deleteIfExists(path)
        rows(s"""copy (
             |  select ${f} * 10000 + id as n, id % 10 as tenant,
             |    case when id % 97 = 0 then null
             |      when id % 89 = 0 then list_transform(range(${Dim}), lambda k: 0.0)
             |      else list_transform(range(${Dim}), lambda k: hash(${f}, id, k) % 5 - 2.0)
             |    end::float[] as v
             |  from range(10000) r(id) order by id
             |) to '${path}' (format parquet, row_group_size 2048)""".stripMargin)
    }
    d.toString

  private def duckdb[A](body: (String => Seq[Seq[Any]]) => A): A =
    Class.forName("org.duckdb.DuckDBDriver")
    val conn = DriverManager.getConnection("jdbc:duckdb:")
    try body { sql =>
        val st = conn.createStatement()
        if st.execute(sql) then
          val rs = st.getResultSet
          val n  = rs.getMetaData.getColumnCount
          Iterator.continually(rs).takeWhile(_.next()).map(r => (1 to n).map(r.getObject(_))).toSeq
        else
          Nil
      }
    finally conn.close()

  private def queryOf(query: String): (Relation, Context) =
    val unit = CompilationUnit.fromWvletString(query)
    val r    = compiler.compileSingleUnit(unit)
    if r.hasFailures then
      throw r.failureException
    given Context = r.context
    (GenSQL.expand(EngineTPCHBench.queryOf(unit).get, r.context), r.context)

  private def run(e: WvletEngine, query: String): Seq[String] =
    val (q, ctx)  = queryOf(query)
    given Context = ctx
    e.execute(q).rows.map(_.mkString(",")).toSeq

  private val query = Seq(1.0, -2.0, 0.0, 2.0, 1.0, 0.0, -1.0, 1.0)

  // The metric, and the same distance on DuckDB
  private val metrics = Seq(
    "cosine"        -> "list_cosine_distance",
    "euclidean"     -> "list_distance",
    "inner_product" -> "-list_inner_product"
  )

  test("return the rows of DuckDB's sort by distance, ties in the order of the input") {
    val onThread = engine.withOptimizer(options.withDisabled(Optimization.ParallelNearest))
    duckdb { rows =>
      rows(s"create table t as select * from '${dir}/*.parquet'")
      for
        (metric, fn) <- metrics
        filter       <- Seq("true", "tenant = 3", "n % 5000 = 1", "n < 0")
        k            <- Seq(1, 10, 5000)
      do
        // Rounded, as the last digits may differ, which would order ties
        val expected = rows(s"""select n from t where ${filter} and v is not null
             |order by round(${fn}(v::double[], ${query.mkString("[", ",", "]")}::double[]), 9), n
             |limit ${k}""".stripMargin).map(_.mkString(","))
        val q =
          s"""from '${dir}/*.parquet'
             |where ${filter}
             |apply nearest(v, ${query.mkString("[", ", ", "]")}, ${k}, metric = '${metric}')
             |select n""".stripMargin
        val found = run(engine, q)
        // The same rows on every run, and without tasks
        run(engine, q) shouldBe found
        run(onThread, q) shouldBe found
        if metric != "cosine" then
          found shouldBe expected
        else
          // Equal angles differ in the last digits, which orders them: compare the distances
          val want = rows(s"""select ${fn}(v::double[], ${query.mkString("[", ",", "]")}::double[])
               |from t where ${filter} and v is not null order by 1 limit ${k}""".stripMargin)
          val got = run(engine, q.replace("select n", "select distance"))
          got.size shouldBe want.size
          got
            .map(_.toDouble)
            .zip(want.map(_.head.asInstanceOf[Number].doubleValue))
            .filterNot((a, b) => math.abs(a - b) < 1e-12 || (a.isNaN && b.isNaN)) shouldBe Nil
      end for
    }
  }

  test("return the distances of a sort by cosine distance") {
    val near = run(
      engine,
      s"from '${dir}/*.parquet'\napply nearest(v, ${query.mkString(
          "[",
          ", ",
          "]"
        )}, 500)\nselect distance"
    )
    val sorted = run(
      engine,
      s"""from '${dir}/*.parquet'
         |where v is not null
         |select v.cosine_distance(${query.mkString("[", ", ", "]")}) as distance
         |order by distance
         |limit 500""".stripMargin
    )
    near shouldBe sorted
  }

  test("search in the tasks of the scan") {
    val (q, ctx) = queryOf(
      s"from '${dir}/*.parquet'\napply nearest(v, [1.0, 0, 0, 0, 0, 0, 0, 0], 3)"
    )
    given Context = ctx
    val plan      = engine.explain(q)
    debug(plan)
    plan shouldContain "Morsel["
    plan shouldContain "Nearest(k=3, cosine, 8 dimensions)"
  }

  test("return the nearest rows on a cluster, the same on every run") {
    checkOnCluster(query.mkString("[", ", ", "]"))
  }

  test("take the query vector from a query, on a cluster too") {
    val vector          = s"(from '${dir}/*.parquet' where n = 12345 select v)"
    def like(q: String) =
      s"""from '${dir}/*.parquet'
         |apply nearest(v, ${q}, 50, metric = 'euclidean')
         |select n, distance""".stripMargin
    val literal = run(engine, s"from '${dir}/*.parquet' where n = 12345 select v")
      .head
      .replaceAll("[^-0-9.,]", "")
    val found = run(engine, like(vector))
    found shouldBe run(engine, like(s"[${literal}]"))
    found.exists(_.startsWith("12345,0.0")) shouldBe true
    checkOnCluster(vector)
  }

  private def checkOnCluster(vector: String): Unit =
    val (q, ctx) = queryOf(s"""from '${dir}/*.parquet'
         |where tenant != 2
         |apply nearest(v, ${vector}, 20, metric = 'euclidean')
         |select distance, n""".stripMargin)
    given Context            = ctx
    def rows(e: WvletEngine) = e.execute(q).rows.map(_.toList).toSeq
    // Which rows of the last distance are returned depends on the tasks: compare the others
    def nearer(rows: Seq[Seq[Any]]) = rows.filter(_.head != rows.last.head).toSet
    val local                       = rows(engine)
    for off <- Seq(Nil, Seq(Optimization.DistributedPartialLimits)) do
      val e = engine.withOptimizer(options.withDisabled(off*))
      val c = LocalCluster(e, ClusterOptions().withWorkers(2).withTasks(4))
      try
        val plan = c.prepare(e.runtimePlan(q)).explain
        debug(plan)
        plan shouldContain "Nearest("
        val found = rows(e.withAccelerator(ClusterAccelerator(c)))
        found.map(_.head) shouldBe local.map(_.head)
        nearer(found) shouldBe nearer(local)
        rows(e.withAccelerator(ClusterAccelerator(c))) shouldBe found
      finally
        c.close()

end EngineNearestTest
