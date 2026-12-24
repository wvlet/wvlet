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

import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.*
import wvlet.lang.engine.catalog.ParquetSource
import wvlet.lang.engine.catalog.ScanSpec
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.vector.FlatDoubles
import wvlet.lang.engine.vector.ObjVec
import wvlet.lang.model.plan.*
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Paths
import java.sql.Connection
import java.sql.DriverManager
import scala.util.Random

/**
  * Vector distances give DuckDB's results over generated vectors, inline and from Parquet, with
  * lists held flat (`flat_float_lists`) or boxed
  */
class EngineVectorDistanceTest extends UniTest:
  private val options  = OptimizerOptions().withValidatePlans(true)
  private val flat     = WvletEngine(optimizer = options)
  private val boxed    = flat.withOptimizer(options.withDisabled(Optimization.FlatFloatLists))
  private val compiler = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))

  private val functions = Seq(
    "list_distance",
    "list_inner_product",
    "list_cosine_similarity",
    "list_cosine_distance"
  )

  private def duckdb[A](body: Connection => A): A =
    Class.forName("org.duckdb.DuckDBDriver")
    val conn = DriverManager.getConnection("jdbc:duckdb:")
    try body(conn)
    finally conn.close()

  /** The rows of `sql` on DuckDB, over a table loaded from [[file]] */
  private def duckdbRows(conn: Connection, sql: String): Seq[Seq[Any]] =
    // DuckDB 2.0.1 fails on DOUBLE[] columns with NULL lists that it reads from Parquet directly
    conn.createStatement().execute(s"create table if not exists vectors as select * from '${file}'")
    val rs = conn.createStatement().executeQuery(sql.replace(s"'${file}'", "vectors"))
    val n  = rs.getMetaData.getColumnCount
    Iterator.continually(rs).takeWhile(_.next()).map(r => (1 to n).map(r.getObject(_))).toSeq

  private def run(e: WvletEngine, unit: CompilationUnit): Seq[Seq[Any]] =
    val r                                           = compiler.compileSingleUnit(unit)
    given ctx: Context                              = r.context
    def queryOf(p: ExecutionPlan): Option[Relation] =
      p match
        case ExecuteQuery(q: Relation) =>
          Some(q)
        case ExecuteTasks(ts) =>
          ts.iterator.flatMap(queryOf).nextOption()
        case _ =>
          None
    e.execute(queryOf(unit.executionPlan).get).rows.map(_.toList).toSeq

  private def sql(e: WvletEngine, q: String): Seq[Seq[Any]] = run(
    e,
    CompilationUnit.fromSqlString(q)
  )

  private def flow(e: WvletEngine, q: String): Seq[Seq[Any]] = run(
    e,
    CompilationUnit.fromWvletString(q)
  )

  private def close(a: Any, b: Any): Boolean =
    (a, b) match
      case (null, null) =>
        true
      case (x: Number, y: Number) =>
        val (p, q) = (x.doubleValue, y.doubleValue)
        p == q ||
        (p.isNaN && q.isNaN) ||
        math.abs(p - q) <= 1e-12 * math.max(1.0, math.max(math.abs(p), math.abs(q)))
      case _ =>
        a == b

  private def shouldBeClose(clue: String, got: Seq[Seq[Any]], want: Seq[Seq[Any]]): Unit =
    got.size shouldBe want.size
    got
      .zip(want)
      .foreach { (g, w) =>
        if g.size != w.size || !g.zip(w).forall(close(_, _)) then
          fail(s"${clue}: ${g} should be ${w}")
      }

  /**
    * 3000 vectors of 19 dimensions in row groups of 2048: `f` FLOAT[], `d` DOUBLE[], with NULL
    * vectors, zero vectors, and repeated vectors, which tie. `n` has NULL elements in some rows
    */
  private lazy val file: String =
    val dir = Paths.get("target/engine-test").toAbsolutePath
    Files.createDirectories(dir)
    val path = dir.resolve("vector_distance.parquet")
    Files.deleteIfExists(path)
    duckdb { conn =>
      val st = conn.createStatement()
      st.execute("select setseed(0.42)")
      st.execute(s"""copy (
           |  with v as (
           |    select id, id % 7 as tenant, list(random() * 2 - 1 order by k) as x
           |    from range(2900) r(id), range(19) s(k) group by id
           |  ), w as (
           |    select id, tenant, case
           |      when id % 101 = 0 then null
           |      when id % 211 = 0 then list_transform(x, lambda e: 0.0::double)
           |      else x end as x
           |    from v
           |    union all select id + 2900, tenant, x from v where id between 1 and 100
           |  )
           |  select id, tenant, x::float[] as f, x::double[] as d,
           |    case when id % 5 = 0 then list_append(x[2:], null) else x end::float[] as n
           |  from w order by id
           |) to '${path}' (format parquet, row_group_size 2048)""".stripMargin)
    }
    path.toString

  private def literal(xs: Seq[Double]): String = xs
    .map(_.toString)
    .mkString("[", ", ", "]::double[]")

  private val queryVector = literal {
    val r = Random(7)
    Seq.fill(19)(r.nextDouble() * 2 - 1)
  }

  test("agree with DuckDB on vectors of a Parquet file") {
    duckdb { conn =>
      for
        fn     <- functions
        column <- Seq("f", "d")
      do
        val q =
          s"select id, ${fn}(${column}::double[], ${queryVector}) as v from '${file}' order by id"
        val expected = duckdbRows(conn, q)
        expected.size shouldBe 3000
        shouldBeClose(s"${fn}(${column}) flat", sql(flat, q), expected)
        // The same digits, whichever way the lists are held
        sql(boxed, q).map(_.toString) shouldBe sql(flat, q).map(_.toString)
        // Two columns, FLOAT and DOUBLE
        val pairs =
          s"select ${fn}(a.f::double[], b.d) as v from '${file}' a join '${file}' b on a.id = b.id + 1 order by a.id"
        shouldBeClose(s"${fn} of pairs", sql(flat, pairs), duckdbRows(conn, pairs))
    }
  }

  test("find DuckDB's nearest rows, with ties and a filter") {
    duckdb { conn =>
      for
        fn     <- Seq("list_distance", "list_cosine_distance")
        filter <- Seq("true", "tenant = 3", "id % 500 = 1")
      do
        val q =
          s"select id from '${file}' where ${filter} and f is not null order by round(${fn}(f::double[], ${queryVector}), 9), id limit 10"
        val expected = duckdbRows(conn, q).map(_.toList.toString)
        expected.nonEmpty shouldBe true
        sql(flat, q).map(_.toString) shouldBe expected
        sql(boxed, q).map(_.toString) shouldBe expected
    }
  }

  test("agree with DuckDB on edge values") {
    val vectors = Seq(
      "NULL::double[]",
      "[]::double[]",
      "[0.0, 0.0]::double[]",
      "[-0.0, 1.0]::double[]",
      "[1, 2]",
      "[0.1, 0.2]",
      "[1e200, 2e200]::double[]",
      "[1e-200, 2e-200]::double[]",
      "['nan'::double, 1.0]",
      "['inf'::double, 1.0]",
      "[1.0, NULL]::double[]",
      "[1.0]::double[]"
    )
    duckdb { conn =>
      for
        fn <- functions
        a  <- vectors
        b  <- vectors
      do
        val q = s"select ${fn}(${a}, ${b}) as v"
        try
          val expected = duckdbRows(conn, q)
          shouldBeClose(q, sql(flat, q), expected)
        catch
          case _: java.sql.SQLException =>
            intercept[WvletLangException](sql(flat, q))
    }
  }

  test("explain wrong vectors") {
    def message(q: String): String = intercept[WvletLangException](sql(flat, q)).getMessage
    message("select list_distance([1.0, 2.0], [1.0])") shouldContain
      "euclidean_distance: vectors must have the same dimensions, but got 2 and 1"
    message("select list_distance([1.0, 2.0], [1.0, null])") shouldContain
      "the right vector contains a NULL element"
    message("select list_distance(['a'], ['b'])") shouldContain "needs lists of numbers"
    message("select list_distance(1, [1.0])") shouldContain "needs a list"
    message(s"select list_distance(n, ${queryVector}) from '${file}'") shouldContain
      "the left vector contains a NULL element"
  }

  test("hold lists of floats flat, equal to boxed lists") {
    val src                 = ParquetSource("t", file)
    val cols                = Some(Seq("f", "d", "n"))
    def lists(on: Boolean)  = src.scan(ScanSpec(cols, flatFloatLists = on)).toSeq
    def values(on: Boolean) = lists(on).flatMap(b =>
      (0 until b.size).map(i => Seq.tabulate(3)(b.column(_).get(i)))
    )
    val (flats, boxes) = (values(true), values(false))
    flats shouldBe boxes
    flats.map(_.hashCode) shouldBe boxes.map(_.hashCode)
    flats.head(1) shouldBe null
    flats(1).forall(_.isInstanceOf[FlatDoubles]) shouldBe true
    // A row with a NULL element is boxed
    flats(5)(2).isInstanceOf[FlatDoubles] shouldBe false
    boxes.flatten.exists(_.isInstanceOf[FlatDoubles]) shouldBe false
    // A few gathered rows don't hold the row group's array
    val few = lists(true).head.column(0).asInstanceOf[ObjVec].gather(Array(1, 2), 2)
    few.get(1).asInstanceOf[FlatDoubles].heldLength shouldBe 19
    // Nor do they when an earlier gather still shared it
    val some  = lists(true).head.column(0).asInstanceOf[ObjVec].gather((1 to 400).toArray, 400)
    val fewer = some.gather((1 to 90).toArray, 90)
    some.get(1).asInstanceOf[FlatDoubles].heldLength > 30000 shouldBe true
    fewer.get(1).asInstanceOf[FlatDoubles].heldLength shouldBe 19
    // Nor an aggregate's result
    val best = flow(
      flat,
      s"from '${file}' group by tenant agg f.max_by(id) as m, f.min_by(id) as n, f.first as f"
    )
    best
      .flatten
      .collect { case f: FlatDoubles =>
        f.heldLength
      }
      .distinct shouldBe Seq(19)
  }

  test("give the same rows for other operators over the lists") {
    Seq(
      s"from '${file}' where id < 20",
      s"from '${file}' where id < 400 group by f agg _.count as c, id.min as i order by i",
      s"from '${file}' as a join '${file}' as b on a.f = b.f where a.id < 50 select a.id, b.id as bid order by id, bid",
      s"from '${file}' where id < 30 select id, f.length as n, f.sort as s, f[1] as x, f.transform(v -> v * 2) as t",
      s"from '${file}' where id > 0 group by tenant agg f.max_by(id) as m, f.min_by(id) as n, f.to_array.size as c order by tenant",
      s"from '${file}' order by f, id limit 20"
    ).foreach { q =>
      val rows = flow(flat, q)
      rows.nonEmpty shouldBe true
      rows.map(_.toString) shouldBe flow(boxed, q).map(_.toString)
    }
  }

  test("rank by a stdlib distance in a flow") {
    val rows = flow(
      flat,
      s"""from '${file}'
         |where tenant = 1 and f is not null
         |add f.euclidean_distance(${queryVector.stripSuffix("::double[]")}) as distance
         |order by distance limit 3
         |select id, distance""".stripMargin
    )
    rows.size shouldBe 3
    val ds = rows.map(_(1).asInstanceOf[Double])
    ds shouldBe ds.sorted
  }

end EngineVectorDistanceTest
