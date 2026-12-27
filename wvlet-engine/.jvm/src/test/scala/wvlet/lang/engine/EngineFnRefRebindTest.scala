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
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.uni.test.UniTest

/**
  * Every row function in the plans of spec/basic, TPC-H, and TPC-DS must be made again from its
  * [[wvlet.lang.engine.expr.FnRef]] into a function that returns DuckDB's rows, as a worker process
  * would make it. Only the kinds in [[EngineFnRefRebindTest.opaqueKinds]] may stay closures. Every
  * scanned source is opened again from its [[wvlet.lang.engine.catalog.SourceDescriptor]] too
  */
class EngineFnRefRebindTest extends UniTest:
  import EngineFnRefRebindTest.*

  private val rebind = RebindAccelerator()

  private val suites = Seq(
    "basic" -> EngineConformance("spec/basic", Nil, _ => (), accelerator = Some(rebind)),
    "tpch"  ->
      EngineConformance.tpch(OptimizerOptions(), declaredKeys = true, accelerator = Some(rebind)),
    "tpcds" -> EngineConformance.tpcds("spec/tpcds", accelerator = Some(rebind))
  )

  override def afterAll: Unit = suites.foreach(_._2.close())

  for
    (label, c) <- suites
    unit       <- c.units
  do
    val fileName = unit.sourceFile.fileName
    test(s"${label}:${fileName}") {
      if label == "basic" && EngineBasicSpecTest.knownGaps.contains(fileName) then
        ignore("Depends on DuckDB-specific catalogs, functions, or types")
      c.run(unit)
        .foreach { r =>
          if !r.matched && !r.skipped then
            fail(s"${r.name}: ${r.message}")
        }
    }

  // Lambdas over constant lists fold at plan time, so the spec queries reach none: a constant list
  // with a column's initial value keeps a bound lambda, and a list of unknown elements binds on first use.
  // DuckDB rejects the arrow lambdas its SQL would have, so each query gives its value per key
  private val lambdaQueries: Seq[(String, Long => Long)] = Seq(
    "list_reduce([1, 2, 3], lambda a, b: a + b, n)" -> (6 + _),
    "list_reduce([1, 2], lambda a, b: a + list_reduce([10, 20], lambda p, q: p * q, b), n)" ->
      (600 + _),
    "list_reduce(list_filter([n, n], lambda x: x > 2), lambda a, b: a + b, 0)" -> { n =>
      if n > 2 then
        2 * n
      else
        0
    },
    "list_reduce(zip_with([n], [n], lambda x, y: x * y), lambda a, b: a + b, 0)" -> (n => n * n),
    // An element of a list of mixed lists isn't typed at plan time: the lambda binds on first use
    "list_reduce([[n, 1], [[1], 1]][1], lambda a, b: a + b, 0)" -> (_ + 1)
  )

  test("should make lambdas over lists again") {
    val tpch     = suites.toMap.apply("tpch")
    val compiler = Compiler(
      CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv("."), dbType = DBType.Wvlet)
    )
    for (call, expected) <- lambdaQueries do
      val q         = s"select n, ${call} as s from (select n_nationkey as n from nation) as t"
      val unit      = CompilationUnit(SourceFile.fromString("q.sql", q))
      val result    = compiler.compileSingleUnit(unit)
      given Context = result.context
      val rel       = EngineTPCHBench.queryOf(unit).getOrElse(fail(s"No query in ${q}"))
      val rows      = tpch.engine.execute(GenSQL.expand(rel, summon[Context])).rows.toList
      rows.size shouldBe 25
      rows.foreach { r =>
        val n = r(0).asInstanceOf[Number].longValue
        r(1).asInstanceOf[Number].longValue shouldBe expected(n)
      }
    rebind.reboundEntries shouldContain "list_reduce_lambda"
    rebind.opaqueFunctions.exists(_.startsWith("dynamic_lambda: ")) shouldBe true
  }

  test("should make every row function again but the known opaque kinds") {
    debug(s"${rebind.reboundCount} row functions made again; opaque: ${rebind.opaqueFunctions}")
    rebind.reboundCount > 0 shouldBe true
    rebind.opaqueFunctions.filterNot(f => opaqueKinds.exists(k => f.startsWith(s"${k}: "))) shouldBe
      Set.empty
  }

  test("should open every scanned source again from its descriptor") {
    debug(s"${rebind.reopenedCount} sources opened again; without one: ${rebind.opaqueSources}")
    rebind.reopenedCount > 0 shouldBe true
    rebind.opaqueSources -- inMemorySources shouldBe Set.empty
  }

  test("should run every plan decoded from its fragment") {
    debug(s"${rebind.roundTripCount} plans decoded; local objects: ${rebind.localKinds}")
    rebind.roundTripCount > 0 shouldBe true
    rebind.localKinds -- localKinds shouldBe Set.empty
  }

end EngineFnRefRebindTest

object EngineFnRefRebindTest:
  /** Kinds of row functions that no registry entry makes yet. This list must only shrink */
  val opaqueKinds: Set[String] = Set("dynamic_lambda")

  /**
    * Sources of data held in one process (information_schema), read only where they are. This list
    * must only shrink
    */
  val inMemorySources: Set[String] = Set("MemTable")

  /**
    * Kinds of objects a plan fragment refers to in its own process: the sources above, shared CTEs
    * (read from another stage once plans are cut into stages), and lambdas bound on first use. This
    * list must only shrink
    */
  val localKinds: Set[String] =
    inMemorySources.map(s => s"source ${s}") ++ Set("shared CTE") ++
      opaqueKinds.map(k => s"function ${k}")
