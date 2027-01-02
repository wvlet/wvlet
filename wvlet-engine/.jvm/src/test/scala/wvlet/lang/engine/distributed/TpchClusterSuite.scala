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
package wvlet.lang.engine.distributed

import wvlet.lang.compiler.*
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.engine.EngineResult
import wvlet.lang.engine.EngineTPCHBench
import wvlet.lang.engine.WvletEngine
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.model.plan.Relation

/** Tests that run queries over the tables of `spec/tpch` */
trait TpchClusterSuite extends ClusterSuite:
  protected val compiler: Compiler = Compiler(
    CompilerOptions(sourceFolders = List("spec/tpch"), workEnv = WorkEnv("spec/tpch"))
  )

  /** An engine that reads the tables of `spec/tpch` */
  protected def tpchEngine(o: OptimizerOptions = OptimizerOptions()): WvletEngine =
    val e = WvletEngine(baseDir = "spec/tpch", optimizer = o)
    EngineTPCHBench
      .tables
      .foreach(t => e.catalog.registerParquet(t, s"spec/tpch/data/${t}.parquet"))
    e

  /** Runs `f` with the query of `spec/tpch/(name).wv`, expanded for the engine */
  protected def withQuery[A](name: String)(f: Context ?=> Relation => A): A =
    val unit = compiler
      .localCompilationUnits
      .find(_.sourceFile.fileName == s"${name}.wv")
      .getOrElse(fail(s"No query ${name} in spec/tpch"))
    withUnit(compiler, unit)(f)

  /** Runs `f` with the query of a SQL text over the tables, expanded for the engine */
  protected def withSql[A](sql: String)(f: Context ?=> Relation => A): A =
    withUnit(
      Compiler(
        CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv("spec/tpch"), dbType = DBType.Wvlet)
      ),
      CompilationUnit(SourceFile.fromString("q.sql", sql))
    )(f)

  private def withUnit[A](compiler: Compiler, unit: CompilationUnit)(
      f: Context ?=> Relation => A
  ): A =
    val result = compiler.compileSingleUnit(unit)
    result.reportAllErrors
    given Context = result.context
    f(GenSQL.expand(EngineTPCHBench.queryOf(unit).get, summon[Context]))

  protected def rows(r: EngineResult): Seq[String] = r.toExternalRows().map(_.mkString("|")).sorted

  /** The rows of a query of `spec/tpch`, sorted */
  protected def rows(e: WvletEngine, query: String): Seq[String] =
    withQuery(query)(q => rows(e.execute(q)))

end TpchClusterSuite
