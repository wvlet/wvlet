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
import wvlet.lang.engine.catalog.TableSource
import wvlet.lang.engine.plan.*
import wvlet.lang.engine.runtime.*
import wvlet.lang.model.plan.RawSQL
import wvlet.lang.model.plan.Relation
import wvlet.uni.test.UniTest

/** Compiles the queries of a test, and explains them on an engine */
trait QueryPlans:
  this: UniTest =>

  /** A compiler without a project, which knows no table */
  protected lazy val compiler: Compiler = Compiler(
    CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv("."))
  )

  /** Runs `f` with the query of a flow text, its models and vals expanded */
  protected def withFlow[A](query: String)(f: Context ?=> Relation => A): A =
    withUnit(CompilationUnit.fromWvletString(query))(f)

  /** Runs `f` with the query of a SQL text, its models and vals expanded */
  protected def withSql[A](query: String)(f: Context ?=> Relation => A): A =
    withUnit(CompilationUnit.fromSqlString(query))(f)

  protected def withUnit[A](unit: CompilationUnit)(f: Context ?=> Relation => A): A =
    withUnexpanded(unit)(q => f(GenSQL.expand(q, summon[Context])))

  /** As `withFlow`, with the query as the compiler leaves it */
  protected def withUnexpandedFlow[A](query: String)(f: Context ?=> Relation => A): A =
    withUnexpanded(CompilationUnit.fromWvletString(query))(f)

  /** As `withSql`, with the query as the compiler leaves it */
  protected def withUnexpandedSql[A](query: String)(f: Context ?=> Relation => A): A =
    withUnexpanded(CompilationUnit.fromSqlString(query))(f)

  protected def withUnexpanded[A](unit: CompilationUnit)(f: Context ?=> Relation => A): A =
    val r         = compiler.compileSingleUnit(unit)
    given Context = r.context
    val q         = BenchmarkQueries
      .queryOf(unit)
      .getOrElse {
        r.reportAllErrors
        fail(s"No query in ${unit.sourceFile.getContentAsString}")
      }
    f(q)

  protected def explainFlow(e: WvletEngine, query: String): String =
    withFlow(query)(explained(e, _))

  protected def explainSql(e: WvletEngine, query: String): String = withSql(query)(explained(e, _))

  private def explained(e: WvletEngine, q: Relation)(using Context): String =
    val plan = e.explain(q)
    debug(plan)
    plan

  /** The plan as the binder builds it, before the passes */
  protected def bind(e: WvletEngine, options: OptimizerOptions, q: Relation)(using
      Context
  ): RuntimePlan = RuntimeBinder(Planner(e.catalog, NoSources, options)).bind(q)

end QueryPlans

/** Resolves no table, file, or SQL text, for plans of registered tables only */
object NoSources extends SourceResolver:
  override def tableSource(name: String, fullName: String): Option[TableSource] = None
  override def fileSource(path: String): Option[TableSource]                    = None
  override def parseSql(r: RawSQL): Relation = throw IllegalStateException("No SQL")
