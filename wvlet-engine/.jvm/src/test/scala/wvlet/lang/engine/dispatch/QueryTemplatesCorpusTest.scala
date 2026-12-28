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
package wvlet.lang.engine.dispatch

import wvlet.lang.api.v1.query.TemplateScope
import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.*
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.model.plan.Query
import wvlet.lang.model.plan.Relation
import wvlet.uni.test.UniTest

/** The templates of benchmark queries */
class QueryTemplatesCorpusTest extends UniTest:
  private def formOf(r: Relation): String = NormalForm().write(r)

  private def lastQueryOf(unit: CompilationUnit): Relation =
    var query = Option.empty[Relation]
    unit
      .resolvedPlan
      .traverseOnce { case q: Query =>
        query = Some(q)
      }
    query.get

  // The name and plan of each query of a folder, and the plan of the SQL generated from it, unless
  // it has a form for one engine that the SQL parser doesn't read, such as extract('year' from x)
  private def queriesOf(folder: String): Seq[(String, Relation, Option[Relation])] =
    val compiler = Compiler(
      CompilerOptions(sourceFolders = List(folder), workEnv = WorkEnv(folder))
    )
    def compiled(u: CompilationUnit): (Relation, Context) =
      val ctx = compiler.compileSingleUnit(u).context
      (GenSQL.expand(lastQueryOf(u), ctx), ctx)
    compiler
      .localCompilationUnits
      .toSeq
      .filter(_.sourceFile.fileName.matches("q\\d+\\.wv"))
      .sortBy(_.sourceFile.fileName)
      .map { u =>
        val (q, ctx) = compiled(u)
        val sql      = GenSQL.generateSQLFromRelation(q, addHeader = false)(using ctx).sql
        val fromSql  =
          try
            Some(compiled(CompilationUnit.fromSqlString(sql))._1)
          catch
            case e: WvletLangException if e.statusCode == StatusCode.SYNTAX_ERROR =>
              None
        (u.sourceFile.fileName, q, fromSql)
      }

  test("should give the queries of TPC-H and TPC-DS and their generated SQL one template each") {
    Seq(("spec/tpch", 22, 19), ("spec/tpcds", 99, 99)).foreach { (folder, size, readable) =>
      val queries = queriesOf(folder)
      queries.size shouldBe size
      queries.count(_._3.isDefined) shouldBe readable
      queries.filter((_, q, sql) => sql.exists(formOf(_) != formOf(q))).map(_._1) shouldBe Seq.empty
      queries
        .map((_, q, _) => QueryTemplates.of(q, TemplateScope("alice", "default"))._1)
        .distinct
        .size shouldBe size
    }
  }

end QueryTemplatesCorpusTest
