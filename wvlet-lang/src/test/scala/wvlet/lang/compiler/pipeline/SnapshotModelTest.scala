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
package wvlet.lang.compiler.pipeline

import wvlet.lang.api.StatusCode
import wvlet.lang.api.WvletLangException
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.Symbol
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.codegen.GenSQL
import wvlet.lang.model.plan.ModelDef
import wvlet.uni.test.UniTest

class SnapshotModelTest extends UniTest:

  private val key = "type user_key = { id: int primary key }\n"

  private def saveSQL(models: String, dbType: DBType = DBType.DuckDB): List[String] =
    val unit   = CompilationUnit.fromWvletString(key + models)
    val result = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = dbType))
      .compileSingleUnit(unit)
    result.failureReport.values.headOption.foreach(e => throw e)
    given ctx: wvlet.lang.compiler.Context = result
      .context
      .withCompilationUnit(unit)
      .newContext(Symbol.NoSymbol)
    val defs = List.newBuilder[ModelDef]
    unit
      .resolvedPlan
      .traverse { case m: ModelDef =>
        defs += m
      }
    val graph = ModelBuildPlanner.graph(defs.result())
    graph
      .models
      .flatMap(m => GenSQL.generateSaveSQL(ModelBuildPlanner.saveStatement(m, graph), ctx))

  private def error(models: String, dbType: DBType = DBType.DuckDB): WvletLangException =
    intercept[WvletLangException](saveSQL(models, dbType))

  private val rows = "from [[1, 'a']] as t(id, name)"

  test("create the table and merge the changes by key and start time") {
    val sql = saveSQL(s"model h extends user_key with { materialized: 'snapshot' } = { ${rows} }")
    sql.size shouldBe 2
    sql(0) shouldContain "create table h"
    sql(1) shouldContain "merge into h"
    sql(1) shouldContain """t."id" = n."id" and t.valid_from = n.valid_from"""
    sql(1) shouldContain """s."name" is distinct from l."name""""
  }

  test("give the readers of a snapshot its validity columns") {
    val sql = saveSQL(s"""model h extends user_key with { materialized: 'snapshot' } = { ${rows} }
         |model current_h with { materialized: 'table' } = {
         |  from h
         |  where valid_to is null
         |  select id, valid_from
         |}""".stripMargin)
    sql.last shouldContain "valid_to is null"
    sql.last shouldContain "from h"
  }

  test("reject invalid snapshot models at compile time") {
    def snapshot(config: String, query: String = rows) =
      s"model h extends user_key with { materialized: 'snapshot'${config} } = { ${query} }"
    for (model, message) <- List(
        s"model h with { materialized: 'snapshot' } = { ${rows} }" -> "needs a key",
        snapshot(", updated_at: changed_at")                       -> "no column changed_at",
        snapshot(", compare: [name, age]")                         -> "no column age",
        snapshot(", updated_at: name, compare: name")              -> "Keep one",
        snapshot(", deleted_rows: 'drop'")                         -> "Use 'close' or 'ignore'",
        snapshot("", s"${rows} add 1 as valid_to")                 -> "Rename it",
        s"model h with { materialized: 'table', compare: name } = { ${rows} }" ->
          "applies only to materialized: 'snapshot'"
      )
    do
      val e = error(model)
      e.statusCode shouldBe StatusCode.INVALID_MODEL_CONFIG
      e.getMessage shouldContain message
  }

  test("find the key columns behind select *") {
    val source = "model c = { from [[1, 'a']] as t(id, name) select * }\n"
    for kind <- List("table", "incremental", "snapshot") do
      saveSQL(
        s"${source}model h extends user_key with { materialized: '${kind}' } = { from c select * }"
      )
      val e = error(
        s"${source}model h extends user_key with { materialized: '${kind}' } = { from c select name | select * }"
      )
      e.getMessage shouldContain "no column id"
    error(
      s"${source}model h extends user_key with { materialized: 'snapshot', updated_at: at } = { from c select * }"
    ).getMessage shouldContain "no column at (columns: id, name)"
    // Only the columns that the query really gives
    val old = "model o = { from [[1, 2]] as t(id, valid_from) select * }\n"
    for query <- List(
        "from c join o on c.id = o.id select c.*",
        "from o select * | exclude valid_from",
        "from o select * | rename valid_from as since"
      )
    do
      saveSQL(
        s"${source}${old}model h extends user_key with { materialized: 'snapshot' } = { ${query} }"
      )
    error(s"${old}model h extends user_key with { materialized: 'snapshot' } = { from o select * }")
      .getMessage shouldContain "Rename it"
  }

  test("name the engines that keep snapshots on another engine") {
    for dbType <- List(DBType.Trino, DBType.Snowflake) do
      val e = error(
        s"model h extends user_key with { materialized: 'snapshot' } = { ${rows} }",
        dbType
      )
      e.statusCode shouldBe StatusCode.NOT_IMPLEMENTED
      e.getMessage shouldContain "Build it on the wvlet engine or DuckDB"
  }

end SnapshotModelTest
