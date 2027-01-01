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
package wvlet.lang.compiler.codegen

import wvlet.lang.catalog.Catalog
import wvlet.lang.catalog.InMemoryCatalog
import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.DBType
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.compiler.parser.ParserPhase
import wvlet.lang.model.DataType
import wvlet.uni.test.UniTest

/** Samples in Trino SQL, which has only `tablesample bernoulli (p)` and `tablesample system (p)` */
class TrinoSampleTest extends UniTest:

  private def generate(unit: CompilationUnit, dbType: DBType): String =
    val compiler = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = dbType))
    val result   = compiler.compileSingleUnit(unit)
    GenSQL.generateSQL(unit)(using result.context).replaceAll("\\s+", " ").toLowerCase

  private def fromWvlet(sample: String, dbType: DBType = DBType.Trino): String = generate(
    CompilationUnit.fromWvletString(s"from [[1], [2]] as t(id)\n${sample}"),
    dbType
  )

  private def fromSql(sample: String, dbType: DBType = DBType.Trino): String = generate(
    CompilationUnit.fromSqlString(s"select * from (values 1, 2) as t(id) ${sample}"),
    dbType
  )

  test("should draw a number of rows by a random order for every method") {
    Seq("sample 5", "sample reservoir(5)", "sample system(5)", "sample bernoulli(5)").foreach { q =>
      val sql = fromWvlet(q)
      sql shouldContain "order by random() limit 5"
      sql shouldNotContain "tablesample"
    }
  }

  test("should sample a percentage with bernoulli unless the method is system") {
    fromWvlet("sample 50%") shouldContain "tablesample bernoulli (50)"
    fromWvlet("sample reservoir(50%)") shouldContain "tablesample bernoulli (50)"
    fromWvlet("sample bernoulli(50%)") shouldContain "tablesample bernoulli (50)"
    fromWvlet("sample system(50%)") shouldContain "tablesample system (50)"
  }

  test("should keep reservoir sampling for DuckDB") {
    fromWvlet("sample 5", DBType.DuckDB) shouldContain "tablesample reservoir (5)"
    fromWvlet("sample 50%", DBType.DuckDB) shouldContain "tablesample reservoir (50%)"
  }

  test("should read a bare number in SQL as a percentage for bernoulli and system") {
    Seq("bernoulli", "system").foreach { m =>
      fromSql(s"tablesample ${m} (10)") shouldContain s"tablesample ${m} (10)"
      fromSql(s"tablesample ${m} (10)", DBType.DuckDB) shouldContain s"tablesample ${m} (10%)"
    }
  }

  test("should follow the unit of the sampling size in SQL") {
    fromSql("tablesample reservoir (10)") shouldContain "order by random() limit 10"
    fromSql("tablesample reservoir (10 rows)") shouldContain "order by random() limit 10"
    fromSql("tablesample reservoir (10%)") shouldContain "tablesample bernoulli (10)"
    fromSql("tablesample bernoulli (10%)") shouldContain "tablesample bernoulli (10)"
    fromSql("tablesample bernoulli ((100 - 10))") shouldContain "tablesample bernoulli ((100 - 10))"
  }

  test("should sample the rows of a join") {
    def join(rest: String, dbType: DBType): String = generate(
      CompilationUnit.fromWvletString(
        s"from [[1], [2]] as a(x)\njoin [[1], [2]] as b(y) on a.x = b.y\n${rest}"
      ),
      dbType
    )
    join("sample 5", DBType.DuckDB) shouldContain "on a.x = b.y using sample reservoir (5 rows)"
    join("sample bernoulli(50%)", DBType.DuckDB) shouldContain "using sample bernoulli (50%)"
    // The names of the joined tables stay in scope
    join("sample 5\nwhere a.x > 1\norder by a.x", DBType.DuckDB) shouldContain
      "where a.x > 1 using sample reservoir (5 rows) order by a.x"
    join("sample 50%", DBType.Trino) shouldContain "on a.x = b.y) tablesample bernoulli (50)"
    join("sample 5", DBType.Snowflake) shouldContain "on a.x = b.y ) tablesample"
  }

  test("should keep the name of a sampled table in a join") {
    val sql = "select b.x from a join b tablesample reservoir (2 rows) on a.x = b.x"
    generate(CompilationUnit.fromSqlString(sql), DBType.Trino) shouldContain
      "limit 2 ) as b on a.x = b.x"
    generate(CompilationUnit.fromSqlString(sql), DBType.DuckDB) shouldContain
      "join b tablesample reservoir (2) on a.x = b.x"
  }

  test("should keep the name of a sampled table in the SQL converted to Wvlet") {
    Seq(
      "select * from a cross join b tablesample bernoulli (10) where b.x > 1",
      "select * from a left join s.b tablesample bernoulli (10) on a.x = b.x",
      "select * from a left join c as b tablesample bernoulli (10) on a.x = b.x"
    ).foreach { sql =>
      val wv = WvletGenerator(fromSQL = true)
        .print(ParserPhase.parseOnly(CompilationUnit.fromSqlString(sql)))
        .replaceAll("\\s+", " ")
      wv shouldContain "} as b"
      val printed = generate(CompilationUnit.fromWvletString(wv), DBType.DuckDB)
      printed shouldContain "tablesample bernoulli (10%)"
      printed shouldContain ") as b"
    }
  }

  test("should keep the name of a sampled table that the catalog has") {
    val catalog = InMemoryCatalog("c", Nil, DBType.Trino)
    catalog.createSchema(Catalog.TableSchema(Some("c"), "s"), Catalog.CreateMode.FAIL_IF_EXISTS)
    Seq("a", "b").foreach { t =>
      catalog.createTable(
        Catalog.TableDef(
          Catalog.TableName(Some("c"), Some("s"), t),
          Seq(Catalog.TableColumn("x", DataType.LongType))
        ),
        Catalog.CreateMode.FAIL_IF_EXISTS
      )
    }
    val compiler = Compiler(CompilerOptions(workEnv = WorkEnv("."), dbType = DBType.Trino))
    compiler.setDefaultCatalog(catalog)
    compiler.setDefaultSchema("s")
    val unit = CompilationUnit.fromSqlString(
      "select b.x from a join b tablesample reservoir (2 rows) on a.x = b.x"
    )
    val result = compiler.compileSingleUnit(unit)
    GenSQL.generateSQL(unit)(using result.context).replaceAll("\\s+", " ") shouldContain
      "limit 2 ) as b on a.x = b.x"
  }

end TrinoSampleTest
