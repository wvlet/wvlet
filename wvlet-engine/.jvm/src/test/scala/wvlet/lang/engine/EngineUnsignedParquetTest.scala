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

import wvlet.lang.compiler.CompilationUnit
import wvlet.lang.compiler.Compiler
import wvlet.lang.compiler.CompilerOptions
import wvlet.lang.compiler.Context
import wvlet.lang.compiler.WorkEnv
import wvlet.lang.engine.catalog.ParquetSource
import wvlet.lang.engine.plan.Optimization
import wvlet.lang.engine.plan.OptimizerOptions
import wvlet.lang.engine.vector.PType
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.sql.DriverManager

/** UINT64 columns of Parquet files return what DuckDB reads, also past the range of a Long */
class EngineUnsignedParquetTest extends UniTest:
  private val dir = Files.createTempDirectory("wvlet-unsigned")

  private def duckdb(sql: String): Seq[Seq[String]] =
    val c = DriverManager.getConnection("jdbc:duckdb:")
    try
      val st = c.createStatement()
      if st.execute(sql) then
        val rs = st.getResultSet
        val n  = rs.getMetaData.getColumnCount
        Iterator
          .continually(rs)
          .takeWhile(_.next())
          .map(r => (1 to n).map(i => r.getString(i)))
          .toSeq
      else
        Nil
    finally
      c.close()

  // A row group of small values, then ones that hold NULLs and values past Long.MaxValue
  private def file(name: String, max: String): String =
    val p = dir.resolve(name).toString
    duckdb(
      s"""copy (select i as id, (i % 7)::int as g, case when i % 10 = 0 then null
        |  when i >= 4096 and i % 3 = 0 then (${max} - i)::ubigint else (i % 100)::ubigint end as u
        |  from range(10000) t(i) order by i) to '${p}' (format parquet, row_group_size 2048)"""
        .stripMargin
    )
    p

  private val big   = file("big.parquet", "18446744073709551615")
  private val small = file("small.parquet", "9000000")

  private def run(q: String, options: OptimizerOptions): Seq[Seq[String]] =
    val compiler       = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))
    val unit           = CompilationUnit.fromWvletString(q)
    val r              = compiler.compileSingleUnit(unit)
    given ctx: Context = r.context
    val query          = EngineTPCHBench.queryOf(unit).get
    WvletEngine(optimizer = options)
      .execute(query)
      .rows
      .map(_.toSeq.map(v => Option(v).map(_.toString).orNull))
      .toSeq

  private val conditions = Seq(
    "u > 42",
    "u >= 42",
    "u < 42",
    "u <= 42",
    "u = 42",
    "u != 42",
    "u is null",
    "u between 10 and 20",
    "u in (1, 2, 18446744073709541614)",
    "u > 9223372036854775807",
    "u >= 9223372036854775808",
    "u = 18446744073709546219",
    "u = 18446744073709546218",
    "u in (1, 2, 18446744073709541619)",
    "not (u > 42)"
  )

  for
    f       <- Seq(big, small)
    (on, o) <- Seq(
      "on"  -> OptimizerOptions(),
      "off" -> OptimizerOptions(disabled = Optimization.values.toSet)
    )
  do
    val name = s"${f.split('/').last}, optimizations ${on}"
    conditions.foreach { c =>
      test(s"should filter as DuckDB does: ${c} (${name})") {
        run(s"from '${f}' where ${c} select id order by id", o) shouldBe
          duckdb(s"select id from '${f}' where ${c} order by id")
      }
    }

    if f == big then
      test(s"should find rows by values past Long.MaxValue (${name})") {
        run(s"from '${f}' where u = 18446744073709546218 select id", o) shouldBe Seq(Seq("5397"))
        run(s"from '${f}' where u in (1, 2, 18446744073709541619) select id", o).contains(
          Seq("9996")
        ) shouldBe true
      }

    Seq(
      "agg u.bit_and as a, u.bit_or as b, u.bit_xor as c" ->
        s"select bit_and(u), bit_or(u), bit_xor(u) from '${f}'",
      "where id > 8000 select u % 10 as m, u + 1 as s, id order by id" ->
        s"select u % 10, u::hugeint + 1, id from '${f}' where id > 8000 order by id",
      "select u, id order by u desc, id limit 20" ->
        s"select u, id from '${f}' order by u desc nulls last, id limit 20",
      "agg u.min as a, u.max as b, u.count as c" -> s"select min(u), max(u), count(u) from '${f}'",
      "group by g agg u.sum as s order by g"     ->
        s"select g, sum(u)::decimal(38,0) s from '${f}' group by g order by g",
      "where id < 5000 group by u agg _.count as c order by u limit 30" ->
        s"select u, count(*) c from '${f}' where id < 5000 group by u order by u nulls last limit 30"
    ).foreach { (wv, sql) =>
      test(s"should return DuckDB's rows: ${wv} (${name})") {
        run(s"from '${f}' ${wv}", o) shouldBe duckdb(sql)
      }
    }

    test(s"should join on the column (${name})") {
      run(
        s"from '${f}' as a join '${f}' as b on a.u = b.u where a.id > 9900 agg _.count as c",
        o
      ) shouldBe
        duckdb(s"select count(*) from '${f}' a join '${f}' b on a.u = b.u where a.id > 9900")
    }

  end for

  // Wvlet has no integer division operator, SQL does
  test("divide as DuckDB does") {
    val sql    = s"select id, u // 10 as q from t where id > 8000 order by id"
    val engine = WvletEngine()
    engine.catalog.register(wvlet.lang.engine.catalog.ParquetSource("t", big))
    val unit           = CompilationUnit.fromSqlString(sql)
    val compiler       = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))
    val compiled       = compiler.compileSingleUnit(unit)
    given ctx: Context = compiled.context
    val rows           =
      engine
        .execute(EngineTPCHBench.queryOf(unit).get)
        .rows
        .map(_.toSeq.map(v => Option(v).map(_.toString).orNull))
        .toSeq
    rows shouldBe duckdb(sql.replace("from t", s"from '${big}'"))
  }

  test("unnest a list of UINT64 values") {
    val p = dir.resolve("lists.parquet").toString
    duckdb(
      s"copy (select [i::ubigint, null, (18446744073709551615 - i)::ubigint] as xs from range(3) t(i)) to '${p}'"
    )
    val sql            = "select unnest(xs) as x from t order by x nulls first"
    val unit           = CompilationUnit.fromSqlString(sql)
    val compiler       = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))
    val compiled       = compiler.compileSingleUnit(unit)
    given ctx: Context = compiled.context
    val engine         = WvletEngine()
    engine.catalog.register(wvlet.lang.engine.catalog.ParquetSource("t", p))
    val r = engine.execute(EngineTPCHBench.queryOf(unit).get)
    r.schema.types shouldBe Seq(PType.UInt64)
    r.rows.map(_.toSeq.map(v => Option(v).map(_.toString).orNull)).toSeq shouldBe
      duckdb(sql.replace("from t", s"from '${p}'"))
  }

  test("give the ranges of UINT32 row groups past the range of an Int") {
    val p = dir.resolve("uint32.parquet").toString
    duckdb(s"""copy (select (2147480000 + i)::uinteger as u from range(10000) t(i) order by i)
         |  to '${p}' (format parquet, row_group_size 2048)""".stripMargin)
    val ranges = ParquetSource("t", p).partRanges("u").get
    ranges.map(_.min).min shouldBe 2147480000L
    ranges.map(_.max).max shouldBe 2147489999L
  }

  test("type nested values as the reader gives them") {
    val p = dir.resolve("nested.parquet").toString
    duckdb(s"copy (select [1::ubigint] as xs, {'a': 1::ubigint} as st, 1::ubigint as u) to '${p}'")
    val types = WvletEngine().fileSchema(p).get.fields.map(_.dataType.typeDescription)
    types shouldBe List("array(long)", "record(a:long)", "decimal(20,0)")
  }

end EngineUnsignedParquetTest
