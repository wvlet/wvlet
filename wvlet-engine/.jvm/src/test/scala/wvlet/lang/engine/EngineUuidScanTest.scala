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
import wvlet.lang.engine.catalog.*
import wvlet.lang.engine.vector.StrVec
import wvlet.lang.model.plan.*
import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Paths
import java.sql.DriverManager

/** Parquet UUID columns are read as their canonical text, as DuckDB compares them with strings */
class EngineUuidScanTest extends UniTest:
  private val compiler = Compiler(CompilerOptions(sourceFolders = Nil, workEnv = WorkEnv(".")))

  private def uuid(i: Int): String = f"8beaadc1-f8e0-4044-af88-${i}%012x"

  /** 10000 rows: distinct UUIDs `u`, 4 distinct (dictionary-encoded) `d`, NULLs `n`, a list `l` */
  private lazy val file: String =
    val dir = Paths.get("target/engine-test").toAbsolutePath
    Files.createDirectories(dir)
    val path = dir.resolve("uuids.parquet")
    Files.deleteIfExists(path)
    Class.forName("org.duckdb.DuckDBDriver")
    val conn = DriverManager.getConnection("jdbc:duckdb:")
    try
      val st               = conn.createStatement()
      def id(expr: String) = s"printf('8beaadc1-f8e0-4044-af88-%012x', ${expr})::uuid"
      try st.execute(s"""copy (
           |  select range as id, ${id("range")} as u, ${id("range % 4")} as d,
           |    case when range % 2 = 0 then ${id("range")} end as n, [${id("range")}] as l
           |  from range(10000)
           |) to '${path}' (format parquet, row_group_size 2048)""".stripMargin)
      finally st.close()
    finally
      conn.close()
    path.toString

  private def rows(q: String): Seq[Seq[Any]] =
    val unit           = CompilationUnit.fromWvletString(q)
    val r              = compiler.compileSingleUnit(unit)
    given ctx: Context = r.context
    EngineTPCHBench.queryOf(unit) match
      case Some(rel) =>
        WvletEngine().execute(rel).rows.toSeq
      case None =>
        fail(s"No query in ${q}")

  test("should find a row by its UUID text") {
    rows(s"from '${file}' where u = '${uuid(9001)}' select id, u") shouldBe
      Seq(Seq(9001L, uuid(9001)))
  }

  test("should keep rows a UUID range filter matches in every row group") {
    rows(s"from '${file}' where u >= '${uuid(100)}' agg _.count as c") shouldBe Seq(Seq(9900L))
  }

  test("should group dictionary-encoded UUIDs") {
    rows(s"from '${file}' group by d agg _.count as c order by d") shouldBe
      (0 until 4).map(i => Seq(uuid(i), 2500L))
  }

  test("should read NULL UUIDs") {
    rows(s"from '${file}' where n is null agg _.count as c") shouldBe Seq(Seq(5000L))
    rows(s"from '${file}' where id = 2 select n") shouldBe Seq(Seq(uuid(2)))
  }

  test("should read UUIDs inside lists as text") {
    rows(s"from '${file}' where id = 3 select l[1] as x") shouldBe Seq(Seq(uuid(3)))
  }

  test("should join UUID columns") {
    rows(s"from '${file}' as a join '${file}' as b on a.u = b.n agg _.count as c") shouldBe
      Seq(Seq(5000L))
  }

  test("should hold dictionary-encoded UUIDs as codes, with the same values in every scan mode") {
    val src                                       = ParquetSource("t", file)
    val cols                                      = Some(Seq("d", "u", "n"))
    def vectors(spec: ScanSpec): Seq[Seq[StrVec]] =
      src.scan(spec).map(b => (0 until b.numColumns).map(b.column(_).asInstanceOf[StrVec])).toSeq
    def values(spec: ScanSpec): Seq[Seq[String]] = vectors(spec).flatMap(
      _.map(v => (0 until v.size).map(v.str))
    )
    val expected = values(ScanSpec(cols))
    expected.head.take(5) shouldBe Seq(0, 1, 2, 3, 0).map(uuid)
    for
      codes   <- Seq(true, false)
      entries <- Seq(true, false)
      lazily  <- Seq(true, false)
    do
      values(
        ScanSpec(
          cols,
          dictionaryCodes = codes,
          dictionaryEntries = entries,
          lazyStrings = lazily,
          plainStringBytes = lazily
        )
      ) shouldBe expected
    val d = vectors(ScanSpec(cols, dictionaryCodes = true, lazyStrings = true)).head.head
    d.holdsEntries shouldBe true
    d.dictSize shouldBe 4
    // One string per row, which the memory estimate of codes doesn't count
    vectors(ScanSpec(cols, dictionaryCodes = true)).head.head.codes shouldBe null
  }

end EngineUuidScanTest
