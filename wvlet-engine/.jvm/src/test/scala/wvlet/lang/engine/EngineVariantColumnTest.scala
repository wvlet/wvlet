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

import wvlet.uni.test.UniTest

import java.nio.file.Files
import java.nio.file.Paths

/**
  * A VARIANT column read from Parquet stays VARIANT for TRY_CAST: a cast to a nested type is NULL
  * as a whole when any part fails, as DuckDB's, while a plain list column casts element by element
  */
class EngineVariantColumnTest extends UniTest:
  private val dir = Paths.get("target/engine-test/variant-column").toAbsolutePath
  Files.createDirectories(dir)

  private val tables = Seq(
    "v" -> """select * from (values ([['1'],['2']]::variant), ([['bad'],['2']]::variant),
        | ([['3'],['4']]::variant), ([['5'],['nope']]::variant)) t(x)""".stripMargin,
    "g" -> """select * from (values (1, [['1'],['2']]::variant), (2, [['bad'],['2']]::variant),
        | (2, [['bad'],['2']]::variant)) t(k, x)""".stripMargin,
    "l" -> "select * from (values ([['1'],['2']]), ([['bad'],['2']])) t(x)",
    // An ordinary struct with the field names of a VARIANT group
    "s" -> "select {'metadata': 'a'::blob, 'value': [['bad'], ['2']]} as x"
  )

  private val conformance = EngineConformance(
    dir.toString,
    tables.flatMap { (name, sql) =>
      val path = dir.resolve(s"${name}.parquet")
      Seq(
        s"copy (${sql}) to '${path}' (format parquet)",
        s"create view ${name} as select * from '${path}'"
      )
    },
    e =>
      tables.foreach((t, _) => e.catalog.registerParquet(t, dir.resolve(s"${t}.parquet").toString))
  )

  override def afterAll: Unit = conformance.close()

  // The SQL generated for DuckDB can't name nested list types, so the expected rows are DuckDB's
  // own, read from DuckDB 1.5 by hand
  private def rows(sql: String): Seq[String] = conformance
    .engineSqlRows(sql)
    .map(_.map(x => Option(x).getOrElse("NULL")).mkString("|"))

  private val ok   = "List(List(1), List(2))"
  private val ok34 = "List(List(3), List(4))"

  test("should make a failed TRY_CAST of a VARIANT column NULL as a whole") {
    rows("select count(*) as n from v where try_cast(x as integer[][]) is null") shouldBe Seq("2")
    rows("select try_cast(y as integer[][]) as z from (select x as y from v)").sorted shouldBe
      Seq(ok, ok34, "NULL", "NULL").sorted
    rows("select try_cast(v.x as integer[][]) as y from v").sorted shouldBe
      Seq(ok, ok34, "NULL", "NULL").sorted
  }

  test("should keep a VARIANT column's kind through GROUP BY") {
    rows("select k, try_cast(x as integer[][]) as y from g group by k, x order by k") shouldBe
      Seq(s"1|${ok}", "2|NULL")
    rows(
      "select k, try_cast(any_value(x) as integer[][]) as y from g group by k order by k"
    ) shouldBe Seq(s"1|${ok}", "2|NULL")
    rows("""select count(*) as n from (select k, any_value(x) as x from g group by k)
        |where try_cast(x as integer[][]) is null""".stripMargin) shouldBe Seq("1")
  }

  test("should cast a plain list column element by element") {
    rows("select try_cast(x as integer[][]) as y from l").sorted shouldBe
      Seq(ok, "List(List(null), List(2))").sorted
    rows("select try_cast(x.value as integer[][]) as y from s") shouldBe
      Seq("List(List(null), List(2))")
  }

end EngineVariantColumnTest
