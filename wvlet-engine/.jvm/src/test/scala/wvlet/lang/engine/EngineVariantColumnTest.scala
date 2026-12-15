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

  private def check(queries: String*): Unit =
    val failures = queries.flatMap { query =>
      val result = conformance.compareSql(query)
      Option.when(!result.matched)(s"${query}\n${result.message}")
    }
    if failures.nonEmpty then
      fail(failures.mkString("\n"))

  test("should make a failed TRY_CAST of a VARIANT column NULL as a whole") {
    check(
      "select count(*) as n from v where try_cast(x as integer[][]) is null",
      "select try_cast(x as integer[][]) as y from v",
      "select try_cast(y as integer[][]) as z from (select x as y from v)",
      "select try_cast(v.x as integer[][]) as y from v"
    )
  }

  test("should cast a plain list column element by element") {
    check(
      "select try_cast(x as integer[][]) as y from l",
      "select try_cast(x.value as integer[][]) as y from s"
    )
  }

end EngineVariantColumnTest
