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

import wvlet.lang.compiler.analyzer.duckdb.DuckDB
import wvlet.lang.model.DataType
import wvlet.uni.test.UniTest

import java.nio.file.Files

/** The compile-time types of a Parquet file's columns, nested ones included */
class EngineFileSchemaTypesTest extends UniTest:

  test("map Parquet columns to wvlet types") {
    val file = Files.createTempDirectory("wvlet-file-schema").resolve("t.parquet")
    DuckDB.execute(s"""copy (select
         |  1::int as i, 1::bigint as l, 1.5::double as d, 1.5::decimal(10,2) as dec, 'a' as s,
         |  true as b, date '2020-01-01' as dt, timestamp '2020-01-01' as ts, uuid() as u,
         |  time '10:00:00' as tm, [1] as li, [[1]] as ll, map {'k': 1} as m,
         |  {'a': 1, 'b': ['x']} as st, [{'a': 1}] as ls
         |) to '${file}' (format parquet)""".stripMargin)
    val types = WvletEngine()
      .fileSchema(file.toString)
      .get
      .fields
      .map(f => f.name.name -> f.dataType.typeDescription)
    types shouldBe
      List(
        "i"   -> "int",
        "l"   -> "long",
        "d"   -> "double",
        "dec" -> "decimal(10,2)",
        "s"   -> "string",
        "b"   -> "boolean",
        "dt"  -> "date",
        "ts"  -> "timestamp",
        "u"   -> "string",
        "tm"  -> "time",
        "li"  -> "array(int)",
        "ll"  -> "array(array(int))",
        "m"   -> "map(string,int)",
        "st"  -> "record(a:int,b:array(string))",
        "ls"  -> "array(record(a:int))"
      )
  }

end EngineFileSchemaTypesTest
